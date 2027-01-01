"""이상 거래 이벤트 fan-out + 재연결 replay 버퍼 (개발 항목 #13·#15·#16).

공유 `anomaly_consumer` 가 파싱한 `AnomalyEvent` 배치를 `publish()` 로 받아
구독자(SSE 연결)별 필터를 통과한 것만 각자의 유한 큐에 넣는다. 구조는
`realtime.router.TickerRouter` 와 같다 — consumer 루프에서 동기·논블로킹으로
호출되며, 느린 구독자는 가장 오래된 이벤트를 잃을 뿐 소비 루프를 막지 않는다.

재연결(#16): 최근 이벤트를 `replay_buffer_size` 만큼 보관한다. 클라이언트가
`Last-Event-ID` 로 다시 붙으면 그 id 이후 이벤트를 먼저 보내고 실시간으로
이어 간다. 구독 등록과 replay 목록 계산은 같은 동기 구간에서 일어나므로
그 사이에 publish 된 이벤트가 빠지거나 두 번 가지 않는다.
"""

import asyncio
from collections import deque
from dataclasses import dataclass
from typing import Literal

from .model import AnomalyEvent, AnomalyFilter

type ReplayState = Literal["none", "replayed", "unavailable"]


class _Closed:
    """구독 종료 신호(서버 종료)."""


_CLOSED = _Closed()


class AnomalySubscription:
    """SSE 연결 하나의 구독 핸들."""

    __slots__ = ("filter", "_queue", "_dropped", "_closed")

    def __init__(self, event_filter: AnomalyFilter, maxsize: int) -> None:
        self.filter = event_filter
        self._queue: asyncio.Queue[AnomalyEvent | _Closed] = asyncio.Queue(
            maxsize=maxsize
        )
        self._dropped = 0
        self._closed = False

    def _put_latest(self, item: AnomalyEvent | _Closed) -> None:
        try:
            self._queue.put_nowait(item)
        except asyncio.QueueFull:
            try:
                self._queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
            self._dropped += 1
            self._queue.put_nowait(item)

    def _offer(self, event: AnomalyEvent) -> None:
        if not self._closed:
            self._put_latest(event)

    def _close(self) -> None:
        if not self._closed:
            self._closed = True
            self._put_latest(_CLOSED)

    async def get(self) -> AnomalyEvent | None:
        """다음 이벤트. 서버가 구독을 닫았으면 None."""
        item = await self._queue.get()
        if isinstance(item, _Closed):
            return None
        return item

    @property
    def dropped(self) -> int:
        """큐 초과로 버려진 이벤트 수(느린 구독자 backpressure, #19)."""
        return self._dropped

    @property
    def closed(self) -> bool:
        return self._closed


@dataclass(frozen=True, slots=True)
class SubscribeResult:
    subscription: AnomalySubscription
    replay: list[AnomalyEvent]
    replay_state: ReplayState


class AnomalyBroadcaster:
    def __init__(self, replay_buffer_size: int = 1000, queue_maxsize: int = 256) -> None:
        self._buffer: deque[AnomalyEvent] = deque(maxlen=replay_buffer_size or None)
        self._replay_enabled = replay_buffer_size > 0
        self._queue_maxsize = queue_maxsize
        self._subscribers: set[AnomalySubscription] = set()
        self._closed = False
        self._published = 0

    def configure(self, replay_buffer_size: int, queue_maxsize: int) -> None:
        """기동 시 설정값으로 버퍼·큐 크기를 바꾼다(구독자가 없을 때만)."""
        if self._subscribers:
            raise RuntimeError("Cannot reconfigure broadcaster with active subscribers")
        self._buffer = deque(self._buffer, maxlen=replay_buffer_size or None)
        self._replay_enabled = replay_buffer_size > 0
        if not self._replay_enabled:
            self._buffer.clear()
        self._queue_maxsize = queue_maxsize

    def publish(self, events: list[AnomalyEvent]) -> None:
        """consumer 루프에서 호출 — 동기·논블로킹."""
        for event in events:
            self._published += 1
            if self._replay_enabled:
                self._buffer.append(event)
            for subscription in self._subscribers:
                if subscription.filter.matches(event):
                    subscription._offer(event)

    def subscribe(
        self, event_filter: AnomalyFilter, last_event_id: str | None = None
    ) -> SubscribeResult:
        subscription = AnomalySubscription(event_filter, self._queue_maxsize)
        if self._closed:
            subscription._close()
            return SubscribeResult(subscription, [], "none")

        replay: list[AnomalyEvent] = []
        state: ReplayState = "none"
        if last_event_id:
            position = self._find(last_event_id)
            if position is None:
                # 버퍼에서 밀려났거나 다른 프로세스가 보낸 id. 누락 가능성을 알린다.
                state = "unavailable"
            else:
                state = "replayed"
                replay = [
                    event
                    for event in list(self._buffer)[position + 1 :]
                    if event_filter.matches(event)
                ]
        self._subscribers.add(subscription)
        return SubscribeResult(subscription, replay, state)

    def _find(self, anomaly_id: str) -> int | None:
        for index in range(len(self._buffer) - 1, -1, -1):
            if self._buffer[index].anomaly_id == anomaly_id:
                return index
        return None

    def unsubscribe(self, subscription: AnomalySubscription) -> None:
        self._subscribers.discard(subscription)

    def close(self) -> None:
        """서버 종료: 모든 구독에 종료 신호를 보내고 새 구독은 즉시 닫는다."""
        self._closed = True
        for subscription in self._subscribers:
            subscription._close()

    def reopen(self) -> None:
        """lifespan 재시작(테스트) 시 다시 구독을 받도록 한다."""
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    def stats(self) -> dict[str, object]:
        return {
            "subscribers": len(self._subscribers),
            "published": self._published,
            "buffered": len(self._buffer),
            "dropped": sum(s.dropped for s in self._subscribers),
        }


anomaly_broadcaster = AnomalyBroadcaster()

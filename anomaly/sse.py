"""이상 거래 SSE 포맷과 연결별 스트림 (개발 항목 #14·#16).

SSE 이벤트 종류(`event:` 필드)와 `data:` JSON:

| event       | 언제                                   | data                                                        |
| ----------- | -------------------------------------- | ----------------------------------------------------------- |
| `status`    | 연결 직후 1회, 큐 초과로 유실이 생길 때 | `{"status": "connected"\\|"lagged", ...}`                    |
| `anomaly`   | 이상 거래 1건 (`id:` = anomaly_id)      | `AnomalyEvent.to_sse_payload()`                             |
| `heartbeat` | `heartbeat_seconds` 동안 보낼 것이 없을 때 | `{"time", "consumer": "ok"\\|"stale"\\|"unavailable"}`         |
| `error`     | consumer 치명 오류 — 직후 연결 종료     | `{"code": "consumer_failed", "message"}`                    |
| `shutdown`  | 서버 종료 — 직후 연결 종료              | `{"reason": "server_shutdown"}`                             |

첫 메시지에 `retry:` 를 실어 브라우저 EventSource 의 재연결 간격을 정한다.
재연결 시 브라우저가 보내는 `Last-Event-ID` 로 놓친 이벤트를 replay 한다.
"""

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Any, Literal

import orjson

from utils.logger import logger_instance

from .broadcaster import AnomalyBroadcaster
from .model import AnomalyEvent, AnomalyFilter
from .settings import AnomalyStreamSettings

logger = logger_instance("anomaly")

type ConsumerHealth = Literal["ok", "stale", "unavailable", "failed"]


def format_sse(
    *,
    event: str | None = None,
    data: Any = None,
    event_id: str | None = None,
    retry_ms: int | None = None,
    comment: str | None = None,
) -> str:
    """SSE 메시지 한 건을 만든다(필드 순서: comment, retry, id, event, data).

    data 는 orjson 으로 한 줄 JSON 이 되므로 `data:` 가 여러 줄로 나뉘지 않는다.
    """
    lines: list[str] = []
    if comment is not None:
        lines.extend(f": {line}" for line in comment.splitlines() or [""])
    if retry_ms is not None:
        lines.append(f"retry: {retry_ms}")
    if event_id is not None:
        if "\n" in event_id or "\r" in event_id:
            raise ValueError("SSE id must not contain newlines")
        lines.append(f"id: {event_id}")
    if event is not None:
        lines.append(f"event: {event}")
    if data is not None:
        lines.append(f"data: {orjson.dumps(data).decode('utf-8')}")
    return "\n".join(lines) + "\n\n"


def format_anomaly(event: AnomalyEvent) -> str:
    return format_sse(
        event="anomaly", event_id=event.anomaly_id, data=event.to_sse_payload()
    )


def _now_iso() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


async def anomaly_event_stream(
    broadcaster: AnomalyBroadcaster,
    event_filter: AnomalyFilter,
    settings: AnomalyStreamSettings,
    consumer_health: Callable[[], ConsumerHealth],
    last_event_id: str | None = None,
) -> AsyncIterator[str]:
    """SSE 연결 하나의 수명 — 구독, replay, 실시간 전송, heartbeat, 종료.

    클라이언트가 끊으면 Starlette 가 이 제너레이터를 취소하고, `finally` 에서
    구독을 해제한다(유령 구독 방지).
    """
    result = broadcaster.subscribe(event_filter, last_event_id)
    subscription = result.subscription
    reported_dropped = 0
    try:
        yield format_sse(
            event="status",
            retry_ms=settings.retry_milliseconds,
            data={
                "status": "connected",
                "time": _now_iso(),
                "filters": event_filter.describe(),
                "replay": {"state": result.replay_state, "count": len(result.replay)},
                "consumer": consumer_health(),
            },
        )
        for event in result.replay:
            yield format_anomaly(event)

        while True:
            try:
                event = await asyncio.wait_for(
                    subscription.get(), timeout=settings.heartbeat_seconds
                )
            except TimeoutError:
                health = consumer_health()
                if health == "failed":
                    yield format_sse(
                        event="error",
                        data={
                            "code": "consumer_failed",
                            "message": "Anomaly stream consumer failed; reconnect later",
                        },
                    )
                    return
                yield format_sse(
                    event="heartbeat", data={"time": _now_iso(), "consumer": health}
                )
                continue

            if event is None:
                yield format_sse(event="shutdown", data={"reason": "server_shutdown"})
                return

            if subscription.dropped != reported_dropped:
                yield format_sse(
                    event="status",
                    data={
                        "status": "lagged",
                        "dropped": subscription.dropped - reported_dropped,
                        "total_dropped": subscription.dropped,
                    },
                )
                reported_dropped = subscription.dropped
            yield format_anomaly(event)
    finally:
        broadcaster.unsubscribe(subscription)
        logger.info(
            "Anomaly SSE stream closed",
            extra={"event": "sse.closed", "dropped": subscription.dropped},
        )

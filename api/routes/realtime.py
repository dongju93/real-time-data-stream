"""실시간 tick WebSocket (#1~#6) 과 연결 종료 정책 (#19).

| 상황                                         | 동작                               |
| -------------------------------------------- | ---------------------------------- |
| 첫 구독 메시지가 `subscribe_timeout` 안에 없음 | close 1008 (policy violation)      |
| 첫 구독 메시지가 JSON/스키마 위반             | close 1008                         |
| 이후 갱신 메시지가 스키마 위반                | 무시하고 기존 상태 유지(연결 유지) |
| 클라이언트 종료                               | 정리만(close frame 불필요)         |
| 캔들 전송이 `send_timeout` 초과(느린 수신)     | close 1013 (try again later)       |
| 공유 Kafka consumer 치명 오류                 | close 1011 (internal error)        |
| 서버 종료(SIGTERM/SIGINT)                     | close 1001 (going away)            |
| 그 밖의 예외                                  | close 1011                         |

구독 큐가 가득 차면 가장 오래된 체결을 버리고(drop-oldest) 캔들의
`dropped_events` 로 누계를 알린다 — 라우터(=consumer 루프)는 절대 막히지 않는다.
"""

import asyncio
import time

from fastapi import APIRouter, WebSocket
from fastapi.websockets import WebSocketDisconnect, WebSocketState
from pydantic import ValidationError

from messaging import FatalConsumerError, stock_trade_consumer
from realtime import SlowClientError, TickStreamer
from realtime.model import RealtimeTickUpdate
from realtime.settings import RealtimeSettings
from utils import logger_instance
from utils.log_context import log_context
from utils.shutdown import shutdown_coordinator

logger = logger_instance("realtime")

router = APIRouter()

CLOSE_GOING_AWAY = 1001
CLOSE_POLICY_VIOLATION = 1008
CLOSE_INTERNAL_ERROR = 1011
CLOSE_TRY_AGAIN_LATER = 1013


async def _close(websocket: WebSocket, code: int, reason: str) -> None:
    if websocket.client_state == WebSocketState.CONNECTED:
        try:
            await websocket.close(code=code, reason=reason)
        except Exception:
            # 이미 끊긴 소켓에 close frame 을 못 보내는 것은 정상 경로다.
            pass


async def _receive_subscription(
    websocket: WebSocket, timeout: float
) -> RealtimeTickUpdate | None:
    try:
        raw = await asyncio.wait_for(websocket.receive_json(), timeout=timeout)
        return RealtimeTickUpdate.model_validate(raw)
    except TimeoutError:
        await _close(websocket, CLOSE_POLICY_VIOLATION, "subscribe message timeout")
    except (ValidationError, ValueError, KeyError):
        # ValueError: JSON 디코딩 실패, KeyError: text 가 아닌(binary) 프레임
        await _close(websocket, CLOSE_POLICY_VIOLATION, "invalid subscribe message")
    return None


@router.websocket("/stock/real-time")
async def stream_realtime_stock_data(websocket: WebSocket) -> None:
    settings: RealtimeSettings = websocket.app.state.realtime_settings
    await websocket.accept()

    try:
        subscription = await _receive_subscription(
            websocket, settings.subscribe_timeout_seconds
        )
    except WebSocketDisconnect:
        return
    if subscription is None:
        logger.info("WebSocket rejected", extra={"event": "ws.rejected"})
        return

    started = time.monotonic()
    # 연결 상태 소유자(생성 시 라우터 구독). finally 가 항상 구독을 해제한다.
    tick_streamer = TickStreamer(
        subscription.ticker,
        subscription.tick,
        websocket,
        consumer_health_check=stock_trade_consumer.raise_if_fatal,
        consumer_stale_check=stock_trade_consumer.is_stale,
        send_timeout=settings.send_timeout_seconds,
    )
    close_code: int | None = None
    close_reason = "client disconnected"

    with log_context(ticker=subscription.ticker):
        logger.info(
            "WebSocket stream started",
            extra={"event": "ws.connected", "tick": subscription.tick},
        )
        listen_task = asyncio.create_task(tick_streamer.listen_for_tick_updates())
        stream_task = asyncio.create_task(tick_streamer.stream_data())
        shutdown_task = asyncio.create_task(shutdown_coordinator.wait())
        tasks = {listen_task, stream_task, shutdown_task}
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            if shutdown_task in done:
                close_code, close_reason = CLOSE_GOING_AWAY, "server shutdown"
            else:
                finished = next(iter(done))
                error = finished.exception()
                if error is None or isinstance(error, WebSocketDisconnect):
                    close_code = None
                elif isinstance(error, SlowClientError):
                    close_code, close_reason = CLOSE_TRY_AGAIN_LATER, "slow client"
                elif isinstance(error, FatalConsumerError):
                    close_code, close_reason = CLOSE_INTERNAL_ERROR, "upstream unavailable"
                else:
                    close_code, close_reason = CLOSE_INTERNAL_ERROR, "internal error"
                    logger.error(
                        f"WebSocket stream failed: {error!r}",
                        extra={"event": "ws.error"},
                    )
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            # 라우터 구독 해제는 태스크 정리 후 마지막에 — stream 태스크가 이미
            # 해제된 구독을 다시 건드리지 않게 한다(유령 구독 방지).
            tick_streamer.close()
            if close_code is not None:
                await _close(websocket, close_code, close_reason)
            logger.info(
                "WebSocket stream closed",
                extra={
                    "event": "ws.closed",
                    "close_code": close_code,
                    "reason": close_reason,
                    "duration_seconds": round(time.monotonic() - started, 3),
                    "dropped_events": tick_streamer.dropped_events,
                },
            )

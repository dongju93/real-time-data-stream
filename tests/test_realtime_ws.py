"""#3~#6·#19: WebSocket tick 스트림과 연결 종료 정책(브로커 없이 라우터에 직접 주입)."""

import asyncio
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient
from fastapi.websockets import WebSocketDisconnect

from messaging import stock_trade_consumer
from realtime import SlowClientError, TickStreamer, ticker_router
from realtime.model import CdcTradeEvent
from utils.shutdown import shutdown_coordinator

WS_PATH = "/api/v1/stock/real-time"


def _trade(ticker: str, price: str, volume: int) -> CdcTradeEvent:
    return CdcTradeEvent(
        ticker=ticker,
        price=Decimal(price),
        event_time=datetime.now(tz=UTC),
        volume=volume,
        trade_type="BUY",
        market_code="NASDAQ",
    )


def _close_from_server(app_client: TestClient, ws: object) -> None:
    """서버 쪽에서 연결을 끝내고 close 를 받은 뒤 컨텍스트를 나온다.

    TestClient 는 클라이언트가 먼저 나가면 아직 도는 앱 태스크를 취소하는데, 그
    타이밍에 따라 테스트가 CancelledError 로 실패한다. 종료 신호로 서버가 1001 을
    보내게 해 앱 태스크가 스스로 끝난 다음 나온다.
    """
    app_client.portal.call(shutdown_coordinator.trigger)
    with pytest.raises(WebSocketDisconnect) as exc:
        while True:
            ws.receive_json()  # type: ignore[attr-defined]
    assert exc.value.code == 1001


def test_invalid_subscribe_message_closes_1008(app_client: TestClient) -> None:
    with app_client.websocket_connect(WS_PATH) as ws:
        ws.send_text("not json")
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
    assert exc.value.code == 1008


def test_schema_violation_closes_1008(app_client: TestClient) -> None:
    with app_client.websocket_connect(WS_PATH) as ws:
        ws.send_json({"ticker": "AAPL", "tick": 0})
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
    assert exc.value.code == 1008


def test_candle_aggregates_routed_trades(app_client: TestClient) -> None:
    with app_client.websocket_connect(WS_PATH) as ws:
        ws.send_json({"ticker": "AAPL", "tick": 1})
        # 구독이 등록될 시간을 준 뒤 이벤트를 라우팅한다(이벤트 루프 스레드에서)
        for _ in range(50):
            if ticker_router.stats()["subscriptions"]:
                break
            app_client.portal.call(asyncio.sleep, 0.02)
        app_client.portal.call(
            ticker_router.route,
            [
                _trade("AAPL", "100.00", 1),
                _trade("MSFT", "999.00", 1),  # 다른 ticker 는 섞이지 않는다
                _trade("AAPL", "105.00", 2),
                _trade("AAPL", "98.00", 3),
            ],
        )
        candle = ws.receive_json()
        _close_from_server(app_client, ws)

    assert candle["type"] == "candle_tick"
    assert candle["ticker"] == "AAPL"
    assert candle["status"] == "ok"
    assert candle["data"] == {
        "open": 100.0,
        "high": 105.0,
        "low": 98.0,
        "close": 98.0,
        "volume": 6,
    }
    assert candle["dropped_events"] == 0
    assert ticker_router.stats()["subscriptions"] == 0


def test_empty_window_reports_stale_when_consumer_not_running(
    app_client: TestClient,
) -> None:
    with app_client.websocket_connect(WS_PATH) as ws:
        ws.send_json({"ticker": "AAPL", "tick": 1})
        candle = ws.receive_json()
        _close_from_server(app_client, ws)
    assert candle["data"] is None
    assert candle["status"] == "stale"


def test_server_shutdown_closes_1001(app_client: TestClient) -> None:
    with app_client.websocket_connect(WS_PATH) as ws:
        ws.send_json({"ticker": "AAPL", "tick": 30})
        for _ in range(50):
            if ticker_router.stats()["subscriptions"]:
                break
            app_client.portal.call(asyncio.sleep, 0.02)
        app_client.portal.call(shutdown_coordinator.trigger)
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
    assert exc.value.code == 1001


def test_fatal_consumer_closes_1011(
    app_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(stock_trade_consumer, "_fatal_error", RuntimeError("down"))
    with app_client.websocket_connect(WS_PATH) as ws:
        ws.send_json({"ticker": "AAPL", "tick": 1})
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
    assert exc.value.code == 1011


class _BlockingSocket:
    async def send_json(self, _: object) -> None:
        await asyncio.sleep(10)


def test_slow_client_send_times_out() -> None:
    async def scenario() -> None:
        streamer = TickStreamer("AAPL", 1, _BlockingSocket(), send_timeout=0.05)  # type: ignore[arg-type]
        try:
            with pytest.raises(SlowClientError):
                await streamer._flush("AAPL", 1)
        finally:
            streamer.close()

    asyncio.run(scenario())


def test_router_drop_is_reported_per_connection() -> None:
    async def scenario() -> None:
        original = ticker_router._queue_maxsize
        ticker_router.configure(2)
        try:
            streamer = TickStreamer("DROP", 1, _BlockingSocket())  # type: ignore[arg-type]
            ticker_router.route([_trade("DROP", "1.00", 1) for _ in range(5)])
            assert streamer.dropped_events == 3
            # ticker 를 바꿔도 이전 구독의 drop 누계가 유지된다
            streamer._apply_update("OTHER", 1)
            assert streamer.dropped_events == 3
            streamer.close()
        finally:
            ticker_router.configure(original)

    asyncio.run(scenario())

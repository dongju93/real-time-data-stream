"""엔드투엔드: DB 커밋 → Debezium → Kafka → (앱 WS | Flink → 앱 SSE) (#20)."""

import asyncio
import json
import uuid

import httpx
import pytest
import websockets

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from tests.integration.pipeline import (
    insert_trades,
    raw_aggregate,
    refresh_minute_aggregate,
    sse_events,
)

pytestmark = pytest.mark.integration


def _ticker(prefix: str) -> str:
    # ticker 는 대문자 영문 10자 이하(REST 검증). 실행마다 다른 종목을 써서
    # 이전 실행 데이터·윈도우와 섞이지 않게 한다.
    suffix = "".join(chr(ord("A") + int(c, 16) % 26) for c in uuid.uuid4().hex[:5])
    return f"{prefix}{suffix}"


def test_health_endpoints(base_url: str) -> None:
    live = httpx.get(f"{base_url}/api/v1/health/live", timeout=10)
    assert live.status_code == 200

    ready = httpx.get(f"{base_url}/api/v1/health/ready", timeout=10)
    assert ready.status_code == 200, ready.text
    body = ready.json()
    assert body["checks"]["database"]["status"] == "ok"
    assert body["checks"]["kafka_stock_trades"]["running"] is True
    assert body["checks"]["kafka_anomalies"]["running"] is True


def test_committed_trades_reach_websocket_candle(base_url: str) -> None:
    ticker = _ticker("WS")
    ws_url = base_url.replace("http", "ws", 1) + "/api/v1/stock/real-time"

    async def scenario() -> dict[str, object]:
        async with websockets.connect(ws_url, open_timeout=10) as ws:
            await ws.send(json.dumps({"ticker": ticker, "tick": 1}))
            deadline = asyncio.get_running_loop().time() + 60
            inserted = 0
            while asyncio.get_running_loop().time() < deadline:
                if inserted < 10:
                    await insert_trades(ticker, [101.0, 103.0, 99.0, 102.0], volume=10)
                    inserted += 1
                message = json.loads(await asyncio.wait_for(ws.recv(), timeout=10))
                assert message["type"] == "candle_tick"
                assert message["ticker"] == ticker
                if message["status"] == "ok":
                    return message
        raise AssertionError("no ok candle within 60s")

    candle = asyncio.run(scenario())
    data = candle["data"]
    assert isinstance(data, dict)
    assert data["high"] >= data["low"]
    assert 99.0 <= data["low"] <= data["high"] <= 103.0
    assert data["volume"] % 10 == 0


def test_history_api_returns_inserted_trades(base_url: str) -> None:
    ticker = _ticker("HIST")
    asyncio.run(insert_trades(ticker, [10.0, 11.0, 12.0], volume=5))

    response = httpx.get(
        f"{base_url}/api/v1/stock",
        params={"ticker": ticker, "duration": 5},
        timeout=10,
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["metadata"]["count"] == 3
    assert {row["ticker"] for row in body["data"]} == {ticker}

    aggregated = httpx.get(
        f"{base_url}/api/v1/stock",
        params={"ticker": ticker, "duration": 5, "granularity": "minute"},
        timeout=10,
    ).json()
    assert sum(bucket["trade_count"] for bucket in aggregated["data"]) == 3


def test_continuous_aggregate_matches_raw_aggregation(base_url: str) -> None:
    """집계 조회의 continuous aggregate 경로(#21 성능 개선)가 원본 집계와 같은 값을 낸다."""
    ticker = _ticker("CAGG")
    base = (datetime.now(tz=UTC) - timedelta(hours=2)).replace(second=0, microsecond=0)
    # 5분에 걸쳐 분 경계 양쪽에 체결을 흩뿌린다
    times = [base + timedelta(seconds=17 * i) for i in range(20)]
    prices = [100 + (i * 7) % 11 for i in range(20)]
    volumes = [1 + i for i in range(20)]
    asyncio.run(
        insert_trades(ticker, prices, volumes=volumes, event_times=times)
    )
    asyncio.run(refresh_minute_aggregate(base - timedelta(minutes=1), base + timedelta(minutes=10)))

    # 분 경계에 맞지 않는 범위: 가장자리는 원본, 안쪽은 분 버킷에서 계산된다
    start = base + timedelta(seconds=25)
    end = base + timedelta(minutes=4, seconds=40)
    for granularity, interval in (("minute", "1 minute"), ("hour", "1 hour")):
        response = httpx.get(
            f"{base_url}/api/v1/stock",
            params={
                "ticker": ticker,
                "granularity": granularity,
                "startTime": start.isoformat(),
                "endTime": end.isoformat(),
            },
            timeout=10,
        )
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["metadata"]["aggregate_source"] == "continuous_aggregate"

        expected = asyncio.run(raw_aggregate(ticker, interval, start, end))
        actual = body["data"]
        assert len(actual) == len(expected)
        for got, want in zip(actual, expected, strict=True):
            assert datetime.fromisoformat(got["event_time"]) == want["event_time"]
            for key in ("open", "high", "low", "close"):
                assert Decimal(got[key]) == want[key], (granularity, key)
            assert got["volume"] == want["volume"]
            assert got["trade_count"] == want["trade_count"]


def test_flink_detects_anomalies_and_sse_delivers_them(base_url: str) -> None:
    spike_ticker = _ticker("SPK")
    burst_ticker = _ticker("BST")

    async def scenario() -> dict[str, set[str]]:
        seen: dict[str, set[str]] = {spike_ticker: set(), burst_ticker: set()}
        async with httpx.AsyncClient(base_url=base_url) as client:
            events = sse_events(
                client,
                "/api/v1/stock/anomaly",
                params=[("ticker", spike_ticker), ("ticker", burst_ticker)],
            )
            status = await asyncio.wait_for(anext(events), timeout=10)
            assert status["event"] == "status"
            assert status["data"]["status"] == "connected"

            async def produce() -> None:
                # Flink 소스·앱 consumer 가 붙기 전에 넣은 체결은 latest-offset 이라
                # 보이지 않을 수 있으므로 몇 차례 반복한다.
                for _ in range(8):
                    await insert_trades(spike_ticker, [100.0] * 30, volume=100)
                    await asyncio.sleep(1)
                    await insert_trades(
                        spike_ticker, [150.0], volumes=[10_000]
                    )
                    await insert_trades(burst_ticker, [50.0] * 600, volume=1)
                    await asyncio.sleep(8)

            producer = asyncio.create_task(produce())
            try:
                async with asyncio.timeout(150):
                    async for event in events:
                        if event.get("event") != "anomaly":
                            continue
                        data = event["data"]
                        assert event["id"] == data["anomaly_id"]
                        seen[data["ticker"]].add(data["anomaly_type"])
                        if (
                            "PRICE_SPIKE" in seen[spike_ticker]
                            and "VOLUME_SPIKE" in seen[spike_ticker]
                            and "TRADE_BURST" in seen[burst_ticker]
                        ):
                            return seen
            finally:
                producer.cancel()
                await asyncio.gather(producer, return_exceptions=True)
                await events.aclose()
        return seen

    seen = asyncio.run(scenario())
    assert "PRICE_SPIKE" in seen[spike_ticker], seen
    assert "VOLUME_SPIKE" in seen[spike_ticker], seen
    assert "TRADE_BURST" in seen[burst_ticker], seen

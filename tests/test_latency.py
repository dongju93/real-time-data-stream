"""#21: DB 커밋 → 라우터 도착 지연 측정."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from realtime.latency import LatencyTracker
from realtime.model import CdcTradeEvent, parse_cdc_message
from realtime.router import TickerRouter
from tests.test_cdc_parsing import make_after, make_message


def test_percentiles_nearest_rank() -> None:
    tracker = LatencyTracker(window=100)
    for value in range(1, 101):
        tracker.observe(float(value))
    summary = tracker.summary()
    assert summary["p50"] == 50.0
    assert summary["p95"] == 95.0
    assert summary["p99"] == 99.0
    assert summary["max"] == 100.0
    assert summary["observed"] == 100


def test_window_keeps_recent_samples_and_clamps_negative() -> None:
    tracker = LatencyTracker(window=2)
    tracker.observe(-5)
    tracker.observe(10)
    tracker.observe(20)
    summary = tracker.summary()
    assert summary["window"] == 2
    assert summary["observed"] == 3
    assert summary["p50"] == 10.0


def test_empty_summary() -> None:
    assert LatencyTracker().summary()["p95"] is None


def test_commit_timestamp_comes_from_debezium_source() -> None:
    event = parse_cdc_message(make_message(after=make_after()))
    assert event is not None
    assert event.committed_at_ms == 1751861106123


def test_missing_source_keeps_event_valid() -> None:
    event = parse_cdc_message(make_message(after=make_after(), source=None))
    assert event is not None
    assert event.committed_at_ms is None


def test_router_observes_commit_latency(monkeypatch: pytest.MonkeyPatch) -> None:
    router = TickerRouter()
    monkeypatch.setattr("realtime.router.time.time", lambda: 1_000.250)
    event = CdcTradeEvent(
        ticker="AAPL",
        price=Decimal("1.00"),
        event_time=datetime.now(tz=UTC),
        volume=1,
        trade_type="BUY",
        committed_at_ms=1_000_000,
    )
    router.route([event])
    assert router.stats()["commit_to_route_ms"]["p50"] == 250.0

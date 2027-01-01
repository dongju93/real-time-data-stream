"""#7~#10 회귀: 조회 파라미터 검증, cursor, SQL 조립과 pagination (DB 없이)."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from history import stock_fetcher
from history.stock_fetcher import (
    StockTradeQuery,
    StockTradeRepository,
    _decode_cursor,
    _encode_cursor,
)

NOW = datetime.now(tz=UTC).replace(microsecond=0)


def query(**values: Any) -> StockTradeQuery:
    return StockTradeQuery.model_validate(values)


@pytest.mark.parametrize(
    "values",
    [
        {"startTime": NOW - timedelta(hours=1)},
        {"duration": 5, "startTime": NOW - timedelta(hours=1), "endTime": NOW},
        {"startTime": NOW, "endTime": NOW - timedelta(hours=1)},
        {"startTime": NOW - timedelta(days=31), "endTime": NOW},
        {"startTime": NOW, "endTime": NOW + timedelta(hours=1)},
        {"tradeType": "HOLD"},
        {"ticker": "aapl"},
        {"limit": 0},
        {"limit": 1001},
        {"granularity": "week"},
        {"cursor": "not-a-cursor"},
        {"unknown": 1},
    ],
)
def test_invalid_queries_are_rejected(values: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        query(**values)


def test_naive_times_are_treated_as_utc_and_trade_type_uppercased() -> None:
    naive_end = datetime.now().replace(microsecond=0) - timedelta(hours=1)
    q = query(
        startTime=naive_end - timedelta(hours=1), endTime=naive_end, tradeType="buy"
    )
    assert q.start_time is not None and q.start_time.tzinfo == UTC
    assert q.trade_type == "BUY"


def test_cursor_roundtrip_and_mode_binding() -> None:
    event_id = str(uuid4())
    token = _encode_cursor(NOW, event_id, None)
    decoded = _decode_cursor(token)
    assert decoded.event_time == NOW and decoded.tie_breaker == event_id
    assert "=" not in token  # url-safe, padding 제거

    with pytest.raises(ValidationError, match="granularity"):
        query(cursor=token, granularity="minute")


def test_duration_cursor_must_carry_matching_window() -> None:
    token = _encode_cursor(
        NOW, str(uuid4()), None, start_time=NOW - timedelta(minutes=10), end_time=NOW
    )
    assert query(cursor=token, duration=10).cursor == token
    with pytest.raises(ValidationError, match="duration"):
        query(cursor=token, duration=5)
    with pytest.raises(ValidationError):
        query(cursor=_encode_cursor(NOW, str(uuid4()), None), duration=10)


def test_condition_parameters_are_numbered_in_order() -> None:
    q = query(ticker="AAPL", tradeType="SELL", marketCode="NASDAQ")
    time_range = stock_fetcher.StockTradeTimeRange(
        start_time=NOW - timedelta(hours=1), end_time=NOW
    )
    conditions, params = StockTradeRepository._build_query_conditions(q, time_range)

    assert conditions == [
        "event_time BETWEEN $1 AND $2",
        "ticker = $3",
        "trade_type = $4",
        "market_code = $5",
    ]
    assert params[2:] == ["AAPL", "SELL", "NASDAQ"]


class FakeConnection:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(self, sql: str, *params: Any) -> list[dict[str, Any]]:
        self.calls.append((sql, params))
        limit = params[-1]
        return self.rows[:limit]


def _raw_row(offset: int) -> dict[str, Any]:
    return {
        "event_time": NOW - timedelta(seconds=offset),
        "event_id": uuid4(),
        "ticker": "AAPL",
        "price": Decimal("101.25"),
        "volume": 10,
        "trade_type": "BUY",
        "trade_id": uuid4(),
        "market_code": "NASDAQ",
        "currency_code": "USD",
    }


def _patch_connection(monkeypatch: pytest.MonkeyPatch, conn: FakeConnection) -> None:
    @asynccontextmanager
    async def fake_get_connection():
        yield conn

    monkeypatch.setattr(stock_fetcher, "get_connection", fake_get_connection)


def test_raw_page_sets_next_cursor_when_more_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConnection([_raw_row(i) for i in range(3)])
    _patch_connection(monkeypatch, conn)

    response = asyncio.run(StockTradeRepository.fetch_trades(query(limit=2, duration=10)))

    assert response.metadata.count == 2
    assert response.metadata.cursor.has_more is True
    next_cursor = _decode_cursor(response.metadata.cursor.next or "")
    assert next_cursor.tie_breaker == str(conn.rows[1]["event_id"])
    # duration 창이 cursor 에 고정되어 다음 페이지도 같은 범위를 본다
    assert next_cursor.end_time is not None
    sql, params = conn.calls[0]
    assert "ORDER BY event_time DESC, event_id DESC" in sql
    assert params[-1] == 3  # limit + 1 로 다음 페이지 유무 판단


def test_cursor_page_adds_keyset_condition(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConnection([_raw_row(0)])
    _patch_connection(monkeypatch, conn)
    token = _encode_cursor(NOW, str(uuid4()), None)

    response = asyncio.run(StockTradeRepository.fetch_trades(query(cursor=token)))

    sql, params = conn.calls[0]
    assert "(event_time, event_id) < ($1, $2)" in sql
    assert isinstance(params[1], UUID)
    assert response.metadata.cursor.has_more is False
    assert response.metadata.cursor.next is None


def test_aggregate_page_uses_time_bucket(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [
        {
            "event_time": NOW,
            "ticker": "AAPL",
            "open": Decimal("1"),
            "high": Decimal("3"),
            "low": Decimal("1"),
            "close": Decimal("2"),
            "volume": 6,
            "trade_count": 3,
        }
    ]
    conn = FakeConnection(rows)
    _patch_connection(monkeypatch, conn)

    response = asyncio.run(
        StockTradeRepository.fetch_trades(query(granularity="hour", ticker="AAPL"))
    )

    sql, _ = conn.calls[0]
    assert "time_bucket('1 hour', event_time)" in sql
    assert response.metadata.granularity == "hour"
    assert response.data[0].trade_count == 3

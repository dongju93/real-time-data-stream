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


@pytest.fixture(autouse=True)
def reset_cagg_probe() -> Any:
    stock_fetcher._cagg_probe.reset()
    yield
    stock_fetcher._cagg_probe.reset()


class FakeConnection:
    def __init__(self, rows: list[dict[str, Any]], cagg_columns: int = 0) -> None:
        self.rows = rows
        self.cagg_columns = cagg_columns
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def fetchval(self, sql: str, *params: Any) -> int:
        assert "information_schema.columns" in sql
        return self.cagg_columns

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
    assert "stock_trades_1min" not in sql
    assert response.metadata.granularity == "hour"
    assert response.metadata.aggregate_source == "raw"
    assert response.data[0].trade_count == 3


def _aggregate_row() -> dict[str, Any]:
    return {
        "event_time": NOW,
        "ticker": "AAPL",
        "open": Decimal("1"),
        "high": Decimal("3"),
        "low": Decimal("1"),
        "close": Decimal("2"),
        "volume": 6,
        "trade_count": 3,
    }


def test_aggregate_uses_continuous_aggregate_with_raw_edges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = FakeConnection([_aggregate_row()], cagg_columns=2)
    _patch_connection(monkeypatch, conn)
    start = datetime(2026, 7, 1, 10, 0, 30, tzinfo=UTC)
    end = datetime(2026, 7, 1, 12, 15, 10, tzinfo=UTC)

    response = asyncio.run(
        StockTradeRepository.fetch_trades(
            query(granularity="hour", ticker="AAPL", startTime=start, endTime=end)
        )
    )

    sql, params = conn.calls[0]
    assert "FROM stock_trades_1min" in sql
    assert "UNION ALL" in sql
    assert "first(open_price, first_trade_at)" in sql
    assert "time_bucket('1 hour', bucket)" in sql
    # 온전한 분 [10:01, 12:15) 은 분 버킷, 잘린 가장자리는 원본에서 계산
    assert list(params[:6]) == [
        "AAPL",
        datetime(2026, 7, 1, 10, 1, tzinfo=UTC),
        datetime(2026, 7, 1, 12, 15, tzinfo=UTC),
        start,
        datetime(2026, 7, 1, 10, 1, tzinfo=UTC),
        datetime(2026, 7, 1, 12, 15, tzinfo=UTC),
    ]
    # ticker 파라미터($1)를 두 하위 쿼리가 같이 쓴다
    assert sql.count("ticker = $1") == 2
    assert response.metadata.aggregate_source == "continuous_aggregate"


def test_trade_type_filter_forces_raw_aggregate(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConnection([_aggregate_row()], cagg_columns=2)
    _patch_connection(monkeypatch, conn)

    response = asyncio.run(
        StockTradeRepository.fetch_trades(query(granularity="minute", tradeType="BUY"))
    )

    assert "stock_trades_1min" not in conn.calls[0][0]
    assert response.metadata.aggregate_source == "raw"


def test_sub_minute_range_uses_raw(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConnection([_aggregate_row()], cagg_columns=2)
    _patch_connection(monkeypatch, conn)
    start = datetime(2026, 7, 1, 10, 0, 5, tzinfo=UTC)

    asyncio.run(
        StockTradeRepository.fetch_trades(
            query(
                granularity="minute",
                startTime=start,
                endTime=start + timedelta(seconds=30),
            )
        )
    )
    assert "stock_trades_1min" not in conn.calls[0][0]


def test_unbounded_aggregate_reads_view_only(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConnection([_aggregate_row()], cagg_columns=2)
    _patch_connection(monkeypatch, conn)

    asyncio.run(StockTradeRepository.fetch_trades(query(granularity="day")))

    sql, params = conn.calls[0]
    assert "FROM stock_trades_1min" in sql
    assert "UNION ALL" not in sql
    assert list(params) == [1001]


def test_raw_setting_disables_continuous_aggregate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = FakeConnection([_aggregate_row()], cagg_columns=2)
    _patch_connection(monkeypatch, conn)
    monkeypatch.setattr(
        stock_fetcher,
        "get_config_or",
        lambda section, subsection, key, default: "raw",
    )

    asyncio.run(StockTradeRepository.fetch_trades(query(granularity="minute")))
    assert "stock_trades_1min" not in conn.calls[0][0]

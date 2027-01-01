"""통합 테스트 보조: DB 에 체결을 직접 넣고, WS·SSE 로 결과를 기다린다."""

import asyncio
import uuid
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import asyncpg
import httpx
import orjson

from database.connector import load_database_settings

COLUMNS = [
    "event_time",
    "event_id",
    "ticker",
    "price",
    "volume",
    "trade_type",
    "trade_id",
    "market_code",
    "currency_code",
]


async def connect() -> asyncpg.Connection:
    settings = load_database_settings()
    return await asyncpg.connect(
        host=settings.host,
        port=settings.port,
        user=settings.user,
        password=settings.password.get_secret_value(),
        database=settings.database,
    )


async def insert_trades(
    ticker: str,
    prices: Sequence[float],
    volume: int = 100,
    volumes: Sequence[int] | None = None,
    event_times: Sequence[datetime] | None = None,
) -> None:
    """한 트랜잭션으로 체결을 넣는다(CDC 가 그대로 Kafka 로 흘려보낸다)."""
    now = datetime.now(tz=UTC)
    rows: list[tuple[Any, ...]] = []
    for index, price in enumerate(prices):
        rows.append(
            (
                event_times[index] if event_times is not None else now,
                uuid.uuid4(),
                ticker,
                Decimal(f"{price:.2f}"),
                volumes[index] if volumes is not None else volume,
                "BUY",
                uuid.uuid4(),
                "NASDAQ",
                "USD",
            )
        )
    conn = await connect()
    try:
        await conn.copy_records_to_table("stock_trades", records=rows, columns=COLUMNS)
    finally:
        await conn.close()


async def sse_events(
    client: httpx.AsyncClient, path: str, params: Any = None
) -> AsyncIterator[dict[str, Any]]:
    """SSE 스트림을 이벤트 dict 로 읽는다."""
    async with client.stream("GET", path, params=params, timeout=None) as response:
        response.raise_for_status()
        fields: dict[str, Any] = {}
        async for line in response.aiter_lines():
            if line == "":
                if fields:
                    yield fields
                fields = {}
                continue
            if line.startswith(":"):
                continue
            key, _, value = line.partition(": ")
            fields[key] = orjson.loads(value) if key == "data" else value


async def wait_for(predicate_coro: Any, timeout: float) -> Any:
    return await asyncio.wait_for(predicate_coro, timeout=timeout)


async def refresh_minute_aggregate(start: datetime, end: datetime) -> None:
    conn = await connect()
    try:
        await conn.execute(
            "CALL refresh_continuous_aggregate('stock_trades_1min', $1::timestamptz, $2::timestamptz)", start, end
        )
    finally:
        await conn.close()


async def raw_aggregate(
    ticker: str, interval: str, start: datetime, end: datetime
) -> list[dict[str, Any]]:
    """원본 테이블 기준 OHLCV — continuous aggregate 경로 결과와 비교용."""
    conn = await connect()
    try:
        rows = await conn.fetch(
            f"""
            SELECT time_bucket('{interval}', event_time) AS event_time, ticker,
                   first(price, event_time) AS open, max(price) AS high,
                   min(price) AS low, last(price, event_time) AS close,
                   sum(volume) AS volume, count(*) AS trade_count
            FROM stock_trades
            WHERE ticker = $1 AND event_time BETWEEN $2 AND $3
            GROUP BY 1, ticker
            ORDER BY 1 DESC
            """,
            ticker,
            start,
            end,
        )
    finally:
        await conn.close()
    return [dict(row) for row in rows]

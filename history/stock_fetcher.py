"""
PostgreSQL 의 지난 기간 주식 데이터를 조회
"""

import base64
import binascii
import json
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any, Literal, Self
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)
from pydantic.alias_generators import to_camel

from asyncpg import Connection

from database import get_connection
from utils import get_config_or, logger_instance

from .validation_mixins import UppercaseAlphabetValidationMixin

logger = logger_instance("history")

MAX_QUERY_RANGE = timedelta(days=30)
MAX_QUERY_DURATION_MINUTES = int(MAX_QUERY_RANGE.total_seconds() // 60)
MAX_PAGE_LIMIT = 1000
Granularity = Literal["minute", "hour", "day"]
GRANULARITY_INTERVALS: dict[Granularity, str] = {
    "minute": "1 minute",
    "hour": "1 hour",
    "day": "1 day",
}
AggregateSource = Literal["raw", "continuous_aggregate"]

# 01-ddl.sql 의 1분 continuous aggregate. 시가/종가를 정확히 다시 묶으려면
# 버킷별 첫/마지막 체결 시각 컬럼이 필요하다(예전 정의에는 없다).
CONTINUOUS_AGGREGATE_VIEW = "stock_trades_1min"
_CAGG_REQUIRED_COLUMNS = ("first_trade_at", "last_trade_at")
_CAGG_RECHECK_SECONDS = 60.0


def _floor_minute(value: datetime) -> datetime:
    return value.replace(second=0, microsecond=0)


def _ceil_minute(value: datetime) -> datetime:
    floored = _floor_minute(value)
    return floored if floored == value else floored + timedelta(minutes=1)


class _ContinuousAggregateProbe:
    """`stock_trades_1min` 이 필요한 컬럼을 갖췄는지 한 번 확인해 캐시한다.

    없으면(예전 DDL 로 만든 DB) 원본 집계로 동작하고 60초 뒤 다시 확인한다.
    마이그레이션: docker/data-pipeline/postgres/migrations/001_stock_trades_1min_v2.sql
    """

    def __init__(self) -> None:
        self._available: bool | None = None
        self._checked_at = 0.0

    async def available(self, conn: Connection) -> bool:
        now = time.monotonic()
        if self._available is True:
            return True
        if self._available is False and now - self._checked_at < _CAGG_RECHECK_SECONDS:
            return False
        found = await conn.fetchval(
            "SELECT count(*) FROM information_schema.columns "
            "WHERE table_name = $1 AND column_name = ANY($2::text[])",
            CONTINUOUS_AGGREGATE_VIEW,
            list(_CAGG_REQUIRED_COLUMNS),
        )
        available = found == len(_CAGG_REQUIRED_COLUMNS)
        if not available and self._available is None:
            logger.warning(
                f"{CONTINUOUS_AGGREGATE_VIEW} lacks {_CAGG_REQUIRED_COLUMNS}; "
                "aggregated history queries scan stock_trades",
                extra={"event": "history.cagg_unavailable"},
            )
        self._available = available
        self._checked_at = now
        return available

    def reset(self) -> None:
        self._available = None
        self._checked_at = 0.0


_cagg_probe = _ContinuousAggregateProbe()


class StockTradeCursor(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: Literal[1]
    event_time: datetime
    tie_breaker: Annotated[str, Field(min_length=1)]
    granularity: Granularity | None
    start_time: datetime | None = None
    end_time: datetime | None = None

    @field_validator("event_time")
    @classmethod
    def normalize_event_time(cls, value: datetime) -> datetime:
        """Normalize cursor timestamps to UTC and reject ambiguous timestamps."""
        if value.tzinfo is None:
            raise ValueError("Cursor event_time must include a timezone")
        return value.astimezone(UTC)

    @field_validator("start_time", "end_time")
    @classmethod
    def normalize_range_time(cls, value: datetime | None) -> datetime | None:
        """Normalize optional cursor range timestamps to UTC."""
        if value is None:
            return value
        if value.tzinfo is None:
            raise ValueError("Cursor time range must include a timezone")
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def validate_time_range(self) -> Self:
        """Validate the optional fixed time range carried by the cursor."""
        if (self.start_time is None) != (self.end_time is None):
            raise ValueError("Cursor time range is incomplete")
        if (
            self.start_time is not None
            and self.end_time is not None
            and self.start_time >= self.end_time
        ):
            raise ValueError("Cursor time range is invalid")
        return self


def _encode_cursor(
    event_time: datetime,
    tie_breaker: str,
    granularity: Granularity | None,
    start_time: datetime | None = None,
    end_time: datetime | None = None,
) -> str:
    cursor = StockTradeCursor(
        version=1,
        event_time=event_time,
        tie_breaker=tie_breaker,
        granularity=granularity,
        start_time=start_time,
        end_time=end_time,
    )
    payload = json.dumps(
        cursor.model_dump(
            mode="json",
            exclude={"start_time", "end_time"} if cursor.start_time is None else None,
        ),
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return base64.urlsafe_b64encode(payload).rstrip(b"=").decode("ascii")


def _decode_cursor(value: str) -> StockTradeCursor:
    try:
        encoded = value.encode("ascii")
        padding = b"=" * (-len(encoded) % 4)
        payload = base64.b64decode(
            encoded + padding,
            altchars=b"-_",
            validate=True,
        )
        return StockTradeCursor.model_validate_json(payload)
    except (
        UnicodeEncodeError,
        binascii.Error,
        ValidationError,
    ) as exc:
        raise ValueError("Invalid cursor") from exc


class StockTradeQuery(BaseModel, UppercaseAlphabetValidationMixin):
    model_config = ConfigDict(alias_generator=to_camel, extra="forbid")

    duration: Annotated[
        int | None,
        Field(
            None,
            description="Duration in minutes from current time",
            ge=1,
            le=MAX_QUERY_DURATION_MINUTES,
        ),
    ] = None
    start_time: Annotated[
        datetime | None,
        Field(None, description="Range start time in ISO 8601 format"),
    ] = None
    end_time: Annotated[
        datetime | None,
        Field(None, description="Range end time in ISO 8601 format"),
    ] = None
    ticker: Annotated[str | None, Field(None, description="Stock ticker symbol")] = None
    trade_type: Annotated[
        str | None, Field(None, description="Trade type (BUY/SELL)")
    ] = None
    market_code: Annotated[str | None, Field(None, description="Market code")] = None
    granularity: Annotated[
        Granularity | None,
        Field(None, description="Aggregation granularity (minute/hour/day)"),
    ] = None
    cursor: Annotated[
        str | None,
        Field(None, description="Opaque cursor returned by the previous page"),
    ] = None
    limit: Annotated[
        int,
        Field(
            MAX_PAGE_LIMIT,
            description="Maximum number of trades returned per page",
            ge=1,
            le=MAX_PAGE_LIMIT,
        ),
    ] = MAX_PAGE_LIMIT

    @field_validator("trade_type")
    @classmethod
    def validate_trade_type(cls, value: str | None) -> str | None:
        """Validate trade type."""
        if value is None:
            return value
        value_upper: str = value.upper()
        if value_upper not in ["BUY", "SELL"]:
            raise ValueError("Invalid trade type - must be BUY or SELL")
        return value_upper

    @field_validator("start_time", "end_time")
    @classmethod
    def normalize_time(cls, value: datetime | None) -> datetime | None:
        """Normalize range timestamps to UTC, treating naive values as UTC."""
        if value is None:
            return value
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def validate_time_filters(self) -> Self:
        """Validate duration and explicit time range filters."""
        has_start_time = self.start_time is not None
        has_end_time = self.end_time is not None

        if has_start_time != has_end_time:
            raise ValueError("startTime and endTime must be provided together")

        if self.duration is not None and has_start_time:
            raise ValueError("duration cannot be used with startTime and endTime")

        if self.start_time is None or self.end_time is None:
            return self

        if self.start_time >= self.end_time:
            raise ValueError("startTime must be earlier than endTime")

        if self.end_time - self.start_time > MAX_QUERY_RANGE:
            raise ValueError("Time range cannot exceed 30 days")

        now = datetime.now(tz=UTC)
        if self.start_time > now or self.end_time > now:
            raise ValueError("startTime and endTime cannot be in the future")

        return self

    @model_validator(mode="after")
    def validate_cursor(self) -> Self:
        """Validate the cursor structure and its query mode."""
        if self.cursor is None:
            return self

        cursor = _decode_cursor(self.cursor)
        if cursor.granularity != self.granularity:
            raise ValueError("Cursor granularity does not match the query")

        if self.granularity is None:
            try:
                UUID(cursor.tie_breaker)
            except ValueError as exc:
                raise ValueError("Invalid cursor") from exc

        if self.duration is not None:
            if cursor.start_time is None or cursor.end_time is None:
                raise ValueError("Duration cursor does not contain a fixed time range")
            if cursor.end_time - cursor.start_time != timedelta(minutes=self.duration):
                raise ValueError("Cursor duration does not match the query")
        elif cursor.start_time is not None or cursor.end_time is not None:
            raise ValueError("Duration cursor requires duration")

        return self


class StockTrade(BaseModel):
    """A single persisted stock trade."""

    model_config = ConfigDict(extra="forbid")

    event_time: AwareDatetime
    event_id: UUID
    ticker: Annotated[str, Field(min_length=1, max_length=10)]
    price: Annotated[Decimal, Field(max_digits=12, decimal_places=2)]
    volume: int
    trade_type: Annotated[str, Field(min_length=1, max_length=10)]
    trade_id: UUID
    market_code: Annotated[str | None, Field(max_length=10)] = None
    currency_code: Annotated[
        str | None,
        Field(min_length=3, max_length=3),
    ] = None


class StockTradeAggregate(BaseModel):
    """An OHLCV bucket returned for an aggregated stock trade query."""

    model_config = ConfigDict(extra="forbid")

    event_time: AwareDatetime
    ticker: Annotated[str, Field(min_length=1, max_length=10)]
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    trade_count: Annotated[int, Field(ge=0)]


class StockTradeFilters(BaseModel):
    """Filter values applied to the query."""

    model_config = ConfigDict(extra="forbid")

    duration: int | None
    ticker: str | None
    trade_type: str | None
    market_code: str | None


class StockTradeTimeRange(BaseModel):
    """Resolved UTC time range applied to the query."""

    model_config = ConfigDict(extra="forbid")

    start_time: AwareDatetime
    end_time: AwareDatetime


class StockTradeCursorMetadata(BaseModel):
    """Cursor pagination state for the current response."""

    model_config = ConfigDict(extra="forbid")

    current: str | None
    next: str | None
    limit: Annotated[int, Field(ge=1, le=MAX_PAGE_LIMIT)]
    has_more: bool


class StockTradeResponseMetadata(BaseModel):
    """Standard metadata shared by raw and aggregated trade responses."""

    model_config = ConfigDict(extra="forbid")

    count: Annotated[int, Field(ge=0)]
    filters: StockTradeFilters
    granularity: Granularity | None
    # 집계 조회가 읽은 곳: 원본 테이블 또는 continuous aggregate(분 버킷)
    aggregate_source: AggregateSource | None = None
    time_range: StockTradeTimeRange | None
    cursor: StockTradeCursorMetadata


class StockTradeResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    data: list[StockTrade] | list[StockTradeAggregate]
    metadata: StockTradeResponseMetadata


class StockTradeRepository:
    """Repository class for handling stock trade data operations with SQL injection protection."""

    @classmethod
    def _build_query_conditions(
        cls,
        query: StockTradeQuery,
        time_range: StockTradeTimeRange | None,
    ) -> tuple[list[str], list[Any]]:
        """Build parameterized query conditions with validation."""
        conditions: list[str] = []
        params: list[Any] = []
        # Index for parameterized queries position
        param_index = 1

        # Apply the exact resolved range also exposed in response metadata.
        if time_range is not None:
            conditions.append(
                f"event_time BETWEEN ${param_index} AND ${param_index + 1}"
            )
            params.extend([time_range.start_time, time_range.end_time])
            param_index += 2

        # Add ticker filter
        if query.ticker is not None:
            conditions.append(f"ticker = ${param_index}")
            params.append(query.ticker)
            param_index += 1

        # Add trade_type filter
        if query.trade_type is not None:
            conditions.append(f"trade_type = ${param_index}")
            params.append(query.trade_type)
            param_index += 1

        # Add market_code filter
        if query.market_code is not None:
            conditions.append(f"market_code = ${param_index}")
            params.append(query.market_code)
            param_index += 1

        return conditions, params

    @staticmethod
    def _resolve_time_range(
        query: StockTradeQuery,
        cursor: StockTradeCursor | None = None,
    ) -> StockTradeTimeRange | None:
        """Resolve explicit or duration-based filters to one UTC time range."""
        if query.start_time is not None and query.end_time is not None:
            return StockTradeTimeRange(
                start_time=query.start_time,
                end_time=query.end_time,
            )

        if query.duration is None:
            return None

        if cursor is not None:
            if cursor.start_time is None or cursor.end_time is None:
                raise ValueError("Duration cursor does not contain a fixed time range")
            return StockTradeTimeRange(
                start_time=cursor.start_time,
                end_time=cursor.end_time,
            )

        end_time = datetime.now(tz=UTC)
        return StockTradeTimeRange(
            start_time=end_time - timedelta(minutes=query.duration),
            end_time=end_time,
        )

    @classmethod
    def _aggregate_sql(
        cls,
        query: StockTradeQuery,
        time_range: StockTradeTimeRange | None,
        source: AggregateSource,
    ) -> tuple[str, list[Any]]:
        """분/시간/일 OHLCV 집계 SQL(커서·정렬·LIMIT 제외)과 파라미터."""
        assert query.granularity is not None
        interval = GRANULARITY_INTERVALS[query.granularity]

        if source == "raw":
            conditions, params = cls._build_query_conditions(query, time_range)
            where_clause = " WHERE " + " AND ".join(conditions) if conditions else ""
            bucket = f"time_bucket('{interval}', event_time)"
            return (
                f"""
                    SELECT
                        {bucket} AS event_time,
                        ticker,
                        first(price, event_time) AS open,
                        max(price) AS high,
                        min(price) AS low,
                        last(price, event_time) AS close,
                        sum(volume) AS volume,
                        count(*) AS trade_count
                    FROM stock_trades
                    {where_clause}
                    GROUP BY {bucket}, ticker
                """,
                params,
            )

        # continuous aggregate 경로: 완전히 포함되는 분 버킷은 stock_trades_1min 에서,
        # 범위 양 끝의 잘린 분은 원본에서 분 단위로 집계해 합친 뒤 요청 단위로 다시
        # 묶는다. 시가/종가는 분 버킷의 첫/마지막 체결 시각으로 고르므로 market_code
        # 가 여러 개여도 원본 집계와 같은 값이 나온다.
        params: list[Any] = []

        def bind(value: Any) -> str:
            params.append(value)
            return f"${len(params)}"

        filters = ""
        if query.ticker is not None:
            filters += f" AND ticker = {bind(query.ticker)}"
        if query.market_code is not None:
            filters += f" AND market_code = {bind(query.market_code)}"

        if time_range is None:
            minute_rows = f"""
                SELECT bucket, ticker, open_price, high_price, low_price, close_price,
                       total_volume, trade_count, first_trade_at, last_trade_at
                FROM {CONTINUOUS_AGGREGATE_VIEW}
                WHERE TRUE{filters}
            """
        else:
            start, end = time_range.start_time, time_range.end_time
            inner_start, inner_end = _ceil_minute(start), _floor_minute(end)
            minute_rows = f"""
                SELECT bucket, ticker, open_price, high_price, low_price, close_price,
                       total_volume, trade_count, first_trade_at, last_trade_at
                FROM {CONTINUOUS_AGGREGATE_VIEW}
                WHERE bucket >= {bind(inner_start)} AND bucket < {bind(inner_end)}{filters}
                UNION ALL
                SELECT time_bucket('1 minute', event_time), ticker,
                       first(price, event_time), max(price), min(price),
                       last(price, event_time), sum(volume), count(*),
                       min(event_time), max(event_time)
                FROM stock_trades
                WHERE ((event_time >= {bind(start)} AND event_time < {bind(inner_start)})
                    OR (event_time >= {bind(inner_end)} AND event_time <= {bind(end)})){filters}
                GROUP BY 1, ticker, market_code
            """

        return (
            f"""
                SELECT
                    time_bucket('{interval}', bucket) AS event_time,
                    ticker,
                    first(open_price, first_trade_at) AS open,
                    max(high_price) AS high,
                    min(low_price) AS low,
                    last(close_price, last_trade_at) AS close,
                    sum(total_volume)::bigint AS volume,
                    sum(trade_count)::bigint AS trade_count
                FROM ({minute_rows}) AS minute_rows
                GROUP BY 1, ticker
            """,
            params,
        )

    @classmethod
    async def _choose_aggregate_source(
        cls,
        conn: Connection,
        query: StockTradeQuery,
        time_range: StockTradeTimeRange | None,
    ) -> AggregateSource:
        """continuous aggregate 를 쓸 수 있으면 그쪽을, 아니면 원본 집계를 고른다."""
        if get_config_or("history", "aggregation", "source", "auto") == "raw":
            return "raw"
        # 분 버킷에는 거래 유형 차원이 없다.
        if query.trade_type is not None:
            return "raw"
        # 한 분 안의 짧은 범위는 원본이 더 단순하고 정확하다.
        if time_range is not None and (
            _ceil_minute(time_range.start_time) >= _floor_minute(time_range.end_time)
        ):
            return "raw"
        if not await _cagg_probe.available(conn):
            return "raw"
        return "continuous_aggregate"

    @classmethod
    async def fetch_trades(cls, query: StockTradeQuery) -> StockTradeResponse:
        """Fetch stock trades from the database with optional filters.

        집계 조회(`granularity`)는 가능하면 continuous aggregate(`stock_trades_1min`)
        를 읽는다(성능 요구사항 #3 — 30일 분 집계 원본 계산 약 7초 → 수십 ms).
        응답 `metadata.aggregate_source` 로 어느 경로를 썼는지 알린다.
        """
        cursor = _decode_cursor(query.cursor) if query.cursor is not None else None
        time_range = cls._resolve_time_range(query, cursor)
        page_size = query.limit + 1

        async with get_connection() as conn:
            aggregate_source: AggregateSource | None = None
            if query.granularity is not None:
                aggregate_source = await cls._choose_aggregate_source(
                    conn, query, time_range
                )
                inner_sql, params = cls._aggregate_sql(
                    query, time_range, aggregate_source
                )
                cursor_clause = ""
                if cursor is not None:
                    cursor_param_index = len(params) + 1
                    cursor_clause = (
                        "WHERE (event_time, ticker) "
                        f"< (${cursor_param_index}, ${cursor_param_index + 1})"
                    )
                    params.extend([cursor.event_time, cursor.tie_breaker])

                params.append(page_size)
                sql_query = f"""
                    SELECT *
                    FROM ({inner_sql}) AS aggregated_trades
                    {cursor_clause}
                    ORDER BY event_time DESC, ticker DESC
                    LIMIT ${len(params)}
                """
                tie_breaker_column = "ticker"
            else:
                conditions, params = cls._build_query_conditions(query, time_range)
                if cursor is not None:
                    cursor_param_index = len(params) + 1
                    conditions.append(
                        "(event_time, event_id) "
                        f"< (${cursor_param_index}, ${cursor_param_index + 1})"
                    )
                    params.extend([cursor.event_time, UUID(cursor.tie_breaker)])

                where_clause = (
                    " WHERE " + " AND ".join(conditions) if conditions else ""
                )
                params.append(page_size)
                sql_query = (
                    "SELECT * FROM stock_trades"
                    + where_clause
                    + " ORDER BY event_time DESC, event_id DESC"
                    + f" LIMIT ${len(params)}"
                )
                tie_breaker_column = "event_id"

            result = await conn.fetch(sql_query, *params)

        has_more = len(result) > query.limit
        page_result = result[: query.limit]
        next_cursor = None
        if has_more and page_result:
            last_record = page_result[-1]
            next_cursor = _encode_cursor(
                event_time=last_record["event_time"],
                tie_breaker=str(last_record[tie_breaker_column]),
                granularity=query.granularity,
                start_time=(
                    time_range.start_time
                    if query.duration is not None and time_range is not None
                    else None
                ),
                end_time=(
                    time_range.end_time
                    if query.duration is not None and time_range is not None
                    else None
                ),
            )

        logger.info(
            f"Fetched {len(page_result)} stock trades",
            extra={
                "event": "history.fetched",
                "rows": len(page_result),
                "granularity": query.granularity,
                "aggregate_source": aggregate_source,
            },
        )

        data: list[StockTrade] | list[StockTradeAggregate]
        if query.granularity is None:
            data = [StockTrade.model_validate(dict(record)) for record in page_result]
        else:
            data = [
                StockTradeAggregate.model_validate(dict(record))
                for record in page_result
            ]

        return StockTradeResponse(
            data=data,
            metadata=StockTradeResponseMetadata(
                count=len(data),
                filters=StockTradeFilters(
                    duration=query.duration,
                    ticker=query.ticker,
                    trade_type=query.trade_type,
                    market_code=query.market_code,
                ),
                granularity=query.granularity,
                aggregate_source=aggregate_source,
                time_range=time_range,
                cursor=StockTradeCursorMetadata(
                    current=query.cursor,
                    next=next_cursor,
                    limit=query.limit,
                    has_more=has_more,
                ),
            ),
        )

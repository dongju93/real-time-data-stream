"""
초당 주식 거래 데이터를 생성하여 PostgreSQL 데이터베이스에 삽입
"""

import asyncio
import random
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

import numpy as np
from pydantic import BaseModel, ConfigDict, Field, field_validator
from pydantic.alias_generators import to_camel
from uuid_utils import UUID, uuid4, uuid7

from database.connector import get_connection
from utils.config_loader import get_config, get_section
from utils.logger import logger_instance

logger = logger_instance("generator")

GenerationMode = Literal["continuous", "historical"]
GenerationState = Literal["idle", "running", "completed", "failed", "stopped"]


class StockGenerationRequest(BaseModel):
    """Configuration for continuous generation or a finite historical seed."""

    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,
        extra="forbid",
    )

    mode: GenerationMode = "continuous"
    total_records: Annotated[int, Field(ge=1, le=5_000_000)] = 1_296_000
    days: Annotated[int, Field(ge=1, le=30)] = 30
    batch_size: Annotated[int, Field(ge=100, le=50_000)] = 10_000


class StockGenerationStatus(BaseModel):
    """Observable state for a lifespan-managed generation task."""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    mode: GenerationMode | None
    state: GenerationState
    requested_records: int | None
    inserted_records: int
    batch_size: int | None
    range_start: datetime | None
    range_end: datetime | None
    started_at: datetime | None
    finished_at: datetime | None
    error: str | None


class StockGenerationStartResponse(BaseModel):
    """Backward-compatible acknowledgement plus generation progress."""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    status: Literal["success"] = "success"
    message: str
    generation: StockGenerationStatus


class TradeData(BaseModel):
    """개별 트레이드 데이터를 나타내는 Pydantic 모델 - 강화된 데이터 검증"""

    event_time: Annotated[datetime, Field(description="거래 발생 시간")]
    event_id: Annotated[UUID, Field(description="이벤트 고유 식별자")]
    ticker: Annotated[str, Field(min_length=1, max_length=10, description="주식 심볼")]
    price: Annotated[
        float, Field(gt=0, le=10000, description="거래 가격 (0 초과 10,000 이하)")
    ]
    volume: Annotated[
        int, Field(gt=0, le=1000000, description="거래량 (0 초과 1,000,000 이하)")
    ]
    trade_type: Annotated[Literal["BUY", "SELL"], Field(description="거래 유형")]
    trade_id: Annotated[UUID, Field(description="거래 고유 식별자")]
    market_code: Annotated[
        str, Field(min_length=1, max_length=20, description="시장 코드")
    ]
    currency_code: Annotated[
        str, Field(min_length=3, max_length=3, description="통화 코드 (3자리)")
    ]

    @field_validator("ticker")
    @classmethod
    def ticker_must_be_uppercase(cls, v):
        """ticker는 대문자여야 함"""
        return v.upper()

    @field_validator("currency_code")
    @classmethod
    def currency_code_must_be_uppercase(cls, v):
        """통화 코드는 대문자여야 함"""
        return v.upper()

    @field_validator("price")
    @classmethod
    def price_precision(cls, v):
        """가격은 소수점 둘째 자리까지만 허용"""
        return round(v, 2)

    def to_tuple(self) -> tuple:
        """데이터베이스 삽입을 위한 튜플 변환"""
        return (
            self.event_time,
            self.event_id,
            self.ticker,
            self.price,
            self.volume,
            self.trade_type,
            self.trade_id,
            self.market_code,
            self.currency_code,
        )

    model_config = {
        "arbitrary_types_allowed": True,
        "json_schema_extra": {
            "example": {
                "event_time": "2025-01-02T12:34:56.789Z",
                "event_id": "01234567-89ab-cdef-0123-456789abcdef",
                "ticker": "AAPL",
                "price": 150.25,
                "volume": 1000,
                "trade_type": "BUY",
                "trade_id": "fedcba98-7654-3210-fedc-ba9876543210",
                "market_code": "NASDAQ",
                "currency_code": "USD",
            }
        },
    }


def _price_model_settings() -> dict[str, float]:
    try:
        return get_section("stock_generator", "price_model")
    except KeyError:
        return {}


class MarketModel:
    """연속 생성 모드의 ticker 별 가격·거래량 모델 (이상 거래 탐지 #12 검증용).

    예전에는 체결마다 가격을 [price_min, price_max] 균등분포에서 새로 뽑았다.
    그러면 같은 ticker 의 연속 체결가가 수십 % 씩 튀어 '정상'과 '이상'을 구분할
    수 없다. 여기서는 ticker 마다 기준가(anchor)를 두고 로그 가격 편차를
    평균 회귀 랜덤워크(이산 Ornstein-Uhlenbeck)로 움직인다.

        x[t+1] = x[t] * (1 - mean_reversion) + volatility * N(0, 1)
        price  = anchor * exp(x)

    정상 상태 표준편차 ≈ volatility / sqrt(2 * mean_reversion)
    (기본값 0.0005 / sqrt(0.02) ≈ 0.35%) 라 5% 임계값에 걸리지 않는다.

    탐지 규칙을 실제로 확인할 수 있도록 작은 확률로 이상 체결을 섞는다.
    - price spike: 그 체결 하나만 ±spike_magnitude 만큼 벗어남(기준가는 유지)
    - volume spike: 그 체결 거래량을 volume_spike_multiplier 배
    - burst: 배치마다 burst_probability 확률로 한 ticker 에 burst_trades 건 추가
    """

    def __init__(
        self,
        tickers: list[str],
        rng: np.random.Generator,
        price_min: float,
        price_max: float,
        settings: dict[str, float],
    ) -> None:
        self._rng = rng
        self._anchor = {
            ticker: float(rng.uniform(price_min, price_max)) for ticker in tickers
        }
        self._offset = dict.fromkeys(tickers, 0.0)
        self.volatility = float(settings.get("volatility", 0.0005))
        self.mean_reversion = float(settings.get("mean_reversion", 0.01))
        self.spike_probability = float(settings.get("spike_probability", 0.0005))
        self.spike_magnitude = float(settings.get("spike_magnitude", 0.08))
        self.volume_spike_probability = float(
            settings.get("volume_spike_probability", 0.0005)
        )
        self.volume_spike_multiplier = float(
            settings.get("volume_spike_multiplier", 20.0)
        )
        self.burst_probability = float(settings.get("burst_probability", 0.05))
        self.burst_trades = int(settings.get("burst_trades", 600))

    def next_price(self, ticker: str) -> float:
        offset = self._offset[ticker] * (1 - self.mean_reversion) + float(
            self._rng.normal(0.0, self.volatility)
        )
        self._offset[ticker] = offset
        price = self._anchor[ticker] * float(np.exp(offset))
        if self._rng.random() < self.spike_probability:
            direction = 1.0 if self._rng.random() < 0.5 else -1.0
            price *= 1.0 + direction * self.spike_magnitude
        return round(price, 2)

    def next_volume(self, volume: int) -> int:
        if self._rng.random() < self.volume_spike_probability:
            return max(1, int(volume * self.volume_spike_multiplier))
        return volume

    def burst_ticker(self) -> str | None:
        if self.burst_trades > 0 and self._rng.random() < self.burst_probability:
            tickers = list(self._anchor)
            return tickers[int(self._rng.integers(0, len(tickers)))]
        return None


@dataclass
class StockDataGenerator:
    """주식 데이터 생성기 - 설정 기반 초기화"""

    tickers: list[str] = field(default_factory=list)
    trade_types: list[str] = field(default_factory=list)
    market_code: str = ""
    currency_code: str = ""
    rng: np.random.Generator = field(default_factory=np.random.default_rng)
    market_model: MarketModel | None = None

    def __post_init__(self):
        """설정 파일에서 기본값들을 로드"""
        if not self.tickers:
            # 모든 섹터의 ticker들을 합쳐서 사용
            all_tickers = []
            ticker_sections = [
                "big_tech",
                "finance",
                "consumer",
                "healthcare",
                "energy",
                "retail",
                "industrial",
                "fintech",
                "media",
            ]

            for section in ticker_sections:
                section_tickers = get_config("stock_generator", "tickers", section)
                if section_tickers:
                    all_tickers.extend(section_tickers)

            self.tickers = all_tickers

        if not self.trade_types:
            self.trade_types = get_config("stock_generator", "market", "trade_types")

        if not self.market_code:
            self.market_code = get_config("stock_generator", "market", "market_code")

        if not self.currency_code:
            self.currency_code = get_config(
                "stock_generator", "market", "currency_code"
            )

        if self.market_model is None:
            self.market_model = MarketModel(
                self.tickers,
                self.rng,
                get_config("stock_generator", "data_ranges", "price_min"),
                get_config("stock_generator", "data_ranges", "price_max"),
                _price_model_settings(),
            )

    def _build_trades(
        self, time_offsets: np.ndarray, base_timestamp: float
    ) -> list[TradeData]:
        """연속 모드 체결 생성 공통부: ticker·거래유형·가격·거래량을 채운다.

        가격·거래량은 `MarketModel` 이 ticker 별 상태를 이어 가며 만든다.
        """
        assert self.market_model is not None
        size = len(time_offsets)
        volume_min = get_config("stock_generator", "data_ranges", "volume_min")
        volume_max = get_config("stock_generator", "data_ranges", "volume_max")

        volumes = self.rng.integers(volume_min, volume_max + 1, size=size)
        ticker_indices = self.rng.integers(0, len(self.tickers), size=size)
        trade_type_indices = self.rng.integers(0, len(self.trade_types), size=size)
        tickers = [self.tickers[index] for index in ticker_indices]

        # 일정 확률로 한 ticker 에 체결을 몰아 TRADE_BURST 규칙을 검증할 수 있게 한다.
        burst_ticker = self.market_model.burst_ticker()
        if burst_ticker is not None:
            extra = self.market_model.burst_trades
            tickers.extend([burst_ticker] * extra)
            volumes = np.concatenate(
                [volumes, self.rng.integers(volume_min, volume_max + 1, size=extra)]
            )
            trade_type_indices = np.concatenate(
                [
                    trade_type_indices,
                    self.rng.integers(0, len(self.trade_types), size=extra),
                ]
            )
            time_offsets = np.concatenate(
                [time_offsets, self.rng.uniform(0, 1, size=extra)]
            )
            logger.info(f"burst injected: {burst_ticker} +{extra} trades")

        trades: list[TradeData] = []
        for i, ticker in enumerate(tickers):
            trades.append(
                TradeData(
                    event_time=datetime.fromtimestamp(
                        base_timestamp + float(time_offsets[i]), tz=UTC
                    ),
                    event_id=uuid7(),
                    ticker=ticker,
                    price=self.market_model.next_price(ticker),
                    volume=self.market_model.next_volume(int(volumes[i])),
                    trade_type=self.trade_types[trade_type_indices[i]],
                    trade_id=uuid4(),
                    market_code=self.market_code,
                    currency_code=self.currency_code,
                )
            )
        return trades

    def generate_trade_batch(
        self, trade_transaction_per_second: int
    ) -> list[TradeData]:
        """트레이드 데이터 배치 생성 (현재시간 +1초부터 +10초까지)"""
        logger.info(
            f"트레이드 데이터 배치 생성 중... (배치 크기: {trade_transaction_per_second}건)"
        )
        base_timestamp = datetime.now(tz=UTC).timestamp()
        time_min = get_config("stock_generator", "data_ranges", "time_offset_min")
        time_max = get_config("stock_generator", "data_ranges", "time_offset_max")
        time_offsets = self.rng.uniform(
            time_min, time_max, size=trade_transaction_per_second
        )
        trades = self._build_trades(time_offsets, base_timestamp)
        logger.info(f"트레이드 데이터 배치 생성 완료 ({len(trades)}건)")
        return trades

    def generate_distributed_trades(
        self, trade_transaction_per_second: int
    ) -> list[TradeData]:
        """향후 10초간 각 1초마다 다른 랜덤 크기로 분산 생성"""
        base_timestamp = datetime.now(tz=UTC).timestamp()

        # 총 batch_size 를 10초에 걸쳐 랜덤하게 분배
        remaining_size = trade_transaction_per_second
        second_sizes: list[int] = []
        for _ in range(9):
            if remaining_size <= 1:
                second_sizes.append(0)
            else:
                # 남은 크기의 0~33% 를 랜덤하게 할당
                max_for_this_second = max(1, remaining_size // 3)
                size_for_this_second = int(
                    self.rng.integers(0, max_for_this_second + 1)
                )
                second_sizes.append(size_for_this_second)
                remaining_size -= size_for_this_second
        # 마지막 10초째에는 남은 모든 크기 할당
        second_sizes.append(remaining_size)

        offsets = [
            second + 1 + self.rng.uniform(0, 0.999, size=size)
            for second, size in enumerate(second_sizes)
            if size > 0
        ]
        time_offsets = np.concatenate(offsets) if offsets else np.empty(0)
        trades = self._build_trades(time_offsets, base_timestamp)
        logger.info(
            f"분산 트레이드 데이터 생성 완료 ({len(trades)}건, 초별 {second_sizes})"
        )
        return trades

    def generate_historical_batch(
        self,
        batch_size: int,
        range_start: datetime,
        range_end: datetime,
        seed: int,
    ) -> list[TradeData]:
        """Generate a deterministic, time-ordered batch within a past range."""
        duration_seconds = (range_end - range_start).total_seconds()
        if duration_seconds <= 0:
            raise ValueError("range_start must be earlier than range_end")

        rng = np.random.default_rng(seed)
        time_offsets = np.sort(rng.uniform(0, duration_seconds, size=batch_size))
        price_min = get_config("stock_generator", "data_ranges", "price_min")
        price_max = get_config("stock_generator", "data_ranges", "price_max")
        volume_min = get_config("stock_generator", "data_ranges", "volume_min")
        volume_max = get_config("stock_generator", "data_ranges", "volume_max")

        prices = np.round(rng.uniform(price_min, price_max, size=batch_size), 2)
        volumes = rng.integers(volume_min, volume_max + 1, size=batch_size)
        ticker_indices = rng.integers(0, len(self.tickers), size=batch_size)
        trade_type_indices = rng.integers(0, len(self.trade_types), size=batch_size)

        return [
            TradeData(
                event_time=range_start + timedelta(seconds=float(time_offsets[index])),
                event_id=uuid7(),
                ticker=self.tickers[ticker_indices[index]],
                price=float(prices[index]),
                volume=int(volumes[index]),
                trade_type=self.trade_types[trade_type_indices[index]],
                trade_id=uuid4(),
                market_code=self.market_code,
                currency_code=self.currency_code,
            )
            for index in range(batch_size)
        ]


# 분산 삽입의 최소/최대 대기(초). 최소값이 COPY 호출 빈도의 상한(≈ 초당 20회)이다.
_PACING_MIN_SLEEP = 0.05
_PACING_MAX_SLEEP = 0.2


@dataclass
class StockDataInserter:
    """주식 데이터를 데이터베이스에 삽입하는 클래스"""

    async def insert_trades_batch(self, trades: list[TradeData]) -> int:
        """트레이드 데이터 배치를 데이터베이스에 고성능 삽입 (COPY 명령 활용)"""
        if not trades:
            logger.warning("🔴 삽입할 트레이드 데이터가 없습니다")
            return 0

        logger.debug(
            f"💾 데이터베이스에 {len(trades)}건의 트레이드 데이터 고성능 삽입 시작"
        )

        try:
            async with get_connection() as conn:
                # COPY를 위한 데이터 준비 - 튜플 리스트로 변환
                trade_tuples = [trade.to_tuple() for trade in trades]

                # copy_records_to_table을 사용하여 고성능 배치 삽입
                # PostgreSQL의 COPY 명령을 사용하므로 executemany보다 10-100배 빠름
                await conn.copy_records_to_table(
                    "stock_trades",
                    records=trade_tuples,
                    columns=[
                        "event_time",
                        "event_id",
                        "ticker",
                        "price",
                        "volume",
                        "trade_type",
                        "trade_id",
                        "market_code",
                        "currency_code",
                    ],
                )

                logger.debug(
                    f"✅ {len(trades)}건의 트레이드 데이터 고성능 삽입 완료 (COPY 명령 사용)"
                )
                return len(trades)

        except Exception as e:
            logger.error(f"❌ 데이터베이스 고성능 삽입 중 오류 발생: {e}")
            # COPY 실패시 fallback으로 기존 방식 사용
            logger.info("🔄 COPY 실패, executemany 방식으로 재시도...")
            return await self._insert_trades_fallback(trades)

    async def _insert_trades_fallback(self, trades: list[TradeData]) -> int:
        """COPY 실패시 사용할 fallback 삽입 방식"""
        insert_query = """
            INSERT INTO stock_trades (
                event_time, event_id, ticker, price, volume, 
                trade_type, trade_id, market_code, currency_code
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        """

        try:
            async with get_connection() as conn:
                trade_tuples = [trade.to_tuple() for trade in trades]
                await conn.executemany(insert_query, trade_tuples)
                logger.info(f"✅ {len(trades)}건의 트레이드 데이터 fallback 삽입 완료")
                return len(trades)
        except Exception as e:
            logger.error(f"❌ fallback 삽입 중 오류 발생: {e}")
            raise

    async def generate_and_insert(
        self, generator: StockDataGenerator, trade_transaction_per_second: int
    ) -> int:
        """데이터 생성과 동시에 데이터베이스에 삽입"""
        logger.info(
            f"🔄 {trade_transaction_per_second}건 데이터 생성 및 삽입 프로세스 시작"
        )

        # 데이터 생성
        trades = generator.generate_trade_batch(trade_transaction_per_second)

        # 데이터베이스에 삽입
        inserted_count = await self.insert_trades_batch(trades)

        logger.info(f"🎯 프로세스 완료: {inserted_count}건 데이터 생성 및 삽입")
        return inserted_count

    async def generate_distributed_and_insert(
        self,
        generator: StockDataGenerator,
        trade_transaction_per_second: int,
        stop: asyncio.Event | None = None,
    ) -> int:
        """향후 약 10초에 흩뿌린 체결을 **그 시각에 맞춰** 나눠 삽입한다.

        예전에는 10초 분량을 한 번의 COPY 로 넣고 10초 쉬었다. 그러면 CDC 로는
        10초마다 한 덩어리가 도착해 실시간 시세(1초 tick)가 대부분 비어 보이고,
        체결 시각(event_time)도 실제 커밋 시각보다 최대 10초 앞선다. 이제는 체결
        시각이 된 것만 약 100ms 단위로 모아 넣어 초당 유입률이 실제에 가깝고,
        event_time ≈ 커밋 시각이 된다(성능 요구사항 #1 점검 전제).
        """
        trades = sorted(
            generator.generate_distributed_trades(trade_transaction_per_second),
            key=lambda trade: trade.event_time,
        )
        inserted_count = 0
        index = 0
        while index < len(trades):
            if stop is not None and stop.is_set():
                break
            now = datetime.now(tz=UTC)
            due = index
            while due < len(trades) and trades[due].event_time <= now:
                due += 1
            if due > index:
                inserted_count += await self.insert_trades_batch(trades[index:due])
                index = due
                continue
            wait = (trades[index].event_time - now).total_seconds()
            await asyncio.sleep(min(max(wait, _PACING_MIN_SLEEP), _PACING_MAX_SLEEP))

        logger.info(
            f"분산 삽입 완료: {inserted_count}건",
            extra={"event": "generator.batch_inserted", "rows": inserted_count},
        )
        return inserted_count


class StockDataGeneratorService:
    """애플리케이션 lifespan이 소유하는 주식 데이터 생성 태스크."""

    def __init__(self) -> None:
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()
        self._mode: GenerationMode | None = None
        self._state: GenerationState = "idle"
        self._requested_records: int | None = None
        self._inserted_records = 0
        self._batch_size: int | None = None
        self._range_start: datetime | None = None
        self._range_end: datetime | None = None
        self._started_at: datetime | None = None
        self._finished_at: datetime | None = None
        self._error: str | None = None

    def start(self) -> bool:
        """생성 태스크를 한 번만 시작한다."""
        if self._task is not None and not self._task.done():
            return False

        self._stop.clear()
        self._mode = "continuous"
        self._state = "running"
        self._requested_records = None
        self._inserted_records = 0
        self._batch_size = None
        self._range_start = None
        self._range_end = None
        self._started_at = datetime.now(tz=UTC)
        self._finished_at = None
        self._error = None
        self._task = asyncio.create_task(self._run(), name="stock-data-generator")
        return True

    def start_historical(self, request: StockGenerationRequest) -> bool:
        """Start one finite historical seed without overlapping another task."""
        if self._task is not None and not self._task.done():
            return False

        range_end = datetime.now(tz=UTC)
        range_start = range_end - timedelta(days=request.days)
        self._stop.clear()
        self._mode = "historical"
        self._state = "running"
        self._requested_records = request.total_records
        self._inserted_records = 0
        self._batch_size = request.batch_size
        self._range_start = range_start
        self._range_end = range_end
        self._started_at = datetime.now(tz=UTC)
        self._finished_at = None
        self._error = None
        self._task = asyncio.create_task(
            self._run_historical(request, range_start, range_end),
            name="historical-stock-data-seed",
        )
        return True

    def status(self) -> StockGenerationStatus:
        """Return a serializable snapshot of the current generation task."""
        return StockGenerationStatus(
            mode=self._mode,
            state=self._state,
            requested_records=self._requested_records,
            inserted_records=self._inserted_records,
            batch_size=self._batch_size,
            range_start=self._range_start,
            range_end=self._range_end,
            started_at=self._started_at,
            finished_at=self._finished_at,
            error=self._error,
        )

    async def stop(self) -> None:
        """실행 중인 생성 태스크를 취소하고 종료될 때까지 기다린다."""
        self._stop.set()
        if self._task is None:
            return

        if not self._task.done():
            self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)
        self._task = None
        if self._state == "running":
            self._state = "stopped"
            self._finished_at = datetime.now(tz=UTC)

    async def _run_historical(
        self,
        request: StockGenerationRequest,
        range_start: datetime,
        range_end: datetime,
    ) -> None:
        """Generate and insert a finite dataset spread uniformly over the range."""
        generator = StockDataGenerator()
        inserter = StockDataInserter()
        range_duration = range_end - range_start
        generated_records = 0
        batch_number = 0

        try:
            while generated_records < request.total_records:
                if self._stop.is_set():
                    self._state = "stopped"
                    return

                current_batch_size = min(
                    request.batch_size,
                    request.total_records - generated_records,
                )
                batch_start = range_start + range_duration * (
                    generated_records / request.total_records
                )
                batch_end = range_start + range_duration * (
                    (generated_records + current_batch_size) / request.total_records
                )
                trades = generator.generate_historical_batch(
                    current_batch_size,
                    batch_start,
                    batch_end,
                    seed=42 + batch_number,
                )
                inserted_count = await inserter.insert_trades_batch(trades)
                if inserted_count != current_batch_size:
                    raise RuntimeError(
                        "Historical seed batch inserted an unexpected row count"
                    )
                generated_records += inserted_count
                self._inserted_records = generated_records
                batch_number += 1

            await self._refresh_continuous_aggregate(range_start, range_end)
            self._state = "completed"
        except asyncio.CancelledError:
            self._state = "stopped"
            logger.info("Historical stock data seed cancelled")
            raise
        except Exception as exc:
            self._state = "failed"
            self._error = type(exc).__name__
            logger.exception("Historical stock data seed failed", exc_info=exc)
        finally:
            self._finished_at = datetime.now(tz=UTC)

    async def _refresh_continuous_aggregate(
        self, range_start: datetime, range_end: datetime
    ) -> None:
        """과거 구간에 넣은 시드를 1분 continuous aggregate 에 반영한다.

        자동 정책은 최근 1시간만 다시 계산하므로, 과거로 흩뿌린 시드는 직접
        refresh 해야 집계 조회(continuous aggregate 경로)에 보인다. 실패해도
        시드 자체는 성공이다 — 집계 조회는 뷰가 없으면 원본 경로로 동작한다.
        """
        # 끝난 분까지만 materialize 한다. 아직 열린 분을 포함하면 watermark 가
        # 앞당겨져 그 분에 들어올 실시간 체결이 real-time aggregation 에서 빠진다.
        start = range_start.replace(second=0, microsecond=0)
        end = range_end.replace(second=0, microsecond=0)
        try:
            async with get_connection() as conn:
                # CALL 은 트랜잭션 블록 밖에서 실행해야 한다(asyncpg 기본 autocommit).
                await conn.execute(
                    "CALL refresh_continuous_aggregate('stock_trades_1min', $1::timestamptz, $2::timestamptz)",
                    start,
                    end,
                )
            logger.info(
                "Continuous aggregate refreshed for historical seed",
                extra={"event": "generator.cagg_refreshed"},
            )
        except Exception as exc:
            logger.warning(
                f"Continuous aggregate refresh skipped: {exc}",
                extra={"event": "generator.cagg_refresh_failed"},
            )

    async def _run(self) -> None:
        """설정에 따라 주식 데이터를 생성하고 삽입한다."""
        trade_transaction_per_second = get_config(
            "stock_generator", "generation", "default_batch_size"
        )
        min_batch_size = get_config("stock_generator", "generation", "min_batch_size")
        max_batch_multiplier = get_config(
            "stock_generator", "generation", "max_batch_multiplier"
        )
        distribution_seconds = get_config(
            "stock_generator", "generation", "distribution_seconds"
        )

        generator = StockDataGenerator()
        inserter = StockDataInserter()

        logger.info(
            f"📈 주식 데이터 생성기 시작 - 기본 배치 크기: "
            f"{trade_transaction_per_second}, 최소: {min_batch_size}, "
            f"최대 배수: {max_batch_multiplier}x, "
            f"분산 시간: {distribution_seconds}초"
        )

        try:
            while not self._stop.is_set():
                batch_started = asyncio.get_running_loop().time()
                try:
                    min_size = min_batch_size
                    max_size = trade_transaction_per_second * max_batch_multiplier
                    random_batch_size = random.randint(min_size, max_size)

                    logger.info(
                        f"🎲 랜덤 배치 크기 결정: {random_batch_size}개 "
                        f"(범위: {min_size}~{max_size})"
                    )

                    inserted_count = await inserter.generate_distributed_and_insert(
                        generator,
                        trade_transaction_per_second=random_batch_size,
                        stop=self._stop,
                    )
                    self._inserted_records += inserted_count
                    logger.info(
                        f"📊 총 {inserted_count}건의 트레이드 데이터가 "
                        "데이터베이스에 삽입되었습니다"
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.error(f"❌ 데이터 삽입 중 오류 발생: {e}")

                # 분산 삽입이 이미 약 10초를 썼으므로 남은 시간만 쉰다.
                elapsed = asyncio.get_running_loop().time() - batch_started
                try:
                    await asyncio.wait_for(
                        self._stop.wait(),
                        timeout=max(0.0, distribution_seconds - elapsed),
                    )
                except TimeoutError:
                    pass
        except asyncio.CancelledError:
            logger.info("Stock data generator cancelled")
            raise


stock_data_generator = StockDataGeneratorService()

"""이상 거래 결과 스트림 스키마와 파싱 (개발 항목 #12·#15).

Flink job(`anomaly.flink_job`)이 `stock.anomalies` 토픽에 JSON 한 건씩 쓰고,
애플리케이션은 이를 `AnomalyEvent` 로 검증해 SSE 구독자에게 보낸다.

토픽 메시지 계약 (schema_version = 1, key = ticker 문자열, value = JSON):

| 필드             | 타입            | 설명                                                    |
| ---------------- | --------------- | ------------------------------------------------------- |
| schema_version   | int (=1)        | 스키마 버전. 호환되지 않는 변경 시 올린다               |
| anomaly_id       | string          | 이벤트 고유 id(Flink `UUID()`) — SSE `id` 로 쓰인다     |
| anomaly_type     | string          | PRICE_SPIKE / VOLUME_SPIKE / TRADE_BURST                |
| severity         | string          | LOW / MEDIUM / HIGH (deviation ÷ threshold 가 1·2·3배↑) |
| ticker           | string          | 종목                                                    |
| market_code      | string \\| null  | 시장 코드                                               |
| trade_id         | string \\| null  | 원인 체결 id (윈도우 집계 규칙이면 null)                |
| event_time       | ISO-8601 (UTC)  | 원인 체결 시각 또는 윈도우 종료 시각                    |
| detected_at      | ISO-8601 (UTC)  | Flink 가 탐지한 시각                                    |
| observed_value   | number          | 관측값(가격·거래량·체결 수)                             |
| baseline_value   | number \\| null  | 비교 기준(윈도우 평균). TRADE_BURST 는 null             |
| threshold        | number          | 규칙 임계값(비율 또는 배수 또는 건수)                   |
| deviation        | number          | 규칙별 편차(가격 변동률·거래량 배수·체결 수)            |
| window_seconds   | int             | 규칙이 본 윈도우 길이(초)                               |
| sample_count     | int \\| null     | 기준을 계산한 표본 수                                   |
"""

from datetime import datetime
from typing import Annotated, Any, Literal

import orjson
from pydantic import (
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    ValidationError,
)

type AnomalyType = Literal["PRICE_SPIKE", "VOLUME_SPIKE", "TRADE_BURST"]
type Severity = Literal["LOW", "MEDIUM", "HIGH"]

ANOMALY_TYPES: tuple[AnomalyType, ...] = ("PRICE_SPIKE", "VOLUME_SPIKE", "TRADE_BURST")
SEVERITY_RANK: dict[Severity, int] = {"LOW": 1, "MEDIUM": 2, "HIGH": 3}
ANOMALY_SCHEMA_VERSION = 1


def _strip(value: object) -> object:
    # Flink CHAR 값이 공백으로 채워져 와도 계약 값과 비교되게 한다(방어적 처리).
    return value.strip() if isinstance(value, str) else value


class AnomalyParseError(ValueError):
    """이상 거래 메시지를 `AnomalyEvent` 로 변환하지 못했을 때의 단일 예외."""


class AnomalyEvent(BaseModel):
    """Flink 가 탐지한 이상 거래 1건(도메인 객체, 불변)."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    schema_version: Literal[1]
    # SSE `id:` 줄에 그대로 들어가므로 개행·공백이 없는 안전한 문자만 허용한다.
    anomaly_id: Annotated[
        str, Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._:-]+$")
    ]
    anomaly_type: Annotated[AnomalyType, BeforeValidator(_strip)]
    severity: Annotated[Severity, BeforeValidator(_strip)]
    ticker: Annotated[str, Field(min_length=1, max_length=10)]
    market_code: Annotated[str | None, Field(max_length=10)] = None
    trade_id: Annotated[str | None, Field(max_length=64)] = None
    event_time: AwareDatetime
    detected_at: AwareDatetime
    observed_value: float
    baseline_value: float | None = None
    threshold: float
    deviation: float
    window_seconds: Annotated[int, Field(gt=0)]
    sample_count: Annotated[int | None, Field(ge=0)] = None

    @property
    def description(self) -> str:
        """사람이 읽는 탐지 근거 한 줄."""
        match self.anomaly_type:
            case "PRICE_SPIKE":
                return (
                    f"price {self.observed_value:.2f} deviates "
                    f"{self.deviation * 100:.1f}% from {self.window_seconds}s average "
                    f"{(self.baseline_value or 0):.2f} "
                    f"(threshold {self.threshold * 100:.1f}%)"
                )
            case "VOLUME_SPIKE":
                return (
                    f"volume {self.observed_value:.0f} is {self.deviation:.1f}x the "
                    f"{self.window_seconds}s average {(self.baseline_value or 0):.1f} "
                    f"(threshold {self.threshold:.1f}x)"
                )
            case "TRADE_BURST":
                return (
                    f"{self.observed_value:.0f} trades in {self.window_seconds}s "
                    f"(threshold {self.threshold:.0f})"
                )

    def to_sse_payload(self) -> dict[str, Any]:
        """SSE `data:` 로 보낼 JSON 구조(#14). 탐지 근거는 `evidence` 로 묶는다."""
        return {
            "anomaly_id": self.anomaly_id,
            "anomaly_type": self.anomaly_type,
            "severity": self.severity,
            "ticker": self.ticker,
            "market_code": self.market_code,
            "trade_id": self.trade_id,
            "event_time": _iso(self.event_time),
            "detected_at": _iso(self.detected_at),
            "evidence": {
                "observed_value": self.observed_value,
                "baseline_value": self.baseline_value,
                "threshold": self.threshold,
                "deviation": self.deviation,
                "window_seconds": self.window_seconds,
                "sample_count": self.sample_count,
                "description": self.description,
            },
        }


def _iso(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def parse_anomaly_message(raw: bytes | str | None) -> AnomalyEvent | None:
    """raw Kafka value 를 검증된 `AnomalyEvent` 로 변환한다.

    Returns:
        AnomalyEvent, 또는 tombstone(value 없음)이면 None.

    Raises:
        AnomalyParseError: JSON 이 아니거나 스키마 계약을 어긴 경우.
    """
    if raw is None:
        return None
    try:
        decoded = orjson.loads(raw)
    except orjson.JSONDecodeError as e:
        raise AnomalyParseError(f"Anomaly message is not valid JSON: {e}") from e
    try:
        return AnomalyEvent.model_validate(decoded)
    except ValidationError as e:
        raise AnomalyParseError(f"Invalid anomaly event: {e}") from e


class AnomalyFilter(BaseModel):
    """SSE 구독자별 필터(#15). 비어 있는 조건은 '모두 허용'이다."""

    model_config = ConfigDict(frozen=True)

    tickers: frozenset[str] | None = None
    anomaly_types: frozenset[AnomalyType] | None = None
    min_severity: Severity = "LOW"

    def matches(self, event: AnomalyEvent) -> bool:
        if self.tickers is not None and event.ticker not in self.tickers:
            return False
        if self.anomaly_types is not None and event.anomaly_type not in self.anomaly_types:
            return False
        return SEVERITY_RANK[event.severity] >= SEVERITY_RANK[self.min_severity]

    def describe(self) -> dict[str, Any]:
        return {
            "tickers": sorted(self.tickers) if self.tickers is not None else None,
            "anomaly_types": (
                sorted(self.anomaly_types) if self.anomaly_types is not None else None
            ),
            "min_severity": self.min_severity,
        }

"""이상 거래 테스트 공통 fixture 데이터."""

from typing import Any

import orjson

from anomaly.model import AnomalyEvent


def anomaly_payload(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "schema_version": 1,
        "anomaly_id": "7d1e5d1c-0a4f-4b7e-9f41-3c2d1e0f9a88",
        "anomaly_type": "PRICE_SPIKE",
        "severity": "MEDIUM",
        "ticker": "AAPL",
        "market_code": "NASDAQ",
        "trade_id": "9b2e6a1c-1111-4222-8333-444455556666",
        "event_time": "2026-07-07T04:05:06.123456Z",
        "detected_at": "2026-07-07T04:05:06.500Z",
        "observed_value": 162.0,
        "baseline_value": 150.0,
        "threshold": 0.05,
        "deviation": 0.08,
        "window_seconds": 60,
        "sample_count": 120,
    }
    payload.update(overrides)
    return payload


def anomaly_event(**overrides: Any) -> AnomalyEvent:
    return AnomalyEvent.model_validate(anomaly_payload(**overrides))


def anomaly_message(**overrides: Any) -> bytes:
    return orjson.dumps(anomaly_payload(**overrides))

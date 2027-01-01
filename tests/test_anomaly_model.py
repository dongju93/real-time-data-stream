"""#12·#15: 이상 거래 결과 스키마 파싱·직렬화·필터."""

from datetime import UTC, datetime

import orjson
import pytest

from anomaly.model import AnomalyFilter, AnomalyParseError, parse_anomaly_message
from tests.anomaly_helpers import anomaly_event, anomaly_message, anomaly_payload


def test_valid_message_is_parsed() -> None:
    event = parse_anomaly_message(anomaly_message())

    assert event is not None
    assert event.anomaly_type == "PRICE_SPIKE"
    assert event.event_time == datetime(2026, 7, 7, 4, 5, 6, 123456, tzinfo=UTC)
    assert event.detected_at.tzinfo is not None


def test_unknown_fields_are_ignored_for_forward_compatibility() -> None:
    event = parse_anomaly_message(orjson.dumps(anomaly_payload(extra_field="x")))
    assert event is not None


def test_burst_without_trade_and_baseline() -> None:
    event = parse_anomaly_message(
        anomaly_message(
            anomaly_type="TRADE_BURST",
            trade_id=None,
            baseline_value=None,
            observed_value=812.0,
            threshold=500.0,
            deviation=812.0,
            window_seconds=10,
        )
    )
    assert event is not None
    assert "812 trades in 10s" in event.description


def test_char_padded_enums_are_trimmed() -> None:
    event = parse_anomaly_message(anomaly_message(severity="LOW   ", anomaly_type="PRICE_SPIKE "))
    assert event is not None
    assert event.severity == "LOW"
    assert event.anomaly_type == "PRICE_SPIKE"


def test_tombstone_is_ignored() -> None:
    assert parse_anomaly_message(None) is None


@pytest.mark.parametrize(
    "raw",
    [
        b"not json",
        orjson.dumps([1, 2]),
        anomaly_message(schema_version=2),
        anomaly_message(anomaly_type="UNKNOWN"),
        anomaly_message(severity="CRITICAL"),
        anomaly_message(event_time="2026-07-07T04:05:06"),  # naive
        anomaly_message(anomaly_id="has space"),
        anomaly_message(anomaly_id="line\nbreak"),
        anomaly_message(window_seconds=0),
    ],
)
def test_contract_violations_raise(raw: bytes) -> None:
    with pytest.raises(AnomalyParseError):
        parse_anomaly_message(raw)


def test_sse_payload_groups_evidence() -> None:
    payload = anomaly_event().to_sse_payload()

    assert payload["event_time"] == "2026-07-07T04:05:06.123456Z"
    assert payload["evidence"]["baseline_value"] == 150.0
    assert "8.0%" in payload["evidence"]["description"]
    assert set(payload) == {
        "anomaly_id",
        "anomaly_type",
        "severity",
        "ticker",
        "market_code",
        "trade_id",
        "event_time",
        "detected_at",
        "evidence",
    }


def test_volume_description() -> None:
    event = anomaly_event(
        anomaly_type="VOLUME_SPIKE",
        observed_value=12000,
        baseline_value=500,
        threshold=5,
        deviation=24,
    )
    assert "24.0x" in event.description


@pytest.mark.parametrize(
    ("event_filter", "expected"),
    [
        (AnomalyFilter(), True),
        (AnomalyFilter(tickers=frozenset({"AAPL"})), True),
        (AnomalyFilter(tickers=frozenset({"MSFT"})), False),
        (AnomalyFilter(anomaly_types=frozenset({"PRICE_SPIKE"})), True),
        (AnomalyFilter(anomaly_types=frozenset({"TRADE_BURST"})), False),
        (AnomalyFilter(min_severity="MEDIUM"), True),
        (AnomalyFilter(min_severity="HIGH"), False),
    ],
)
def test_filter(event_filter: AnomalyFilter, expected: bool) -> None:
    assert event_filter.matches(anomaly_event(severity="MEDIUM")) is expected

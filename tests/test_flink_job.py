"""#12·#17: Flink SQL job 이 env.toml 설정대로 렌더링되는지."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from anomaly import flink_job
from anomaly.settings import (
    AnomalyDetectionSettings,
    FlinkJobSettings,
    load_detection_settings,
    load_flink_job_settings,
    load_stream_settings,
)


def _flink(**overrides: object) -> FlinkJobSettings:
    values: dict[str, object] = {
        "source_topic": "stock.public.stock_trades",
        "sink_topic": "stock.anomalies",
    }
    values.update(overrides)
    return FlinkJobSettings.model_validate(values)


def test_env_toml_sections_load() -> None:
    flink = load_flink_job_settings()
    assert flink.source_topic == "stock.public.stock_trades"
    assert flink.sink_topic == "stock.anomalies"
    assert load_detection_settings().window_seconds > 0
    assert load_stream_settings().heartbeat_seconds > 0


def test_rendered_sql_uses_settings() -> None:
    detection = AnomalyDetectionSettings(
        window_seconds=30,
        min_samples=7,
        price_deviation_threshold=0.03,
        volume_multiplier_threshold=4.0,
        burst_window_seconds=5,
        burst_trade_count_threshold=123,
    )
    sql = flink_job.render_anomaly_job_sql(
        _flink(kafka_bootstrap_servers="kafka-1:9092", parallelism=3), detection
    )

    assert "SET 'pipeline.name' = 'stock-anomaly-detection';" in sql
    assert "SET 'parallelism.default' = '3';" in sql
    assert "'topic' = 'stock.public.stock_trades'" in sql
    assert "'topic' = 'stock.anomalies'" in sql
    assert sql.count("'properties.bootstrap.servers' = 'kafka-1:9092'") == 2
    assert "INTERVAL '30' SECOND PRECEDING" in sql
    assert "INTERVAL '5' SECOND)" in sql
    assert "sample_count >= 7" in sql
    assert ">= 0.03\n" in sql
    assert ">= 4.0\n" in sql
    assert "HAVING COUNT(*) >= 123;" in sql
    # 세 규칙을 sink 하나로 묶는다(Kafka sink 가 여럿이면 transactionalIdPrefix 충돌)
    assert sql.count("INSERT INTO stock_anomalies") == 1
    assert sql.count("UNION ALL") == 2
    assert "CREATE TEMPORARY VIEW" not in sql
    # 문자열 상수는 STRING 으로 고정해 CHAR 공백 채움을 막는다
    assert "CAST('LOW' AS STRING)" in sql
    assert "CAST('TRADE_BURST' AS STRING)" in sql


def test_sink_columns_match_schema_contract() -> None:
    sql = flink_job.render_anomaly_job_sql(_flink(), AnomalyDetectionSettings())
    sink = sql[sql.index("CREATE TABLE stock_anomalies") :]
    sink = sink[: sink.index(") WITH")]
    for column in (
        "schema_version",
        "anomaly_id",
        "anomaly_type",
        "severity",
        "ticker",
        "market_code",
        "trade_id",
        "event_time",
        "detected_at",
        "observed_value",
        "baseline_value",
        "threshold",
        "deviation",
        "window_seconds",
        "sample_count",
    ):
        assert f"`{column}`" in sink


def test_string_literals_are_escaped() -> None:
    sql = flink_job.render_anomaly_job_sql(
        _flink(kafka_bootstrap_servers="a'b:9092"), AnomalyDetectionSettings()
    )
    assert "'a''b:9092'" in sql


@pytest.mark.parametrize(
    "overrides",
    [
        {"sink_topic": "stock.public.stock_trades"},
        {"job_name": "bad name"},
        {"startup_mode": "timestamp"},
        {"source_topic": "x'; DROP"},
    ],
)
def test_invalid_flink_settings(overrides: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        _flink(**overrides)


def test_cli_writes_file_and_prints_settings(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    target = tmp_path / "job.sql"
    assert flink_job.main(["--output", str(target)]) == 0
    assert "CREATE TABLE stock_trades_cdc" in target.read_text(encoding="utf-8")

    assert flink_job.main(["--print-settings"]) == 0
    name, url = capsys.readouterr().out.split()
    assert name == "stock-anomaly-detection"
    assert url.startswith("http")

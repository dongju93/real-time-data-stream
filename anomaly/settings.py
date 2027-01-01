"""이상 거래 탐지(Flink)·스트림(SSE) 설정 — `env.toml` 의 `[flink.*]`, `[anomaly.*]` (#17)."""

from typing import Annotated, Literal

from pydantic import BaseModel, Field, model_validator

from utils.config_loader import get_config, get_section


class AnomalyDetectionSettings(BaseModel):
    """Flink job 규칙 임계값. 값의 의미는 `anomaly.flink_job` 모듈 설명 참고."""

    window_seconds: Annotated[int, Field(gt=0, le=3600)] = 60
    min_samples: Annotated[int, Field(ge=1)] = 20
    price_deviation_threshold: Annotated[float, Field(gt=0, le=1)] = 0.05
    volume_multiplier_threshold: Annotated[float, Field(gt=1)] = 5.0
    burst_window_seconds: Annotated[int, Field(gt=0, le=3600)] = 10
    burst_trade_count_threshold: Annotated[int, Field(gt=0)] = 500


class FlinkJobSettings(BaseModel):
    """Flink SQL job 제출 설정."""

    rest_url: Annotated[str, Field(min_length=1)] = "http://localhost:8081"
    # Flink TaskManager 컨테이너 안에서 보는 브로커 주소(compose 내부 리스너).
    kafka_bootstrap_servers: Annotated[str, Field(min_length=1)] = "broker:9092"
    job_name: Annotated[str, Field(pattern=r"^[A-Za-z0-9._-]+$")] = (
        "stock-anomaly-detection"
    )
    parallelism: Annotated[int, Field(ge=1)] = 1
    consumer_group_id: Annotated[str, Field(pattern=r"^[A-Za-z0-9._-]+$")] = (
        "flink-stock-anomaly-detector"
    )
    startup_mode: Literal["latest-offset", "earliest-offset", "group-offsets"] = (
        "latest-offset"
    )
    source_topic: Annotated[str, Field(pattern=r"^[A-Za-z0-9._-]+$")]
    sink_topic: Annotated[str, Field(pattern=r"^[A-Za-z0-9._-]+$")]

    @model_validator(mode="after")
    def _distinct_topics(self) -> "FlinkJobSettings":
        if self.source_topic == self.sink_topic:
            raise ValueError("source_topic and sink_topic must differ")
        return self


class AnomalyStreamSettings(BaseModel):
    """SSE 전송 정책(#16)."""

    heartbeat_seconds: Annotated[float, Field(gt=0, le=300)] = 15.0
    retry_milliseconds: Annotated[int, Field(ge=0)] = 3000
    replay_buffer_size: Annotated[int, Field(ge=0)] = 1000
    subscriber_queue_size: Annotated[int, Field(ge=1)] = 256
    # consumer 가 이 시간 동안 메시지를 못 받으면 heartbeat 에 stale 로 알린다.
    stale_after_seconds: Annotated[float, Field(gt=0)] = 120.0


def load_detection_settings() -> AnomalyDetectionSettings:
    return AnomalyDetectionSettings.model_validate(get_section("anomaly", "detection"))


def load_stream_settings() -> AnomalyStreamSettings:
    return AnomalyStreamSettings.model_validate(get_section("anomaly", "stream"))


def load_flink_job_settings() -> FlinkJobSettings:
    values = {
        **get_section("flink", "connection"),
        **get_section("flink", "job"),
        "source_topic": get_config("kafka", "topics", "stock_trades"),
        "sink_topic": get_config("kafka", "topics", "anomalies"),
    }
    return FlinkJobSettings.model_validate(values)

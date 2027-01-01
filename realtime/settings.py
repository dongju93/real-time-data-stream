"""실시간 WebSocket 연결 정책 — `env.toml [realtime.websocket]` (#19)."""

from typing import Annotated

from pydantic import BaseModel, Field

from utils.config_loader import get_section


class RealtimeSettings(BaseModel):
    # 연결 후 첫 구독 메시지({ticker, tick})를 기다리는 시간. 넘기면 1008 로 닫는다.
    subscribe_timeout_seconds: Annotated[float, Field(gt=0)] = 10.0
    # 캔들 1건 전송 상한. 넘기면 느린 클라이언트로 보고 1013 으로 닫는다.
    send_timeout_seconds: Annotated[float, Field(gt=0)] = 5.0
    # 연결(구독)별 체결 버퍼. 가득 차면 오래된 체결부터 버린다(drop-oldest).
    subscriber_queue_size: Annotated[int, Field(ge=1)] = 1000


def load_realtime_settings() -> RealtimeSettings:
    try:
        return RealtimeSettings.model_validate(get_section("realtime", "websocket"))
    except KeyError:
        return RealtimeSettings()

"""구조화 로그 (개발 항목 #18).

- 형식: `env.toml [logging] format` = `json`(기본, 한 줄에 JSON 한 건) 또는 `text`.
- 필드: `ts`(UTC ISO-8601), `level`, `logger`, `message`, `pid`, 요청/연결 문맥
  (`request_id`, `connection_id` 등, `utils.log_context`), 호출부가 `extra=` 로
  넘긴 키(예: `event="kafka.consume_error"`), 예외가 있으면 `exception`.
- `event` 키는 장애 추적 포인트 이름이다. 목록은 docs/operations.md 참고.

로그 I/O 가 이벤트 루프를 막지 않도록 `QueueHandler` → 별도 스레드의
`QueueListener` 가 실제 출력(stdout, 선택적으로 파일)을 맡는다. 예전 구현은
import 시점에 `multiprocessing.Queue` 와 `app.log` 파일 핸들러를 만들었는데,
uvicorn worker 는 프로세스마다 모듈을 새로 import 하므로 프로세스 간 공유 효과가
없었고 cwd 에 파일을 남겼다. 이제 기본은 stdout 이고 파일은 설정할 때만 쓴다.
"""

import atexit
import copy
import logging
import logging.handlers
import queue
import sys
from datetime import UTC, datetime
from typing import Any

import orjson

from .log_context import current_context

ROOT_LOGGER_NAME = "app"

# LogRecord 기본 속성 — 이 외의 속성은 호출부가 extra= 로 넘긴 구조화 필드다.
_RESERVED = frozenset(
    vars(logging.LogRecord("", 0, "", 0, "", None, None)).keys()
    | {"message", "asctime", "taskName"}
)


def _extra_fields(record: logging.LogRecord) -> dict[str, Any]:
    return {
        key: value
        for key, value in record.__dict__.items()
        if key not in _RESERVED and not key.startswith("_")
    }


def _json_default(value: Any) -> Any:
    return str(value)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "pid": record.process,
        }
        payload.update(getattr(record, "_context", None) or {})
        payload.update(_extra_fields(record))
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        elif record.exc_text:
            payload["exception"] = record.exc_text
        return orjson.dumps(
            payload, default=_json_default, option=orjson.OPT_NON_STR_KEYS
        ).decode("utf-8")


class TextFormatter(logging.Formatter):
    def __init__(self) -> None:
        super().__init__(
            fmt="%(asctime)s - %(name)s - %(levelname)s - [PID:%(process)d] - %(message)s"
        )

    def format(self, record: logging.LogRecord) -> str:
        base = super().format(record)
        fields = {**(getattr(record, "_context", None) or {}), **_extra_fields(record)}
        if not fields:
            return base
        rendered = " ".join(f"{key}={value}" for key, value in fields.items())
        return f"{base} | {rendered}"


class _ContextQueueHandler(logging.handlers.QueueHandler):
    """큐에 넣기 전에(=로그를 남긴 태스크 안에서) 문맥을 레코드에 고정한다."""

    _exc_formatter = logging.Formatter()

    def prepare(self, record: logging.LogRecord) -> logging.LogRecord:
        # 기본 prepare 는 메시지에 traceback 을 이어 붙여 버린다. 메시지와 예외를
        # 따로 보존해야 JSON 의 message/exception 필드로 나눌 수 있다.
        record = copy.copy(record)
        record._context = current_context()  # type: ignore[attr-defined]
        record.message = record.getMessage()
        record.msg = record.message
        record.args = None
        if record.exc_info and not record.exc_text:
            record.exc_text = self._exc_formatter.formatException(record.exc_info)
        record.exc_info = None
        return record


class _LoggingRuntime:
    def __init__(self) -> None:
        self.listener: logging.handlers.QueueListener | None = None

    def configure(
        self,
        level: str = "INFO",
        fmt: str = "json",
        log_file: str | None = None,
    ) -> None:
        self.stop()
        formatter: logging.Formatter = (
            TextFormatter() if fmt == "text" else JsonFormatter()
        )
        handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
        if log_file:
            handlers.append(logging.FileHandler(log_file, encoding="utf-8"))
        for handler in handlers:
            handler.setFormatter(formatter)

        log_queue: queue.SimpleQueue[logging.LogRecord] = queue.SimpleQueue()
        root = logging.getLogger(ROOT_LOGGER_NAME)
        root.handlers.clear()
        root.addHandler(_ContextQueueHandler(log_queue))
        root.setLevel(level.upper())
        root.propagate = False

        self.listener = logging.handlers.QueueListener(
            log_queue, *handlers, respect_handler_level=True
        )
        self.listener.start()

    def stop(self) -> None:
        if self.listener is not None:
            self.listener.stop()
            self.listener = None


_runtime = _LoggingRuntime()
_configured = False
atexit.register(_runtime.stop)


def _settings() -> tuple[str, str, str | None]:
    try:
        from .config_loader import get_config_or

        level = str(get_config_or("logging", "output", "level", "INFO"))
        fmt = str(get_config_or("logging", "output", "format", "json"))
        log_file = get_config_or("logging", "output", "file", "") or None
    except FileNotFoundError:
        return "INFO", "json", None
    if fmt not in {"json", "text"}:
        raise ValueError(f"logging.output.format must be json or text, got {fmt!r}")
    return level, fmt, log_file


def configure_logging(
    level: str | None = None, fmt: str | None = None, log_file: str | None = None
) -> None:
    """설정(기본: env.toml)으로 로깅을 (재)구성한다. 테스트에서 직접 호출 가능."""
    global _configured
    cfg_level, cfg_fmt, cfg_file = _settings()
    _runtime.configure(level or cfg_level, fmt or cfg_fmt, log_file or cfg_file)
    _configured = True


def logger_instance(component: str | None = None) -> logging.Logger:
    """`app` 또는 `app.<component>` 로거를 반환한다(처음 호출 시 로깅 구성)."""
    if not _configured:
        configure_logging()
    if component is None:
        return logging.getLogger(ROOT_LOGGER_NAME)
    return logging.getLogger(f"{ROOT_LOGGER_NAME}.{component}")

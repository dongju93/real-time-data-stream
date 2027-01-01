"""요청·연결 단위 로그 문맥 (개발 항목 #18).

`contextvars` 는 asyncio 태스크마다 복사되므로, 미들웨어가 요청/연결 시작 시
값을 넣으면 그 요청을 처리하는 코드(와 거기서 만든 하위 태스크)의 모든 로그에
같은 `request_id`/`connection_id` 가 붙는다. 장애 시 한 연결의 로그만 골라
볼 수 있게 하는 추적 키다.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar, Token
from typing import Any

_log_context: ContextVar[dict[str, Any] | None] = ContextVar("log_context", default=None)


def current_context() -> dict[str, Any]:
    return dict(_log_context.get() or {})


def bind_context(**values: Any) -> Token[dict[str, Any] | None]:
    """현재 문맥에 값을 더한다. 반환된 token 으로 `reset_context` 할 수 있다."""
    merged = {**(_log_context.get() or {}), **values}
    return _log_context.set(merged)


def reset_context(token: Token[dict[str, Any] | None]) -> None:
    _log_context.reset(token)


@contextmanager
def log_context(**values: Any) -> Iterator[None]:
    token = bind_context(**values)
    try:
        yield
    finally:
        reset_context(token)

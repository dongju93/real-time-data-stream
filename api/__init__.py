"""HTTP/WebSocket/SSE 계층. `main.py` 는 `create_app()` 으로 조립만 한다."""

from .app import create_app

__all__ = ["create_app"]

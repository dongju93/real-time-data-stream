"""요청/연결 추적 ASGI 미들웨어 (개발 항목 #18).

- HTTP: `X-Request-ID` 를 받거나 만들어 로그 문맥(`request_id`)과 응답 헤더에
  넣고, 요청이 끝나면 `event=http.request` 한 줄(method, path, status,
  duration_ms)을 남긴다. SSE 처럼 오래 열린 응답은 연결이 끝날 때 기록된다.
- 처리되지 않은 예외: 바깥 `ServerErrorMiddleware` 까지 올라가면 이 미들웨어의
  문맥이 이미 풀려 오류 로그와 500 응답에 `request_id` 가 빠진다. 그래서 응답이
  시작되기 전의 예외는 여기서 잡아 문맥이 살아 있는 채로 `http.unhandled_error`
  를 남기고 표준 오류 envelope(+ `X-Request-ID`)으로 500 을 보낸다.
- WebSocket: 같은 방식으로 `connection_id` 를 문맥에 넣는다. 연결 수명 로그는
  WebSocket 라우트가 남긴다(close code·사유 포함).

순수 ASGI 로 구현해 응답 본문을 버퍼링하지 않는다(BaseHTTPMiddleware 는
스트리밍 응답과 WebSocket 에 맞지 않는다).
"""

import re
import time
import uuid

from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from utils import logger_instance
from utils.log_context import bind_context, reset_context

from .errors import APIErrorResponse

logger = logger_instance("api")

REQUEST_ID_HEADER = "x-request-id"
_SAFE_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
# 헬스 체크는 초 단위로 호출되므로 access log 를 DEBUG 로 낮춘다.
_QUIET_PATHS = ("/api/v1/health/",)


def _incoming_id(scope: Scope) -> str:
    value = Headers(scope=scope).get(REQUEST_ID_HEADER)
    if value and _SAFE_ID.match(value):
        return value
    return uuid.uuid4().hex


class RequestContextMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        scope_type = scope["type"]
        if scope_type not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return

        trace_id = _incoming_id(scope)
        key = "request_id" if scope_type == "http" else "connection_id"
        token = bind_context(**{key: trace_id})

        if scope_type == "websocket":
            try:
                await self.app(scope, receive, send)
            finally:
                reset_context(token)
            return

        started = time.perf_counter()
        status_code = 500
        response_started = False

        async def send_with_id(message: Message) -> None:
            nonlocal status_code, response_started
            if message["type"] == "http.response.start":
                response_started = True
                status_code = message["status"]
                MutableHeaders(scope=message).append("X-Request-ID", trace_id)
            await send(message)

        try:
            await self.app(scope, receive, send_with_id)
        except Exception as exc:
            if response_started:
                # 본문 전송 중(예: 스트리밍) 오류는 응답을 바꿀 수 없으므로 올려 보낸다.
                raise
            logger.error(
                f"Unhandled error while processing {scope.get('method')} "
                f"{scope.get('path')}",
                exc_info=exc,
                extra={"event": "http.unhandled_error"},
            )
            error = APIErrorResponse(
                code="internal_server_error", message="Failed to process request"
            )
            await JSONResponse(status_code=500, content=error.model_dump(mode="json"))(
                scope, receive, send_with_id
            )
        finally:
            path = scope.get("path", "")
            log = logger.debug if path.startswith(_QUIET_PATHS) else logger.info
            log(
                f"{scope.get('method')} {path} {status_code}",
                extra={
                    "event": "http.request",
                    "method": scope.get("method"),
                    "path": path,
                    "status": status_code,
                    "duration_ms": round((time.perf_counter() - started) * 1000, 2),
                },
            )
            reset_context(token)

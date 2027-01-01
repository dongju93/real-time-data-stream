"""표준 오류 응답 envelope 과 전역 예외 처리기."""

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field
from starlette.exceptions import HTTPException as StarletteHTTPException

from utils import logger_instance

logger = logger_instance("api")


class APIErrorDetail(BaseModel):
    """A field-level request validation error."""

    model_config = ConfigDict(extra="forbid")

    field: str
    message: str
    type: str


class APIErrorResponse(BaseModel):
    """Standard HTTP error response."""

    model_config = ConfigDict(extra="forbid")

    code: str
    message: str
    details: list[APIErrorDetail] = Field(default_factory=list)


def validation_error(field: str, message: str, value: object) -> RequestValidationError:
    """라우트 안에서 표준 422 응답을 만들 때 쓰는 헬퍼."""
    return RequestValidationError(
        [{"loc": ("query", field), "msg": message, "type": "value_error", "input": value}]
    )


async def handle_request_validation_error(
    _: Request, exc: RequestValidationError
) -> JSONResponse:
    details = [
        APIErrorDetail(
            field=".".join(str(part) for part in error["loc"]),
            message=error["msg"],
            type=error["type"],
        )
        for error in exc.errors()
    ]
    response = APIErrorResponse(
        code="validation_error",
        message="Request validation failed",
        details=details,
    )
    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        content=response.model_dump(mode="json"),
    )


async def handle_http_exception(_: Request, exc: StarletteHTTPException) -> JSONResponse:
    response = APIErrorResponse(
        code="http_error",
        message=exc.detail if isinstance(exc.detail, str) else "Request failed",
    )
    return JSONResponse(
        status_code=exc.status_code,
        content=response.model_dump(mode="json"),
        headers=exc.headers,
    )


async def handle_unexpected_exception(request: Request, exc: Exception) -> JSONResponse:
    logger.error(
        "Unhandled error while processing %s %s",
        request.method,
        request.url.path,
        exc_info=exc,
        extra={"event": "http.unhandled_error"},
    )
    response = APIErrorResponse(
        code="internal_server_error",
        message="Failed to process request",
    )
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content=response.model_dump(mode="json"),
    )


def register_exception_handlers(app: FastAPI) -> None:
    app.add_exception_handler(RequestValidationError, handle_request_validation_error)
    app.add_exception_handler(StarletteHTTPException, handle_http_exception)
    app.add_exception_handler(Exception, handle_unexpected_exception)

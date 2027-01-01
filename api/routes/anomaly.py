"""이상 거래 SSE (#13~#16)."""

from typing import Annotated

from fastapi import APIRouter, Header, Query, Request, status
from fastapi.responses import StreamingResponse

from anomaly import AnomalyFilter, anomaly_broadcaster, anomaly_event_stream
from anomaly.model import AnomalyType, Severity
from anomaly.settings import AnomalyStreamSettings
from anomaly.sse import ConsumerHealth
from api.errors import APIErrorResponse, validation_error
from messaging import anomaly_consumer
from utils import logger_instance

logger = logger_instance("anomaly")

router = APIRouter()


def consumer_health(stale_after_seconds: float) -> ConsumerHealth:
    if anomaly_consumer.fatal:
        return "failed"
    if not anomaly_consumer.running:
        return "unavailable"
    if anomaly_consumer.is_stale(stale_after_seconds):
        return "stale"
    return "ok"


def _normalize_tickers(tickers: list[str] | None) -> frozenset[str] | None:
    if not tickers:
        return None
    normalized: set[str] = set()
    for ticker in tickers:
        value = ticker.strip().upper()
        if not (1 <= len(value) <= 10 and value.isascii() and value.isalpha()):
            raise validation_error("ticker", "Ticker must be 1-10 English letters", ticker)
        normalized.add(value)
    return frozenset(normalized)


@router.get(
    "/stock/anomaly",
    response_class=StreamingResponse,
    responses={
        status.HTTP_200_OK: {
            "content": {"text/event-stream": {}},
            "description": "SSE stream of status, anomaly, heartbeat, error and "
            "shutdown events",
        },
        status.HTTP_422_UNPROCESSABLE_CONTENT: {
            "model": APIErrorResponse,
            "description": "Invalid filter parameters",
        },
    },
)
async def stream_anomaly_stock_transaction(
    request: Request,
    ticker: Annotated[
        list[str] | None,
        Query(description="Only these tickers (repeatable)", max_length=50),
    ] = None,
    anomaly_type: Annotated[
        list[AnomalyType] | None,
        Query(alias="type", description="Only these anomaly types (repeatable)"),
    ] = None,
    min_severity: Annotated[
        Severity,
        Query(alias="minSeverity", description="Minimum severity to deliver"),
    ] = "LOW",
    last_event_id_query: Annotated[
        str | None,
        Query(
            alias="lastEventId",
            max_length=64,
            description="Resume after this anomaly id (for clients that cannot "
            "set the Last-Event-ID header)",
        ),
    ] = None,
    last_event_id: Annotated[
        str | None, Header(alias="Last-Event-ID", max_length=64)
    ] = None,
) -> StreamingResponse:
    """Flink 이상 거래 결과를 SSE 로 전달한다."""
    settings: AnomalyStreamSettings = request.app.state.anomaly_stream_settings
    event_filter = AnomalyFilter(
        tickers=_normalize_tickers(ticker),
        anomaly_types=frozenset(anomaly_type) if anomaly_type else None,
        min_severity=min_severity,
    )
    logger.info(
        "Anomaly SSE stream opened",
        extra={"event": "sse.opened", "filters": event_filter.describe()},
    )

    return StreamingResponse(
        anomaly_event_stream(
            anomaly_broadcaster,
            event_filter,
            settings,
            lambda: consumer_health(settings.stale_after_seconds),
            last_event_id=last_event_id or last_event_id_query,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )

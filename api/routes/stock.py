"""히스토리 조회·데이터 생성 REST (#7~#11)."""

from typing import Annotated, Any

from fastapi import APIRouter, Depends, status

from api.errors import APIErrorResponse
from database import get_connection
from history import StockTradeQuery, StockTradeRepository, StockTradeResponse
from stock_generator import (
    StockGenerationRequest,
    StockGenerationStartResponse,
    StockGenerationStatus,
    stock_data_generator,
)
from utils import logger_instance, serialize_value

logger = logger_instance("api")

router = APIRouter()


@router.get("/test")
async def fetch_stock_data() -> list[dict[str, Any]]:
    """Fetch the latest 10 raw rows (debug helper)."""
    async with get_connection() as conn:
        result = await conn.fetch("SELECT * FROM stock_trades LIMIT 10")

    return [
        {key: serialize_value(value) for key, value in dict(record).items()}
        for record in result
    ]


@router.post(
    "/stock/generate",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=StockGenerationStartResponse,
)
async def generate_stock_data(
    request: StockGenerationRequest | None = None,
) -> StockGenerationStartResponse:
    """Start continuous generation or a finite historical performance seed."""
    if request is not None and request.mode == "historical":
        started = stock_data_generator.start_historical(request)
    else:
        started = stock_data_generator.start()

    logger.info(
        "Stock data generation requested",
        extra={
            "event": "generator.requested",
            "mode": request.mode if request is not None else "continuous",
            "started": started,
        },
    )
    return StockGenerationStartResponse(
        message="started" if started else "already running",
        generation=stock_data_generator.status(),
    )


@router.get("/stock/generate/status", response_model=StockGenerationStatus)
async def get_stock_generation_status() -> StockGenerationStatus:
    """Return progress for continuous generation or a historical seed."""
    return stock_data_generator.status()


@router.get(
    "/stock",
    responses={
        status.HTTP_422_UNPROCESSABLE_CONTENT: {
            "model": APIErrorResponse,
            "description": "Invalid query parameters",
        },
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "model": APIErrorResponse,
            "description": "Internal server error",
        },
    },
)
async def get_stock_trades(
    query: Annotated[StockTradeQuery, Depends()],
) -> StockTradeResponse:
    """Fetch stock trades from the database with optional filters."""
    return await StockTradeRepository.fetch_trades(query)

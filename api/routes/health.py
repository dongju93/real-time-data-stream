"""헬스 체크 (#18 장애 추적 포인트).

- `GET /api/v1/health/live`: 프로세스가 요청을 처리할 수 있으면 200.
- `GET /api/v1/health/ready`: 의존성 점검. DB 가 응답하지 않거나 체결 consumer 가
  동작하지 않으면 503(트래픽에서 빼야 함). 이상 거래 consumer 문제는 실시간 시세
  핵심 경로와 무관하므로 200 + `degraded` 로만 알린다.
"""

import asyncio
from typing import Any, Literal

from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse

from anomaly import anomaly_broadcaster
from database import get_connection
from messaging import anomaly_consumer, stock_trade_consumer
from realtime import ticker_router
from stock_generator import stock_data_generator

router = APIRouter(prefix="/health")

type CheckStatus = Literal["ok", "degraded", "failed"]
_DB_TIMEOUT_SECONDS = 2.0


async def _check_database() -> dict[str, Any]:
    try:
        async with asyncio.timeout(_DB_TIMEOUT_SECONDS):
            async with get_connection() as conn:
                await conn.fetchval("SELECT 1")
        return {"status": "ok"}
    except Exception as exc:
        return {"status": "failed", "error": type(exc).__name__}


def _check_consumer(stats: dict[str, object], stale: bool) -> dict[str, Any]:
    result: dict[str, Any] = dict(stats)
    if not stats["running"] or stats["fatal"]:
        result["status"] = "failed"
    elif stale or stats["recovering"]:
        result["status"] = "degraded"
    else:
        result["status"] = "ok"
    return result


@router.get("/live")
async def live() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/ready")
async def ready(request: Request) -> JSONResponse:
    stream_settings = request.app.state.anomaly_stream_settings
    database = await _check_database()
    trades = _check_consumer(
        stock_trade_consumer.stats(),
        stock_trade_consumer.is_stale(stream_settings.stale_after_seconds),
    )
    anomalies = _check_consumer(
        anomaly_consumer.stats(),
        anomaly_consumer.is_stale(stream_settings.stale_after_seconds),
    )

    overall: CheckStatus
    if database["status"] == "failed" or trades["status"] == "failed":
        overall = "failed"
    elif "ok" != trades["status"] or anomalies["status"] != "ok":
        overall = "degraded"
    else:
        overall = "ok"

    body = {
        "status": overall,
        "checks": {
            "database": database,
            "kafka_stock_trades": trades,
            "kafka_anomalies": anomalies,
        },
        "streams": {
            "realtime": ticker_router.stats(),
            "anomaly": anomaly_broadcaster.stats(),
        },
        "generator": stock_data_generator.status().model_dump(
            mode="json", by_alias=True
        ),
    }
    return JSONResponse(
        status_code=(
            status.HTTP_503_SERVICE_UNAVAILABLE
            if overall == "failed"
            else status.HTTP_200_OK
        ),
        content=body,
    )

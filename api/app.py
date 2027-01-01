"""FastAPI 애플리케이션 조립."""

from fastapi import APIRouter, FastAPI

from .errors import register_exception_handlers
from .lifespan import lifespan
from .middleware import RequestContextMiddleware
from .routes import anomaly, health, realtime, stock


def create_app() -> FastAPI:
    app = FastAPI(title="real-time-data-stream", lifespan=lifespan)
    register_exception_handlers(app)
    app.add_middleware(RequestContextMiddleware)

    v1 = APIRouter(prefix="/api/v1")
    v1.include_router(health.router)
    v1.include_router(stock.router)
    v1.include_router(realtime.router)
    v1.include_router(anomaly.router)
    app.include_router(v1)
    return app

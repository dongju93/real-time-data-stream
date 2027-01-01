"""애플리케이션 수명주기: 리소스 생성·연결(조립 지점)과 역순 정리."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from anomaly import anomaly_broadcaster
from anomaly.settings import load_stream_settings
from database.connector import db_pool
from messaging import anomaly_consumer, stock_trade_consumer
from realtime import ticker_router
from realtime.settings import load_realtime_settings
from stock_generator import stock_data_generator
from utils import logger_instance
from utils.shutdown import shutdown_coordinator

logger = logger_instance("lifecycle")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    app.state.anomaly_stream_settings = load_stream_settings()
    app.state.realtime_settings = load_realtime_settings()

    # DB 가 아직 준비되지 않았으면 지수 backoff 로 재시도한다(#19).
    await db_pool.create()
    logger.info("Database connection pool created", extra={"event": "db.pool_created"})

    # 조립 지점(#3·#13): 공유 consumer 가 파싱한 이벤트 배치를 fan-out 대상으로
    # 흘려보내도록 연결한다. consumer 는 라우터/broadcaster 를 직접 임포트하지
    # 않고 이 콜백 seam 으로만 결합해 순환 임포트를 피한다.
    stock_trade_consumer.set_event_handler(ticker_router.route)
    anomaly_consumer.set_event_handler(anomaly_broadcaster.publish)

    ticker_router.configure(app.state.realtime_settings.subscriber_queue_size)
    anomaly_broadcaster.reopen()
    anomaly_broadcaster.configure(
        replay_buffer_size=app.state.anomaly_stream_settings.replay_buffer_size,
        queue_maxsize=app.state.anomaly_stream_settings.subscriber_queue_size,
    )

    # SIGTERM/SIGINT 를 uvicorn 보다 먼저 받아 SSE·WebSocket 이 스스로 끝나게
    # 한다(#16·#19). WebSocket 은 shutdown_coordinator.wait() 로 감지한다.
    shutdown_coordinator.add_callback(anomaly_broadcaster.close)
    shutdown_coordinator.install()

    await stock_trade_consumer.create()
    await anomaly_consumer.create()

    yield

    # 남아 있는 장기 연결에 종료를 알린다(신호 없이 lifespan 만 끝나는 경우 포함).
    shutdown_coordinator.trigger()
    shutdown_coordinator.uninstall()

    # 장수명 태스크를 먼저 중지한 뒤 해당 태스크가 사용하는 리소스를 정리한다
    await stock_data_generator.stop()
    await anomaly_consumer.close()
    await stock_trade_consumer.close()
    await db_pool.close()
    logger.info("Application resources released", extra={"event": "app.stopped"})

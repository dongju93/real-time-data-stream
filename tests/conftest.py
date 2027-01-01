"""공용 fixture: 외부 의존(PostgreSQL·Kafka) 없이 FastAPI 앱 lifespan 을 띄운다."""

from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient


@pytest.fixture
def app_client(monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    import main
    from database.connector import db_pool
    from messaging import anomaly_consumer, stock_trade_consumer

    async def noop(*_: object, **__: object) -> None:
        return None

    monkeypatch.setattr(db_pool, "create", noop)
    monkeypatch.setattr(db_pool, "close", noop)
    for consumer in (stock_trade_consumer, anomaly_consumer):
        monkeypatch.setattr(consumer, "create", noop)
        monkeypatch.setattr(consumer, "close", noop)

    with TestClient(main.stock_streamer) as client:
        yield client

"""DB 설정이 import 시점이 아니라 create() 시점에 읽히고, 재시도 정책을 따르는지."""

import asyncio

import pytest

from database import connector
from database.connector import DatabasePool, DatabaseSettings, load_database_settings


def _settings(**overrides: object) -> DatabaseSettings:
    values: dict[str, object] = {
        "host": "localhost",
        "port": 5432,
        "database": "stock",
        "user": "app",
        "password": "secret",
        "connect_retries": 2,
        "connect_retry_backoff_seconds": 0,
    }
    values.update(overrides)
    return DatabaseSettings.model_validate(values)


def test_load_database_settings_reads_env_toml() -> None:
    settings = load_database_settings()
    assert settings.host
    assert settings.max_size >= settings.min_size
    # 비밀번호는 SecretStr 이라 repr/로그에 원문이 노출되지 않는다
    raw_password = settings.password.get_secret_value()
    assert raw_password not in repr(settings)


def test_pool_retries_then_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = 0
    sentinel = object()

    async def fake_create(self: DatabasePool, settings: DatabaseSettings) -> object:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ConnectionRefusedError("not yet")
        return sentinel

    monkeypatch.setattr(DatabasePool, "_create_pool", fake_create)
    pool = DatabasePool(_settings())

    assert asyncio.run(pool.create()) is sentinel
    assert calls == 3


def test_pool_gives_up_after_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = 0

    async def fake_create(self: DatabasePool, settings: DatabaseSettings) -> object:
        nonlocal calls
        calls += 1
        raise ConnectionRefusedError("down")

    monkeypatch.setattr(DatabasePool, "_create_pool", fake_create)
    pool = DatabasePool(_settings(connect_retries=1))

    with pytest.raises(ConnectionRefusedError):
        asyncio.run(pool.create())
    assert calls == 2


def test_non_retryable_error_fails_immediately(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = 0

    async def fake_create(self: DatabasePool, settings: DatabaseSettings) -> object:
        nonlocal calls
        calls += 1
        raise ValueError("bad config")

    monkeypatch.setattr(DatabasePool, "_create_pool", fake_create)
    pool = DatabasePool(_settings())

    with pytest.raises(ValueError):
        asyncio.run(pool.create())
    assert calls == 1


def test_get_connection_requires_pool() -> None:
    async def use() -> None:
        async with connector.get_connection():
            pass

    with pytest.raises(RuntimeError, match="not initialized"):
        asyncio.run(use())

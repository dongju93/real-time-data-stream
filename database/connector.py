"""PostgreSQL(asyncpg) 커넥션 풀 수명주기.

접속 정보와 풀 크기는 `env.toml` 의 `[database.*]` 에서 읽는다(#17). 예전에는
모듈 import 시점에 설정을 읽어, env.toml 이 없거나 값이 잘못되면 import 만으로
실패했고 테스트에서 주입할 방법도 없었다. 이제 `create()` 시점에 한 번 읽는다.
"""

import asyncio
from contextlib import asynccontextmanager
from typing import Annotated, AsyncGenerator

from asyncpg import Connection, Pool, create_pool
from asyncpg.exceptions import CannotConnectNowError
from pydantic import BaseModel, Field, SecretStr

from utils.config_loader import get_config, get_config_or
from utils.logger import logger_instance

logger = logger_instance("database")


class DatabaseSettings(BaseModel):
    """검증된 PostgreSQL 접속·풀 설정."""

    host: Annotated[str, Field(min_length=1)]
    port: Annotated[int, Field(ge=1, le=65535)]
    database: Annotated[str, Field(min_length=1)]
    user: Annotated[str, Field(min_length=1)]
    password: SecretStr
    min_size: Annotated[int, Field(ge=0)] = 5
    max_size: Annotated[int, Field(ge=1)] = 20
    command_timeout: Annotated[float, Field(gt=0)] = 60.0
    # 기동 시 DB 가 아직 준비되지 않았을 때(compose 동시 기동 등) 재시도 정책(#19).
    connect_retries: Annotated[int, Field(ge=0)] = 5
    connect_retry_backoff_seconds: Annotated[float, Field(ge=0)] = 1.0
    connect_retry_max_backoff_seconds: Annotated[float, Field(gt=0)] = 10.0


def load_database_settings() -> DatabaseSettings:
    """`env.toml`(+ `RTDS__DATABASE__*` 환경 변수)에서 DB 설정을 읽는다."""

    def pool(key: str, default: object) -> object:
        return get_config_or("database", "pool", key, default)

    return DatabaseSettings(
        host=get_config("database", "connection", "host"),
        port=get_config("database", "connection", "port"),
        database=get_config("database", "connection", "database"),
        user=get_config("database", "credentials", "user"),
        password=get_config("database", "credentials", "password"),
        min_size=pool("min_size", 5),
        max_size=pool("max_size", 20),
        command_timeout=pool("command_timeout", 60.0),
        connect_retries=pool("connect_retries", 5),
        connect_retry_backoff_seconds=pool("connect_retry_backoff_seconds", 1.0),
        connect_retry_max_backoff_seconds=pool(
            "connect_retry_max_backoff_seconds", 10.0
        ),
    )


class DatabasePool:
    def __init__(self, settings: DatabaseSettings | None = None) -> None:
        self.pool: Pool | None = None
        self._settings = settings

    async def _create_pool(self, settings: DatabaseSettings) -> Pool:
        return await create_pool(
            user=settings.user,
            password=settings.password.get_secret_value(),
            database=settings.database,
            host=settings.host,
            port=settings.port,
            min_size=settings.min_size,
            max_size=settings.max_size,
            max_queries=10000,
            max_inactive_connection_lifetime=300.0,
            command_timeout=settings.command_timeout,
            server_settings={
                "jit": "on",
                "application_name": "real-time-data-stream",
                "tcp_keepalives_idle": "600",
                "tcp_keepalives_interval": "30",
                "tcp_keepalives_count": "3",
            },
        )

    async def create(self) -> Pool:
        """풀을 만든다. 접속 실패는 지수 backoff 로 `connect_retries` 번 재시도한다."""
        if self.pool:
            return self.pool

        settings = self._settings or load_database_settings()
        self._settings = settings

        attempt = 0
        backoff = settings.connect_retry_backoff_seconds
        while True:
            try:
                self.pool = await self._create_pool(settings)
                return self.pool
            except (OSError, asyncio.TimeoutError, CannotConnectNowError) as exc:
                # 네트워크 미도달·DB 기동 중만 재시도한다. 인증 실패·DB 없음 같은
                # 설정 오류(그 외 PostgresError)는 재시도해도 바뀌지 않으므로 바로 실패.
                if attempt >= settings.connect_retries:
                    logger.error(
                        "Database connection failed; giving up",
                        extra={
                            "event": "db.connect_failed",
                            "attempts": attempt + 1,
                            "host": settings.host,
                            "port": settings.port,
                        },
                    )
                    raise
                attempt += 1
                logger.warning(
                    f"Database not reachable, retrying in {backoff:.1f}s: {exc}",
                    extra={
                        "event": "db.connect_retry",
                        "attempt": attempt,
                        "backoff_seconds": backoff,
                    },
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, settings.connect_retry_max_backoff_seconds)

    async def close(self) -> None:
        if self.pool:
            await self.pool.close()
            self.pool = None


db_pool = DatabasePool()


@asynccontextmanager
async def get_connection() -> AsyncGenerator[Connection]:
    if not db_pool.pool:
        raise RuntimeError("Database pool not initialized")

    async with db_pool.pool.acquire() as conn:
        yield conn

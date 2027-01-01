"""공통 KafkaBatchConsumer: 파싱·무시·실패 집계와 핸들러 전달(브로커 없이)."""

import asyncio
from typing import Any

from confluent_kafka import KafkaError

from messaging.config import KafkaSettings
from messaging.consumer import AnomalyConsumer, FatalConsumerError, StockTradeConsumer
from tests.anomaly_helpers import anomaly_message
from tests.test_cdc_parsing import make_after, make_message


class FakeMessage:
    def __init__(self, value: bytes | None, error: Any = None) -> None:
        self._value = value
        self._error = error

    def value(self) -> bytes | None:
        return self._value

    def error(self) -> Any:
        return self._error

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return 42


class FakeError:
    def __init__(self, code: int, fatal: bool = False) -> None:
        self._code = code
        self._fatal = fatal

    def code(self) -> int:
        return self._code

    def fatal(self) -> bool:
        return self._fatal

    def str(self) -> str:
        return f"code={self._code}"


SETTINGS = KafkaSettings(bootstrap_servers="x:9092", group_id="g", topic="t")


def test_trade_consumer_parses_skips_and_counts_failures() -> None:
    consumer = StockTradeConsumer(SETTINGS)
    received: list[list[Any]] = []
    consumer.set_event_handler(received.append)

    async def run() -> None:
        consumer._handle_messages(
            [
                FakeMessage(make_message(after=make_after())),
                FakeMessage(make_message(op="u", after=make_after())),
                FakeMessage(b"garbage"),
                FakeMessage(None, FakeError(KafkaError._PARTITION_EOF)),
            ]
        )

    asyncio.run(run())

    assert len(received) == 1 and received[0][0].ticker == "AAPL"
    stats = consumer.stats()
    assert stats["consumed"] == 3
    assert stats["parsed"] == 1
    assert stats["skipped"] == 1
    assert stats["parse_failures"] == 1


def test_anomaly_consumer_uses_anomaly_parser() -> None:
    consumer = AnomalyConsumer(SETTINGS)
    received: list[list[Any]] = []
    consumer.set_event_handler(received.append)

    asyncio.run(_handle(consumer, [FakeMessage(anomaly_message())]))

    assert received[0][0].anomaly_type == "PRICE_SPIKE"


def test_handler_error_is_isolated() -> None:
    consumer = AnomalyConsumer(SETTINGS)

    def boom(events: list[Any]) -> None:
        raise RuntimeError("handler broke")

    consumer.set_event_handler(boom)
    asyncio.run(_handle(consumer, [FakeMessage(anomaly_message())]))
    assert consumer.stats()["parsed"] == 1


def test_fatal_message_error_raises() -> None:
    consumer = StockTradeConsumer(SETTINGS)
    try:
        asyncio.run(_handle(consumer, [FakeMessage(None, FakeError(1, fatal=True))]))
    except FatalConsumerError:
        pass
    else:
        raise AssertionError("fatal Kafka error must raise")


def test_not_started_consumer_is_stale_and_not_running() -> None:
    consumer = AnomalyConsumer(SETTINGS)

    async def check() -> bool:
        return consumer.is_stale(1.0)

    assert asyncio.run(check()) is True
    assert consumer.running is False
    assert consumer.fatal is False


async def _handle(consumer: Any, messages: list[FakeMessage]) -> None:
    consumer._handle_messages(messages)

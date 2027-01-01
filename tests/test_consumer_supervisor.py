"""#19: 치명 오류 후 consumer 를 다시 만들어 소비를 재개한다."""

import asyncio
from typing import Any

import pytest

from messaging import consumer as consumer_module
from messaging.config import KafkaSettings
from messaging.consumer import FatalConsumerError, StockTradeConsumer


class FakeAIOConsumer:
    instances: list["FakeAIOConsumer"] = []
    fail_first: int = 1

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self.closed = False
        self.index = len(FakeAIOConsumer.instances)
        FakeAIOConsumer.instances.append(self)

    async def subscribe(self, topics: list[str]) -> None:
        self.topics = topics

    async def consume(self, num_messages: int, timeout: float) -> list[Any]:
        if self.index < FakeAIOConsumer.fail_first:
            raise FatalConsumerError("broker fenced us")
        await asyncio.sleep(0.01)
        return []

    async def close(self) -> None:
        self.closed = True


def test_fatal_error_triggers_restart(monkeypatch: pytest.MonkeyPatch) -> None:
    FakeAIOConsumer.instances = []
    monkeypatch.setattr(consumer_module, "AIOConsumer", FakeAIOConsumer)
    monkeypatch.setattr(consumer_module, "_RESTART_INITIAL_BACKOFF_SECONDS", 0.01)

    consumer = StockTradeConsumer(
        KafkaSettings(bootstrap_servers="x:9092", group_id="g", topic="t")
    )

    async def scenario() -> None:
        await consumer.create()
        for _ in range(200):
            if consumer.stats()["restarts"] == 1:
                break
            await asyncio.sleep(0.01)
        assert consumer.stats()["restarts"] == 1
        assert consumer.fatal is False
        consumer.raise_if_fatal()  # 회복 후에는 예외가 없다
        assert FakeAIOConsumer.instances[0].closed is True
        assert FakeAIOConsumer.instances[1].topics == ["t"]
        await consumer.close()
        assert FakeAIOConsumer.instances[1].closed is True

    asyncio.run(scenario())

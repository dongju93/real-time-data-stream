"""연속 생성기가 체결을 event_time 에 맞춰 나눠 넣는지(성능요구 #1 전제)."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

from stock_generator import StockDataInserter


class _Trade:
    def __init__(self, event_time: datetime) -> None:
        self.event_time = event_time


class _Generator:
    def __init__(self, trades: list[_Trade]) -> None:
        self._trades = trades

    def generate_distributed_trades(self, _: int) -> list[_Trade]:
        return list(self._trades)


class _RecordingInserter(StockDataInserter):
    def __init__(self) -> None:
        self.calls: list[tuple[int, float]] = []

    async def insert_trades_batch(self, trades: list[Any]) -> int:
        self.calls.append((len(trades), asyncio.get_running_loop().time()))
        return len(trades)


def test_trades_are_inserted_when_due() -> None:
    now = datetime.now(tz=UTC)
    trades = [_Trade(now - timedelta(seconds=1)) for _ in range(3)] + [
        _Trade(now + timedelta(milliseconds=300)) for _ in range(2)
    ]
    inserter = _RecordingInserter()

    async def run() -> int:
        return await inserter.generate_distributed_and_insert(
            _Generator(trades), 5  # type: ignore[arg-type]
        )

    assert asyncio.run(run()) == 5
    assert [count for count, _ in inserter.calls] == [3, 2]
    first, second = (at for _, at in inserter.calls)
    assert second - first >= 0.25  # 미래 체결은 그 시각까지 기다렸다 넣는다


def test_stop_event_interrupts_pacing() -> None:
    now = datetime.now(tz=UTC)
    trades = [_Trade(now + timedelta(seconds=30))]
    inserter = _RecordingInserter()

    async def run() -> int:
        stop = asyncio.Event()
        asyncio.get_running_loop().call_later(0.1, stop.set)
        return await inserter.generate_distributed_and_insert(
            _Generator(trades), 1, stop=stop  # type: ignore[arg-type]
        )

    assert asyncio.run(run()) == 0
    assert inserter.calls == []

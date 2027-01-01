"""#13·#16·#19: broadcaster fan-out, 느린 구독자 drop, Last-Event-ID replay, 종료."""

import asyncio

from anomaly.broadcaster import AnomalyBroadcaster
from anomaly.model import AnomalyFilter
from tests.anomaly_helpers import anomaly_event


def _event(n: int, **overrides: object):
    return anomaly_event(anomaly_id=f"id-{n}", **overrides)


def test_publish_respects_filters() -> None:
    async def scenario() -> None:
        broadcaster = AnomalyBroadcaster()
        aapl = broadcaster.subscribe(AnomalyFilter(tickers=frozenset({"AAPL"})))
        msft = broadcaster.subscribe(AnomalyFilter(tickers=frozenset({"MSFT"})))

        broadcaster.publish([_event(1, ticker="AAPL"), _event(2, ticker="MSFT")])

        assert (await aapl.subscription.get()).anomaly_id == "id-1"
        assert (await msft.subscription.get()).anomaly_id == "id-2"
        assert broadcaster.stats()["published"] == 2

    asyncio.run(scenario())


def test_slow_subscriber_drops_oldest() -> None:
    async def scenario() -> None:
        broadcaster = AnomalyBroadcaster(queue_maxsize=2)
        result = broadcaster.subscribe(AnomalyFilter())

        broadcaster.publish([_event(1), _event(2), _event(3)])

        sub = result.subscription
        assert sub.dropped == 1
        assert (await sub.get()).anomaly_id == "id-2"
        assert (await sub.get()).anomaly_id == "id-3"

    asyncio.run(scenario())


def test_replay_after_last_event_id() -> None:
    broadcaster = AnomalyBroadcaster(replay_buffer_size=10)
    broadcaster.publish(
        [_event(1), _event(2, ticker="MSFT"), _event(3), _event(4, ticker="MSFT")]
    )

    result = broadcaster.subscribe(AnomalyFilter(tickers=frozenset({"MSFT"})), "id-1")

    assert result.replay_state == "replayed"
    assert [e.anomaly_id for e in result.replay] == ["id-2", "id-4"]


def test_replay_unavailable_when_id_evicted() -> None:
    broadcaster = AnomalyBroadcaster(replay_buffer_size=2)
    broadcaster.publish([_event(1), _event(2), _event(3)])

    result = broadcaster.subscribe(AnomalyFilter(), "id-1")

    assert result.replay_state == "unavailable"
    assert result.replay == []


def test_replay_disabled() -> None:
    broadcaster = AnomalyBroadcaster(replay_buffer_size=0)
    broadcaster.publish([_event(1), _event(2)])

    result = broadcaster.subscribe(AnomalyFilter(), "id-1")

    assert result.replay_state == "unavailable"
    assert broadcaster.stats()["buffered"] == 0


def test_close_signals_subscribers_and_rejects_new() -> None:
    async def scenario() -> None:
        broadcaster = AnomalyBroadcaster(queue_maxsize=1)
        result = broadcaster.subscribe(AnomalyFilter())
        broadcaster.publish([_event(1)])  # 큐가 가득 차 있어도 종료 신호는 들어간다

        broadcaster.close()

        assert await result.subscription.get() is None
        late = broadcaster.subscribe(AnomalyFilter())
        assert await late.subscription.get() is None

        broadcaster.reopen()
        assert not broadcaster.closed

    asyncio.run(scenario())


def test_unsubscribe_stops_delivery() -> None:
    broadcaster = AnomalyBroadcaster()
    result = broadcaster.subscribe(AnomalyFilter())
    broadcaster.unsubscribe(result.subscription)
    broadcaster.publish([_event(1)])

    assert broadcaster.stats()["subscribers"] == 0
    assert result.subscription.dropped == 0


def test_configure_requires_no_subscribers() -> None:
    broadcaster = AnomalyBroadcaster()
    broadcaster.configure(replay_buffer_size=5, queue_maxsize=3)
    broadcaster.subscribe(AnomalyFilter())
    try:
        broadcaster.configure(replay_buffer_size=1, queue_maxsize=1)
    except RuntimeError:
        pass
    else:
        raise AssertionError("configure must fail while subscribed")

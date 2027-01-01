"""#14·#16: SSE 포맷과 연결 수명(replay, heartbeat, lagged, error, shutdown)."""

import asyncio
from collections.abc import AsyncIterator

import orjson
import pytest

from anomaly.broadcaster import AnomalyBroadcaster
from anomaly.model import AnomalyFilter
from anomaly.settings import AnomalyStreamSettings
from anomaly.sse import ConsumerHealth, anomaly_event_stream, format_sse
from tests.anomaly_helpers import anomaly_event


def parse_sse(message: str) -> dict[str, object]:
    fields: dict[str, object] = {}
    for line in message.rstrip("\n").split("\n"):
        if line.startswith(":"):
            continue
        key, _, value = line.partition(": ")
        fields[key] = orjson.loads(value) if key == "data" else value
    return fields


def test_format_sse_fields_and_terminator() -> None:
    message = format_sse(event="anomaly", event_id="abc", data={"a": 1}, retry_ms=3000)

    assert message == 'retry: 3000\nid: abc\nevent: anomaly\ndata: {"a":1}\n\n'


def test_format_sse_comment_and_newline_id() -> None:
    assert format_sse(comment="ping") == ": ping\n\n"
    with pytest.raises(ValueError):
        format_sse(event_id="a\nb")


def test_data_is_single_line_even_with_newlines_in_values() -> None:
    message = format_sse(event="x", data={"text": "a\nb"})
    assert message.count("\n") == 3  # event, data, 빈 줄


SETTINGS = AnomalyStreamSettings(
    heartbeat_seconds=0.05, retry_milliseconds=1500, replay_buffer_size=10
)


async def _next(stream: AsyncIterator[str]) -> dict[str, object]:
    return parse_sse(await asyncio.wait_for(anext(stream), timeout=2))


def test_stream_connect_replay_live_and_shutdown() -> None:
    async def scenario() -> None:
        broadcaster = AnomalyBroadcaster(replay_buffer_size=10)
        broadcaster.publish([anomaly_event(anomaly_id="a1"), anomaly_event(anomaly_id="a2")])

        stream = anomaly_event_stream(
            broadcaster, AnomalyFilter(), SETTINGS, lambda: "ok", last_event_id="a1"
        )
        status = await _next(stream)
        assert status["event"] == "status"
        assert status["retry"] == "1500"
        assert status["data"]["replay"] == {"state": "replayed", "count": 1}

        replayed = await _next(stream)
        assert replayed["id"] == "a2" and replayed["event"] == "anomaly"

        broadcaster.publish([anomaly_event(anomaly_id="a3")])
        live = await _next(stream)
        assert live["id"] == "a3"
        assert live["data"]["evidence"]["window_seconds"] == 60

        broadcaster.close()
        shutdown = await _next(stream)
        assert shutdown["event"] == "shutdown"
        with pytest.raises(StopAsyncIteration):
            await anext(stream)
        assert broadcaster.stats()["subscribers"] == 0

    asyncio.run(scenario())


def test_heartbeat_reports_consumer_health() -> None:
    async def scenario() -> None:
        health: list[ConsumerHealth] = ["stale"]
        broadcaster = AnomalyBroadcaster()
        stream = anomaly_event_stream(
            broadcaster, AnomalyFilter(), SETTINGS, lambda: health[0]
        )
        await _next(stream)  # status
        heartbeat = await _next(stream)
        assert heartbeat["event"] == "heartbeat"
        assert heartbeat["data"]["consumer"] == "stale"
        await stream.aclose()
        assert broadcaster.stats()["subscribers"] == 0

    asyncio.run(scenario())


def test_consumer_failure_sends_error_and_ends() -> None:
    async def scenario() -> None:
        broadcaster = AnomalyBroadcaster()
        stream = anomaly_event_stream(
            broadcaster, AnomalyFilter(), SETTINGS, lambda: "failed"
        )
        await _next(stream)
        error = await _next(stream)
        assert error["event"] == "error"
        assert error["data"]["code"] == "consumer_failed"
        with pytest.raises(StopAsyncIteration):
            await anext(stream)

    asyncio.run(scenario())


def test_lagged_status_before_next_event() -> None:
    async def scenario() -> None:
        broadcaster = AnomalyBroadcaster(queue_maxsize=1)
        stream = anomaly_event_stream(
            broadcaster, AnomalyFilter(), SETTINGS, lambda: "ok"
        )
        await _next(stream)
        broadcaster.publish(
            [anomaly_event(anomaly_id="b1"), anomaly_event(anomaly_id="b2")]
        )
        lagged = await _next(stream)
        assert lagged["event"] == "status"
        assert lagged["data"] == {"status": "lagged", "dropped": 1, "total_dropped": 1}
        assert (await _next(stream))["id"] == "b2"
        await stream.aclose()

    asyncio.run(scenario())


def test_filtered_events_are_not_sent() -> None:
    async def scenario() -> None:
        broadcaster = AnomalyBroadcaster()
        stream = anomaly_event_stream(
            broadcaster,
            AnomalyFilter(min_severity="HIGH"),
            SETTINGS,
            lambda: "ok",
        )
        await _next(stream)
        broadcaster.publish(
            [
                anomaly_event(anomaly_id="low", severity="LOW"),
                anomaly_event(anomaly_id="high", severity="HIGH"),
            ]
        )
        assert (await _next(stream))["id"] == "high"
        await stream.aclose()

    asyncio.run(scenario())

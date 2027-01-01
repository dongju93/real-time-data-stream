"""#18: 구조화 로그 형식과 요청/연결 문맥."""

import logging

import orjson

from utils.log_context import current_context, log_context
from utils.logger import JsonFormatter, TextFormatter, _ContextQueueHandler


def _record(msg: str = "hello %s", args: tuple = ("world",), **extra: object):
    record = logging.LogRecord("app.test", logging.INFO, __file__, 1, msg, args, None)
    for key, value in extra.items():
        setattr(record, key, value)
    return record


def _through_queue(record: logging.LogRecord) -> logging.LogRecord:
    import queue

    handler = _ContextQueueHandler(queue.SimpleQueue())
    return handler.prepare(record)


def test_json_line_has_core_fields_context_and_extra() -> None:
    with log_context(request_id="req-1"):
        prepared = _through_queue(_record(event="kafka.consume_error", attempt=2))

    line = orjson.loads(JsonFormatter().format(prepared))
    assert line["message"] == "hello world"
    assert line["level"] == "INFO"
    assert line["logger"] == "app.test"
    assert line["request_id"] == "req-1"
    assert line["event"] == "kafka.consume_error"
    assert line["attempt"] == 2
    assert line["ts"].endswith("Z")


def test_exception_is_a_separate_field() -> None:
    try:
        raise ValueError("boom")
    except ValueError:
        import sys

        record = logging.LogRecord(
            "app.test", logging.ERROR, __file__, 1, "failed", None, sys.exc_info()
        )
    line = orjson.loads(JsonFormatter().format(_through_queue(record)))
    assert line["message"] == "failed"
    assert "ValueError: boom" in line["exception"]


def test_text_format_appends_fields() -> None:
    text = TextFormatter().format(_through_queue(_record(event="ws.closed")))
    assert text.endswith("| event=ws.closed")


def test_context_is_restored() -> None:
    with log_context(a=1):
        with log_context(b=2):
            assert current_context() == {"a": 1, "b": 2}
        assert current_context() == {"a": 1}
    assert current_context() == {}

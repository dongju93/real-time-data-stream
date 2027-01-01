"""GET /api/v1/stock/anomaly 배선: 필터 검증, SSE 헤더, 종료 시 스트림 정리."""

import orjson
from fastapi.testclient import TestClient

from anomaly import anomaly_broadcaster


def _events(body: str) -> list[dict[str, object]]:
    events = []
    for block in body.strip().split("\n\n"):
        fields: dict[str, object] = {}
        for line in block.split("\n"):
            key, _, value = line.partition(": ")
            fields[key] = orjson.loads(value) if key == "data" else value
        events.append(fields)
    return events


def test_stream_ends_with_shutdown_when_server_is_closing(app_client: TestClient) -> None:
    # 종료 중인 서버에 붙으면 status 후 곧바로 shutdown 을 받고 연결이 끝난다
    app_client.portal.call(anomaly_broadcaster.close)

    response = app_client.get(
        "/api/v1/stock/anomaly",
        params=[("ticker", "aapl"), ("ticker", "MSFT"), ("type", "PRICE_SPIKE")],
        headers={"Last-Event-ID": "abc"},
    )

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert response.headers["cache-control"] == "no-cache"
    status, shutdown = _events(response.text)
    assert status["event"] == "status"
    assert status["data"]["filters"] == {
        "tickers": ["AAPL", "MSFT"],
        "anomaly_types": ["PRICE_SPIKE"],
        "min_severity": "LOW",
    }
    assert status["data"]["consumer"] == "unavailable"
    assert shutdown["event"] == "shutdown"


def test_invalid_filters_return_standard_error(app_client: TestClient) -> None:
    bad_ticker = app_client.get("/api/v1/stock/anomaly", params={"ticker": "A1"})
    assert bad_ticker.status_code == 422
    assert bad_ticker.json()["code"] == "validation_error"

    bad_type = app_client.get("/api/v1/stock/anomaly", params={"type": "NOPE"})
    assert bad_type.status_code == 422

    bad_severity = app_client.get(
        "/api/v1/stock/anomaly", params={"minSeverity": "CRITICAL"}
    )
    assert bad_severity.status_code == 422

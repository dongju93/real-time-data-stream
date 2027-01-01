"""#18: 헬스 체크와 요청 추적 헤더."""

from fastapi.testclient import TestClient


def test_live(app_client: TestClient) -> None:
    response = app_client.get("/api/v1/health/live")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_request_id_is_echoed_or_generated(app_client: TestClient) -> None:
    echoed = app_client.get("/api/v1/health/live", headers={"X-Request-ID": "abc-1"})
    assert echoed.headers["x-request-id"] == "abc-1"

    generated = app_client.get(
        "/api/v1/health/live", headers={"X-Request-ID": "bad id with spaces"}
    )
    assert generated.headers["x-request-id"] != "bad id with spaces"
    assert len(generated.headers["x-request-id"]) == 32


def test_ready_fails_without_database_and_consumers(app_client: TestClient) -> None:
    response = app_client.get("/api/v1/health/ready")

    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "failed"
    assert body["checks"]["database"]["status"] == "failed"
    assert body["checks"]["kafka_stock_trades"]["status"] == "failed"
    assert set(body["streams"]) == {"realtime", "anomaly"}
    assert body["generator"]["state"] == "idle"


def test_unknown_route_uses_error_envelope(app_client: TestClient) -> None:
    response = app_client.get("/api/v1/nope")
    assert response.status_code == 404
    assert response.json()["code"] == "http_error"

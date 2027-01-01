"""실제 파이프라인(PostgreSQL·Debezium·Kafka·Flink·앱) 통합 테스트 설정 (#20).

`RTDS_E2E_BASE_URL` 이 없으면 전부 건너뛴다. CI 의 `e2e` job 이 docker compose
스택과 uvicorn 을 띄운 뒤 이 값을 넣어 실행한다. 로컬에서는:

    cd docker/data-pipeline && docker compose up -d
    ./debezium/register-connector.sh && ./flink/submit-anomaly-job.sh
    uv run uvicorn main:stock_streamer &   # RTDS__DATABASE__CREDENTIALS__* 필요
    RTDS_E2E_BASE_URL=http://127.0.0.1:8000 uv run pytest tests/integration
"""

import os
import pytest

BASE_URL = os.environ.get("RTDS_E2E_BASE_URL")


def pytest_collection_modifyitems(
    config: pytest.Config, items: list[pytest.Item]
) -> None:
    if BASE_URL:
        return
    skip = pytest.mark.skip(reason="RTDS_E2E_BASE_URL not set (integration stack)")
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)


@pytest.fixture
def base_url() -> str:
    assert BASE_URL is not None
    return BASE_URL.rstrip("/")



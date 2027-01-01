"""DB 커밋 → 애플리케이션 도착 지연 측정 (성능 요구사항 #1 점검, 개발 항목 #21).

Debezium envelope 의 `source.ts_ms`(PostgreSQL 트랜잭션 커밋 시각)와 공유 consumer
가 이벤트를 라우터에 넘기는 순간의 벽시계 차이를 최근 N 건 창으로 모은다.
= Debezium 캡처 + Kafka 전달 + consumer poll/파싱 구간. `/api/v1/health/ready`
의 `streams.realtime.commit_to_route_ms` 로 노출된다.

WebSocket 구간(라우터 → 클라이언트 수신)은 캔들의 `sent_at_ms` 로 클라이언트가
잰다(`performance/ws_load.js`). 두 값의 합이 DB 커밋 → 클라이언트 수신 지연이다.
두 시각은 서로 다른 기계의 시계일 수 있으므로, 같은 호스트이거나 NTP 동기 환경
에서 해석한다.
"""

import math
from collections import deque


class LatencyTracker:
    __slots__ = ("_samples", "_total")

    def __init__(self, window: int = 10_000) -> None:
        self._samples: deque[float] = deque(maxlen=window)
        self._total = 0

    def observe(self, milliseconds: float) -> None:
        # 시계 차이로 음수가 나올 수 있어 0 으로 자른다(분포 왜곡 방지).
        self._samples.append(max(0.0, milliseconds))
        self._total += 1

    def summary(self) -> dict[str, float | int | None]:
        samples = sorted(self._samples)
        if not samples:
            return {"observed": self._total, "window": 0, "p50": None, "p95": None,
                    "p99": None, "max": None}

        def percentile(q: float) -> float:
            # nearest-rank: ceil(q * n) 번째 값
            index = max(0, math.ceil(q * len(samples)) - 1)
            return round(samples[index], 1)

        return {
            "observed": self._total,
            "window": len(samples),
            "p50": percentile(0.50),
            "p95": percentile(0.95),
            "p99": percentile(0.99),
            "max": round(samples[-1], 1),
        }

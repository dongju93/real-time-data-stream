#!/usr/bin/env python3
"""성능 요구사항 #2: 배치당 10,000건 COPY 삽입 < 500ms 점검.

애플리케이션과 같은 경로(`StockDataGenerator.generate_historical_batch` →
`asyncpg.copy_records_to_table`)로 배치를 만들고, 삽입 시간만 잰다(생성 시간 제외).
DB 접속 정보는 env.toml(+ RTDS__DATABASE__* 환경 변수)을 쓴다.

    uv run python performance/bulk_insert_bench.py --batches 20 --batch-size 10000

결과는 JSON 한 줄(p50/p95/max, 기준 통과 여부)로 출력하고, 기준을 넘으면 종료 코드 1.
넣은 행은 기본으로 지운다(--keep 으로 유지).
"""

import argparse
import asyncio
import json
import math
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import asyncpg  # noqa: E402

from database.connector import load_database_settings  # noqa: E402
from stock_generator import StockDataGenerator  # noqa: E402

COLUMNS = [
    "event_time",
    "event_id",
    "ticker",
    "price",
    "volume",
    "trade_type",
    "trade_id",
    "market_code",
    "currency_code",
]


def percentile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    return ordered[max(0, math.ceil(q * len(ordered)) - 1)]


async def run(batches: int, batch_size: int, threshold_ms: float, keep: bool) -> int:
    settings = load_database_settings()
    conn = await asyncpg.connect(
        host=settings.host,
        port=settings.port,
        user=settings.user,
        password=settings.password.get_secret_value(),
        database=settings.database,
    )
    generator = StockDataGenerator()
    # 다른 데이터와 섞이지 않도록 과거의 고정 구간에 넣고, 끝나면 그 구간만 지운다.
    range_end = datetime.now(tz=UTC) - timedelta(days=1)
    range_start = range_end - timedelta(hours=1)
    durations: list[float] = []
    inserted_ids: list[object] = []
    try:
        for index in range(batches):
            trades = generator.generate_historical_batch(
                batch_size, range_start, range_end, seed=1000 + index
            )
            records = [trade.to_tuple() for trade in trades]
            inserted_ids.extend(str(trade.event_id) for trade in trades)
            started = time.perf_counter()
            await conn.copy_records_to_table(
                "stock_trades", records=records, columns=COLUMNS
            )
            durations.append((time.perf_counter() - started) * 1000)
    finally:
        if not keep and inserted_ids:
            # 벤치가 넣은 행만 지운다(같은 구간의 다른 데이터는 건드리지 않음).
            await conn.execute(
                "DELETE FROM stock_trades WHERE event_time BETWEEN $1 AND $2 "
                "AND event_id = ANY($3::uuid[])",
                range_start,
                range_end,
                inserted_ids,
            )
        await conn.close()

    result = {
        "scenario": "bulk_insert",
        "batches": batches,
        "batch_size": batch_size,
        "p50_ms": round(percentile(durations, 0.5), 1),
        "p95_ms": round(percentile(durations, 0.95), 1),
        "max_ms": round(max(durations), 1),
        "threshold_ms": threshold_ms,
        "passed": percentile(durations, 0.95) < threshold_ms,
    }
    print(json.dumps(result))
    return 0 if result["passed"] else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--batches", type=int, default=20)
    parser.add_argument("--batch-size", type=int, default=10_000)
    parser.add_argument("--threshold-ms", type=float, default=500.0)
    parser.add_argument(
        "--keep", action="store_true", help="do not delete inserted benchmark rows"
    )
    args = parser.parse_args()
    return asyncio.run(run(args.batches, args.batch_size, args.threshold_ms, args.keep))


if __name__ == "__main__":
    raise SystemExit(main())

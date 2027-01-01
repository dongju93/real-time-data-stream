# 성능 요구사항 점검 시나리오 (개발 항목 #21)

README 의 성능 요구사항 세 가지를 같은 절차로 다시 잴 수 있게 정리한다. 각 시나리오는 **준비 → 부하 → 측정 → 판정** 순서이고, 결과는 README 의 "#11 대량 데이터 조회 성능 측정" 표 형식으로 남긴다.

| #   | 시나리오                    | 기준                                      | 도구                                                   |
| --- | --------------------------- | ----------------------------------------- | ------------------------------------------------------ |
| 1   | 실시간 호가 전송(WebSocket) | 1,000 연결·초당 5,000건, DB 커밋 → 수신 < 100ms | `performance/ws_load.js`(k6), `/api/v1/health/ready` |
| 2   | 거래 데이터 삽입(COPY)      | 배치당 10,000건 < 500ms                    | `performance/bulk_insert_bench.py`                     |
| 3   | 히스토리 조회(REST)         | 30일(약 1,296,000건) 조회 < 2초            | `performance/run.sh`(hyperfine + k6 `load.js`)         |

## 공통 준비

1. 스택: `docker/data-pipeline` 에서 `docker compose up -d`, `./debezium/register-connector.sh`, `./flink/submit-anomaly-job.sh`.
2. 앱: `RTDS__DATABASE__CREDENTIALS__*` 를 넣고 `uv run uvicorn main:stock_streamer --host 0.0.0.0 --port 8000`. 부하 중에는 `RTDS__LOGGING__OUTPUT__LEVEL=WARNING` 으로 로그 I/O 를 줄인다.
3. 측정 기록: 실행 환경(CPU·메모리·Docker 자원), 버전(`docker compose images`, `uv pip list`), 시작·종료 시각.
4. 기준 하드웨어(README 표)와 다르면 결과 옆에 차이를 적는다. 노트북 측정은 상대 비교용이다.

## 시나리오 1 — 실시간 호가 전송 (WebSocket)

**목표**: 1,000 동시 연결, 초당 5,000건 체결에서 DB 커밋 → 클라이언트 수신 p95 < 100ms.

### 지연을 나눠서 잰다

캔들은 tick 주기(최소 1초)마다 묶어서 보내므로 "체결 하나가 화면에 보이기까지"는 설계상 최대 tick 만큼 늦다. 요구사항의 100ms 는 파이프라인 지연이므로 두 구간으로 나눠 잰다.

| 구간                          | 측정 방법                                                                                             |
| ----------------------------- | ----------------------------------------------------------------------------------------------------- |
| ① DB 커밋 → 앱 라우터 도착     | 서버: Debezium `source.ts_ms`(커밋 시각)와 라우팅 시각의 차. `GET /api/v1/health/ready` → `streams.realtime.commit_to_route_ms`(최근 1만 건 p50/p95/p99/max) |
| ② 앱 송신 → 클라이언트 수신    | 클라이언트: 캔들 `sent_at_ms` 와 수신 시각의 차. k6 지표 `ws_server_to_client_ms`                       |

판정: ①의 p95 + ②의 p95 < 100ms. 두 시각이 다른 기계 시계면 NTP 동기 상태를 적고, 가능하면 부하 발생기를 앱과 같은 호스트에서 돌린다.

### 절차

1. 부하 데이터: 생성기를 초당 약 5,000건으로 맞춘다. 연속 모드는 약 10초마다 `randint(min_batch_size, default_batch_size × max_batch_multiplier)` 건을 만들고, 각 체결을 자기 `event_time` 에 맞춰 약 100ms 단위로 나눠 넣는다(한 번에 넣지 않음). 평균 5만 건/10초가 되게 설정한다.

   ```bash
   export RTDS__STOCK_GENERATOR__GENERATION__DEFAULT_BATCH_SIZE=10000
   export RTDS__STOCK_GENERATOR__GENERATION__MAX_BATCH_MULTIPLIER=10   # 평균 ≈ 50,000 / 10s
   curl -X POST http://localhost:8000/api/v1/stock/generate
   ```

2. 연결 부하(연결마다 ticker 하나, tick=1):

   ```bash
   k6 run -e BASE_URL=ws://localhost:8000 -e VUS=1000 -e DURATION=2m \
     -e SESSION_SECONDS=110 performance/ws_load.js
   ```

   k6 임계값은 `ws_server_to_client_ms p(95)<100` 하나다. `ws_candle_ok`(status=ok 비율)는 참고용이다 — 어떤 초에 그 ticker 체결이 없으면 `empty` 가 정상이다.

3. 부하 중 30초 간격으로 서버 구간을 기록한다.

   ```bash
   watch -n 30 'curl -s localhost:8000/api/v1/health/ready | jq .streams.realtime'
   ```

4. 함께 볼 것: `dropped_events`(캔들, k6 `ws_dropped_events`) — 0 이 아니면 연결별 큐(`realtime.websocket.subscriber_queue_size`)가 넘쳤다는 뜻이고, 로그의 `ws.closed` 중 `close_code=1013` 은 느린 클라이언트로 정리된 연결이다.

## 시나리오 2 — 거래 데이터 삽입 (COPY)

**목표**: 배치당 10,000건 `COPY`(asyncpg `copy_records_to_table`) < 500ms.

```bash
uv run python performance/bulk_insert_bench.py --batches 20 --batch-size 10000
# {"scenario": "bulk_insert", "p50_ms": ..., "p95_ms": ..., "max_ms": ..., "passed": true}
```

- 생성 시간은 빼고 삽입 호출만 잰다. 판정은 p95 기준, 실패하면 종료 코드 1.
- 행은 하루 전 1시간 구간에 넣고 끝나면 그 행만 지운다(`--keep` 으로 유지).
- CDC 가 켜져 있으면 삽입분이 Kafka·Flink 로 흘러간다. 순수 삽입 성능을 보려면 Debezium 커넥터를 잠시 멈추고(`curl -X PUT localhost:8083/connectors/stock-trades-connector/pause`), 운영과 같은 조건을 보려면 켠 채로 잰다. 어느 쪽인지 결과에 적는다.

## 시나리오 3 — 히스토리 조회 (REST)

**목표**: 30일 범위(약 1,296,000건) 조회 응답 < 2초.

```bash
./performance/run.sh     # 시드 → EXPLAIN → hyperfine(원본·분 집계) → k6 load.js
```

- `run.sh` 는 `POST /api/v1/stock/generate`(historical, 30일, 1,296,000건)로 시드하고 끝날 때까지 기다린다. 시드가 끝나면 생성기가 `stock_trades_1min` 을 해당 구간만큼 refresh 한다.
- 원본 조회는 `limit=1000` 첫 페이지, 분 집계 조회는 `granularity=minute` 첫 페이지다. 응답 `metadata.aggregate_source` 로 continuous aggregate 경로를 탔는지 확인한다.
- 결과: `hyperfine.json`, `k6-summary.json`, `explain.txt` (결과 디렉터리는 실행 끝에 출력).

### 2026-07-10 측정과 이후 변경

README 의 측정(#11)에서 원본 첫 페이지는 API 평균 34ms 로 기준을 만족했고, 분 집계는 원본 테이블을 그 자리에서 묶어 API 평균 약 7.3초로 **기준을 넘었다**(continuous aggregate 직접 SQL 은 18.7ms).

이후 집계 조회는 `stock_trades_1min` 을 읽도록 바뀌었다(`history.aggregation.source = "auto"`).

- 범위 안쪽의 온전한 분은 continuous aggregate, 잘린 가장자리 분은 원본에서 계산해 합친다. 시가·종가는 분 버킷의 첫·마지막 체결 시각(`first_trade_at`·`last_trade_at`)으로 고르므로 원본 집계와 값이 같다(e2e 테스트 `test_continuous_aggregate_matches_raw_aggregation` 이 확인).
- `tradeType` 필터가 있으면 분 버킷에 그 차원이 없어 원본 경로를 쓴다.
- 기존 DB 는 `docker/data-pipeline/postgres/migrations/002_publication_insert_only.sql` → `001_stock_trades_1min_v2.sql` 적용 전까지 자동으로 원본 경로를 쓴다.

이 변경 뒤의 시나리오 3 수치는 아직 측정하지 않았다. 같은 환경에서 `run.sh` 를 다시 돌려 README 표에 "변경 후" 열로 추가한다.

## 결과 기록 양식

| 항목        | 값 |
| ----------- | -- |
| 측정 일시   |    |
| 환경        |    |
| 시나리오    |    |
| 핵심 지표   | p50 / p95 / max |
| 기준        |    |
| 판정        | 통과 / 실패     |
| 비고        | CDC 켬/끔, 로그 레벨, 원본/집계 경로 등 |

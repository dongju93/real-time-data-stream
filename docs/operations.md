# 운영 가이드: 설정, 로그, 장애 추적, 연결 정책

개발 항목 #17(설정 통합), #18(구조화 로그·장애 추적), #19(연결 종료·재시도·backpressure)를 정리한다.

## 1. 설정 (`env.toml`)

설정은 저장소 루트 `env.toml` 한 파일에 있다. 찾는 순서는 `RTDS_CONFIG_FILE` → 현재 디렉터리 → 저장소 루트다.

모든 키는 환경 변수로 덮어쓴다: `RTDS__<SECTION>__<SUBSECTION>__<KEY>`.

```bash
export RTDS__DATABASE__CREDENTIALS__USER=postgres
export RTDS__DATABASE__CREDENTIALS__PASSWORD=secret      # 숫자만 있어도 문자열로 유지
export RTDS__KAFKA__CONNECTION__BOOTSTRAP_SERVERS=broker:9092
export RTDS__LOGGING__OUTPUT__FORMAT=text
```

값의 타입은 파일에 있는 기존 값을 따른다(숫자·불리언·배열이면 TOML 리터럴로 해석, 문자열이면 그대로). 형식이 틀린 이름(`RTDS__DATABASE__PASSWORD`)은 기동 시 바로 실패한다.

| 섹션                       | 내용                                                   | 읽는 곳                        |
| -------------------------- | ------------------------------------------------------ | ------------------------------ |
| `logging.output`           | 로그 형식(`json`/`text`)·레벨·파일                     | `utils/logger.py`              |
| `database.*`               | 접속, 풀 크기, 기동 재시도                             | `database/connector.py`        |
| `kafka.connection`         | 브로커(호스트 실행 기준 `localhost:9094`)              | `messaging/config.py`          |
| `kafka.consumer`           | 체결 CDC consumer group base·offset 정책               | `messaging/config.py`          |
| `kafka.anomaly_consumer`   | 이상 거래 consumer group base·offset 정책              | `messaging/config.py`          |
| `kafka.topics`             | `stock_trades`(CDC), `anomalies`(Flink 출력)           | consumer, Flink job            |
| `flink.connection`/`job`   | JobManager REST, 컨테이너 내부 브로커, job 이름·병렬도 | `anomaly/flink_job.py`         |
| `anomaly.detection`        | 이상 탐지 임계값                                       | `anomaly/flink_job.py`         |
| `anomaly.stream`           | SSE heartbeat·retry·replay·큐 크기                     | `anomaly/sse.py`               |
| `realtime.websocket`       | WS 구독 대기·전송 timeout·큐 크기                      | `api/routes/realtime.py`       |
| `history.aggregation`      | 집계 조회 경로(`auto`: continuous aggregate, `raw`)     | `history/stock_fetcher.py`     |
| `stock_generator.*`        | 모의 데이터 생성기·가격 모델                           | `stock_generator.py`           |

Docker 스택의 자격증명은 `docker/data-pipeline/.env.compose.local` 한 곳에 둔다(README 참고).

## 2. 구조화 로그 (#18)

기본 형식은 한 줄에 JSON 한 건(stdout)이다.

```json
{"ts":"2027-01-01T16:21:43.535Z","level":"INFO","logger":"app.realtime","message":"WebSocket stream closed","pid":812,"connection_id":"6f0c…","ticker":"AAPL","event":"ws.closed","close_code":1013,"reason":"slow client","duration_seconds":42.1,"dropped_events":318}
```

- `request_id`(HTTP)·`connection_id`(WebSocket): `X-Request-ID` 헤더를 받으면 그 값을, 없으면 새로 만든다. 응답 헤더 `X-Request-ID` 로 돌려준다. 한 요청·연결의 로그를 이 값으로 모을 수 있다.
- 로그 출력은 큐를 거쳐 별도 스레드가 쓴다(이벤트 루프를 막지 않음).
- `logger` 는 `app.<component>`: `api`, `realtime`, `anomaly`, `kafka`, `database`, `history`, `generator`, `lifecycle`.

### 장애 추적 포인트 (`event` 필드)

| event                          | 레벨    | 의미 / 확인할 것                                                          |
| ------------------------------ | ------- | ------------------------------------------------------------------------- |
| `http.request`                 | INFO    | 요청 1건: `method`, `path`, `status`, `duration_ms`                       |
| `http.unhandled_error`         | ERROR   | 처리되지 않은 예외(500). `exception` 에 traceback                         |
| `db.pool_created`              | INFO    | 기동 시 DB 풀 생성                                                        |
| `db.connect_retry`             | WARNING | DB 미도달, `attempt`·`backoff_seconds` 후 재시도                          |
| `db.connect_failed`            | ERROR   | 재시도 소진 → 기동 실패                                                   |
| `kafka.consumer_started`       | INFO    | consumer 구독 시작                                                        |
| `kafka.consume_error`          | WARNING | 일시 오류, 지수 backoff 재시도(`consecutive_failures`)                    |
| `kafka.consumer_fatal`         | ERROR   | 치명 오류 또는 연속 5회 실패 → 스트림을 오류로 닫고 consumer 재생성 예정  |
| `kafka.consumer_restarted`     | INFO    | consumer 재생성 성공(`restarts` 누계)                                     |
| `kafka.consumer_restart_failed`| ERROR   | 재생성 실패, backoff 늘려 재시도                                          |
| `ws.connected` / `ws.closed`   | INFO    | WS 수명. `close_code`, `reason`, `duration_seconds`, `dropped_events`     |
| `ws.rejected`                  | INFO    | 첫 구독 메시지 없음/잘못됨(1008)                                          |
| `ws.error`                     | ERROR   | 예상하지 못한 WS 오류(1011)                                               |
| `sse.opened` / `sse.closed`    | INFO    | SSE 수명. `filters`, `dropped`                                            |
| `generator.requested`          | INFO    | 생성 요청(`mode`, `started`)                                              |
| `generator.cagg_refresh_failed`| WARNING | 시드 후 continuous aggregate refresh 실패(집계 조회는 원본 경로로 동작)   |
| `history.fetched`              | INFO    | 조회 1건: `rows`, `granularity`, `aggregate_source`                       |
| `history.cagg_unavailable`     | WARNING | `stock_trades_1min` 이 예전 정의 → 마이그레이션 필요, 원본 경로로 동작   |
| `app.stopped`                  | INFO    | 종료 시 리소스 정리 완료                                                  |

### 헬스 체크

| 경로                     | 의미                                                                                              |
| ------------------------ | ------------------------------------------------------------------------------------------------- |
| `GET /api/v1/health/live`  | 프로세스 생존. 항상 200                                                                          |
| `GET /api/v1/health/ready` | DB `SELECT 1`(2초), 두 consumer 상태·카운터, 스트림 구독·drop 통계, 생성기 상태                    |

`ready` 의 `status`: `ok`, `degraded`(consumer 지연·복구 중, 또는 이상 거래 consumer 문제), `failed`(DB 실패 또는 체결 consumer 정지/치명) — `failed` 일 때만 503 이다.

## 3. 연결 종료·재시도·backpressure 정책 (#19)

### 재시도

| 대상                     | 정책                                                                                              |
| ------------------------ | ------------------------------------------------------------------------------------------------- |
| DB 풀 생성(기동)         | 연결 거부·기동 중만 재시도, 1s부터 2배, 최대 10s, 5회(`database.pool.*`). 인증·설정 오류는 즉시 실패 |
| Kafka consume 일시 오류  | 0.5s부터 2배, 최대 10s. 연속 5회 실패하면 치명으로 본다                                           |
| Kafka 치명 오류          | 기존 consumer 를 닫고 1s부터 2배(최대 60s) 간격으로 재생성·재구독. 성공하면 정상으로 돌아간다     |
| Flink job                | Flink 재시작 전략(기본) + `submit-anomaly-job.sh` 재실행 시 같은 이름 job 을 취소하고 다시 제출    |

### WebSocket (`/api/v1/stock/real-time`)

| 상황                                             | 동작                                     |
| ------------------------------------------------ | ---------------------------------------- |
| 첫 구독 메시지가 `subscribe_timeout_seconds` 안에 없음 | close **1008**                           |
| 첫 구독 메시지가 JSON·스키마 위반                 | close **1008**                           |
| 이후 갱신 메시지 스키마 위반                      | 무시, 기존 ticker/tick 유지              |
| 캔들 전송이 `send_timeout_seconds` 초과           | close **1013** (느린 클라이언트)         |
| 체결 consumer 치명 상태                           | close **1011** — 클라이언트는 backoff 후 재연결 |
| 서버 종료(SIGTERM/SIGINT)                         | close **1001**                           |
| 데이터 없음 / consumer 지연                       | 연결 유지, 캔들 `status=empty` / `stale` |

### SSE (`/api/v1/stock/anomaly`)

| 상황                          | 동작                                                                   |
| ----------------------------- | ---------------------------------------------------------------------- |
| 연결                          | `status: connected` + `retry: <ms>`                                    |
| 재연결(`Last-Event-ID`)        | 버퍼에 있으면 이후 이벤트 replay, 없으면 `replay.state=unavailable`     |
| 보낼 이벤트 없음              | `heartbeat_seconds` 마다 `heartbeat`(consumer 상태 포함)               |
| consumer 치명 상태            | `error: consumer_failed` 후 종료 — 브라우저는 `retry` 간격으로 재연결   |
| 서버 종료                     | `shutdown` 후 종료                                                     |

### Backpressure

공유 consumer 루프는 어떤 구독자 때문에도 막히지 않는다. 연결마다 유한 큐가 있고, 가득 차면 **가장 오래된 항목을 버리고 최신을 넣는다**(실시간 시세는 최신성이 우선).

- WebSocket: `realtime.websocket.subscriber_queue_size`(기본 1000), 버린 체결 누계를 캔들의 `dropped_events` 로 보낸다.
- SSE: `anomaly.stream.subscriber_queue_size`(기본 256), 버림이 생기면 다음 이벤트 앞에 `status: lagged` 를 보낸다.
- 전송 자체가 막히는 느린 WS 클라이언트는 `send_timeout_seconds` 후 1013 으로 정리한다.

### 종료 순서

1. SIGTERM/SIGINT → `utils/shutdown.py` 가 uvicorn 보다 먼저 받아 SSE 에 `shutdown`, WS 에 1001 을 보내게 한다.
2. uvicorn 이 남은 요청을 기다린다(장기 연결은 1에서 이미 끝남).
3. lifespan 종료: 생성기 정지 → consumer 정리(offset commit, group leave) → DB 풀 종료.

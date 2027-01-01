-- 기존 DB 의 stock_trades_1min 을 새 정의(first_trade_at/last_trade_at,
-- materialized_only = false)로 바꾼다. 새 volume 은 01-ddl.sql 이 이미 새 정의로 만든다.
--
--   docker compose exec -T postgres-stock psql -U postgres -d stock \
--     -f - < postgres/migrations/001_stock_trades_1min_v2.sql
--
-- 002_publication_insert_only.sql 을 먼저 적용한다(refresh 가 막히지 않도록).
-- 마지막 CALL 은 보관 중인 전체 기간(끝난 분까지)을 다시 materialize 한다. 30일만
-- 채우면 그보다 오래된 구간은 real-time aggregation(watermark 이후만 원본 합산)으로도
-- 복구되지 않아 집계 조회에서 빠진다. 데이터 양에 따라 수십 초~수 분 걸린다.
-- 적용 전까지 앱은 분/시간/일 집계를 원본 테이블에서 계산한다(자동 감지).

DROP MATERIALIZED VIEW IF EXISTS stock_trades_1min;

CREATE MATERIALIZED VIEW stock_trades_1min
WITH
   (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
   time_bucket ('1 minute', event_time) AS bucket,
   ticker,
   market_code,
   FIRST (price, event_time) AS open_price,
   MAX(price) AS high_price,
   MIN(price) AS low_price,
   LAST (price, event_time) AS close_price,
   SUM(volume) AS total_volume,
   COUNT(*) AS trade_count,
   MIN(event_time) AS first_trade_at,
   MAX(event_time) AS last_trade_at
FROM
   stock_trades
GROUP BY
   bucket,
   ticker,
   market_code
WITH
   NO DATA;

SELECT
   add_continuous_aggregate_policy (
      'stock_trades_1min',
      start_offset => INTERVAL '1 hour',
      end_offset => INTERVAL '1 minute',
      schedule_interval => INTERVAL '1 minute'
   );

CALL refresh_continuous_aggregate ('stock_trades_1min', NULL, date_trunc('minute', now()));

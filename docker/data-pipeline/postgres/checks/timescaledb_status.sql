-- TimescaleDB 상태 점검 쿼리(수동 실행용). 초기화 스크립트(01-ddl.sql)에서 분리했다:
-- 버전에 따라 없는 뷰가 있으면 initdb 가 도중에 실패해 02-cdc.sh 가 실행되지 않기 때문이다.

-- 정책(job) 확인
SELECT job_id, application_name, schedule_interval, hypertable_name
FROM timescaledb_information.jobs
WHERE hypertable_name IN ('stock_trades', 'stock_trades_1min')
   OR application_name ILIKE '%stock_trades%';

-- 하이퍼테이블 상태 확인
SELECT
   *
FROM
   timescaledb_information.hypertables
WHERE
   hypertable_name = 'stock_trades';

-- 청크 정보 확인
SELECT
   chunk_name,
   range_start,
   range_end,
   is_compressed
FROM
   timescaledb_information.chunks
WHERE
   hypertable_name = 'stock_trades'
ORDER BY
   range_start DESC
LIMIT
   10;

-- 압축률 확인
SELECT
   pg_size_pretty(before_compression_total_bytes) AS before_compression,
   pg_size_pretty(after_compression_total_bytes) AS after_compression,
   ROUND(
      100 - (
         after_compression_total_bytes::numeric
         / NULLIF(before_compression_total_bytes, 0)::numeric * 100
      ),
      2
   ) AS compression_ratio
FROM
   hypertable_compression_stats('stock_trades');

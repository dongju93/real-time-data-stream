#!/usr/bin/env bash
# CDC(Debezium)용 replication role·publication·replication slot 초기화.
#
# postgres 공식 이미지 entrypoint 가 data volume 을 처음 만들 때 한 번 실행한다.
# role 이름·비밀번호는 .env.compose.local 의 CDC_USER / CDC_PASSWORD 에서 읽는다
# (예전 02-cdc.sql 처럼 파일을 직접 고칠 필요가 없다).
set -euo pipefail

: "${CDC_USER:?CDC_USER must be set in .env.compose.local}"
: "${CDC_PASSWORD:?CDC_PASSWORD must be set in .env.compose.local}"

# psql 변수(:"ident" / :'literal')로 넘겨 식별자·문자열을 psql 이 인용하게 한다.
# 비밀번호에 따옴표 등이 있어도 SQL 이 깨지지 않는다.
psql -v ON_ERROR_STOP=1 \
  --username "${POSTGRES_USER:-postgres}" \
  --dbname "${POSTGRES_DB}" \
  -v cdc_user="${CDC_USER}" \
  -v cdc_password="${CDC_PASSWORD}" \
  -v db_name="${POSTGRES_DB}" <<'SQL'
-- 1. 복제용 Role 생성
CREATE ROLE :"cdc_user" WITH REPLICATION LOGIN PASSWORD :'cdc_password';

-- 2. 권한 부여
GRANT CONNECT ON DATABASE :"db_name" TO :"cdc_user";
GRANT USAGE ON SCHEMA public TO :"cdc_user";

-- 3. publication 생성, chunk 기반으로 모든 테이블 변경사항 추적 필요.
--    INSERT 만 발행한다. 앱은 신규 체결(op=c)만 쓰고, DELETE/UPDATE 까지 발행하면
--    replica identity 가 없는 테이블(continuous aggregate 의 materialized hypertable)
--    에 대한 DELETE 가 막혀 stock_trades_1min refresh 가 실패한다.
CREATE PUBLICATION dbz_publication FOR ALL TABLES WITH (publish = 'insert');
ALTER PUBLICATION dbz_publication OWNER TO :"cdc_user";

-- 4. 복제 슬롯 생성, WAL 변경사항 추적
SELECT pg_create_logical_replication_slot('stock_trades_slot', 'pgoutput');
SQL

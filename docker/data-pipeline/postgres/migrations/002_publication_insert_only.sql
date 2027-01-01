-- 기존 DB 의 Debezium publication 이 INSERT 만 발행하도록 바꾼다.
--
-- FOR ALL TABLES publication 이 DELETE 를 발행하면, replica identity 가 없는
-- continuous aggregate 의 materialized hypertable 에서 DELETE 가 거부된다
-- ("cannot delete from table _materialized_hypertable_N because it does not have a
-- replica identity and publishes deletes"). refresh 는 기존 버킷을 지우고 다시
-- 쓰므로, 자동 refresh 정책과 수동 refresh_continuous_aggregate 가 모두 실패한다.
-- 앱은 신규 체결(op=c)만 쓰므로 INSERT 만 발행해도 기능 변화가 없다.
--
--   docker compose exec -T postgres-stock psql -U postgres -d stock \
--     -f - < postgres/migrations/002_publication_insert_only.sql
--
-- 001 보다 먼저 적용한다(001 의 마지막 refresh 가 기존 데이터를 지우며 다시 쓸 때 필요).

ALTER PUBLICATION dbz_publication SET (publish = 'insert');

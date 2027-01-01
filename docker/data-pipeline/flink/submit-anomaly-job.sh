#!/usr/bin/env bash
# Flink 이상 거래 탐지 SQL job 제출(개발 항목 #12).
#
# 1. env.toml 로 Flink SQL 을 렌더링한다(`python -m anomaly.flink_job`).
# 2. 입력(CDC)·결과 토픽을 미리 만든다(새 스택에서 소스가 실패하지 않고, consumer 가
#    먼저 구독해도 UNKNOWN_TOPIC 경고가 없도록).
# 3. 같은 이름으로 돌고 있는 job 을 취소한 뒤(재제출 = 설정 반영) sql-client 로 제출한다.
# 4. REST API 로 RUNNING 상태를 확인한다.
#
# 저장소 루트의 Python 환경이 필요하다. 기본값은 `uv run python`(PYTHON_CMD 로 변경).
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
compose_dir=$(cd -- "${script_dir}/.." && pwd)
repo_root=$(cd -- "${compose_dir}/../.." && pwd)
python_cmd=${PYTHON_CMD:-uv run python}
compose=(docker compose -f "${compose_dir}/docker-compose.yaml")
wait_seconds=${FLINK_WAIT_SECONDS:-120}

sql_file=$(mktemp)
trap 'rm -f "${sql_file}"' EXIT

cd "${repo_root}"
read -r job_name rest_url < <(${python_cmd} -m anomaly.flink_job --print-settings)
${python_cmd} -m anomaly.flink_job --output "${sql_file}"
read -r source_topic anomaly_topic < <(
  ${python_cmd} -c 'from utils import get_config; print(get_config("kafka", "topics", "stock_trades"), get_config("kafka", "topics", "anomalies"))'
)

echo "Waiting for Flink REST API at ${rest_url} ..."
deadline=$((SECONDS + wait_seconds))
until curl -fsS "${rest_url}/overview" >/dev/null 2>&1; do
  if (( SECONDS >= deadline )); then
    echo "Flink JobManager is not ready: ${rest_url}" >&2
    exit 1
  fi
  sleep 2
done

# 새 스택에서는 CDC 토픽이 첫 체결이 들어와야 생긴다. 토픽이 없으면 Flink Kafka
# 소스가 파티션 조회에 실패하므로 입력·출력 토픽을 모두 미리 만든다(있으면 그대로).
for topic in "${source_topic}" "${anomaly_topic}"; do
  "${compose[@]}" exec -T broker /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --if-not-exists \
    --topic "${topic}" --partitions 3 --replication-factor 1
done

running_jobs=$(
  curl -fsS "${rest_url}/jobs/overview" | ${python_cmd} -c '
import json, sys
name = sys.argv[1]
for job in json.load(sys.stdin).get("jobs", []):
    if job.get("name") == name and job.get("state") in {"RUNNING", "CREATED", "RESTARTING", "INITIALIZING"}:
        print(job["jid"])
' "${job_name}"
)
for jid in ${running_jobs}; do
  echo "Cancelling previous job ${job_name} (${jid})"
  curl -fsS -X PATCH "${rest_url}/jobs/${jid}?mode=cancel" >/dev/null
done

"${compose[@]}" cp "${sql_file}" jobmanager:/tmp/anomaly-detection.sql
"${compose[@]}" exec -T jobmanager /opt/flink/bin/sql-client.sh -f /tmp/anomaly-detection.sql

echo "Waiting for job ${job_name} to be RUNNING ..."
deadline=$((SECONDS + wait_seconds))
while true; do
  state=$(
    curl -fsS "${rest_url}/jobs/overview" | ${python_cmd} -c '
import json, sys
name = sys.argv[1]
jobs = [j for j in json.load(sys.stdin).get("jobs", []) if j.get("name") == name]
jobs.sort(key=lambda j: j.get("start-time", 0))
print(jobs[-1]["state"] if jobs else "MISSING")
' "${job_name}"
  )
  if [[ "${state}" == "RUNNING" ]]; then
    echo "Flink job ${job_name} is RUNNING."
    break
  fi
  if [[ "${state}" == "FAILED" ]] || (( SECONDS >= deadline )); then
    echo "Flink job ${job_name} did not reach RUNNING (state=${state})" >&2
    exit 1
  fi
  sleep 2
done

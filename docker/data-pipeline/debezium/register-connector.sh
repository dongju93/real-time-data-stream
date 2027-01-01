#!/usr/bin/env sh
# Debezium PostgreSQL 커넥터를 Kafka Connect 에 등록(없으면 생성, 있으면 설정 갱신).
#
# postgres-stock-connector.json 의 ${VAR} 자리를 ../.env.compose.local(또는 현재
# 환경 변수)의 값으로 채운 뒤 `PUT /connectors/<name>/config` 로 보낸다. PUT 은
# 멱등이라 다시 실행해도 안전하고, 설정을 바꾼 뒤 재실행하면 그대로 반영된다.

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
env_file=${ENV_FILE:-${script_dir}/../.env.compose.local}
connect_url=${CONNECT_URL:-http://localhost:8083}
connector_name=${CONNECTOR_NAME:-stock-trades-connector}
connector_file=${CONNECTOR_FILE:-${script_dir}/postgres-stock-connector.json}
max_attempts=${CONNECT_MAX_ATTEMPTS:-60}
attempt=1

if [ -f "${env_file}" ]; then
  set -a
  # shellcheck disable=SC1090
  . "${env_file}"
  set +a
fi
: "${POSTGRES_USER:=postgres}"
export POSTGRES_USER

# ${NAME} 치환 + JSON 문자열 escape(\ 와 "). 값이 없으면 실패한다.
render() {
  awk '
    function jesc(s,    out, i, c) {
      out = ""
      for (i = 1; i <= length(s); i++) {
        c = substr(s, i, 1)
        if (c == "\\" || c == "\"") out = out "\\" c
        else out = out c
      }
      return out
    }
    {
      line = $0
      out = ""
      while (match(line, /\$\{[A-Za-z_][A-Za-z0-9_]*\}/)) {
        name = substr(line, RSTART + 2, RLENGTH - 3)
        if (!(name in ENVIRON) || ENVIRON[name] == "") {
          printf "missing value for %s (set it in .env.compose.local)\n", name > "/dev/stderr"
          exit 2
        }
        out = out substr(line, 1, RSTART - 1) jesc(ENVIRON[name])
        line = substr(line, RSTART + RLENGTH)
      }
      print out line
    }
  ' "$1"
}

payload=$(render "${connector_file}")

until curl -fsS "${connect_url}/connectors" >/dev/null 2>&1; do
  if [ "${attempt}" -ge "${max_attempts}" ]; then
    echo "Kafka Connect is not ready: ${connect_url}" >&2
    exit 1
  fi

  attempt=$((attempt + 1))
  sleep 2
done

response_file=$(mktemp)
trap 'rm -f "${response_file}"' EXIT

status_code=$(
  printf '%s' "${payload}" | curl -sS -o "${response_file}" -w "%{http_code}" -X PUT \
    -H "Accept:application/json" \
    -H "Content-Type:application/json" \
    "${connect_url}/connectors/${connector_name}/config" \
    --data-binary @-
)

case "${status_code}" in
  201)
    echo "Debezium connector '${connector_name}' created."
    ;;
  200)
    echo "Debezium connector '${connector_name}' updated."
    ;;
  *)
    echo "Debezium connector registration failed: HTTP ${status_code}" >&2
    cat "${response_file}" >&2
    exit 1
    ;;
esac

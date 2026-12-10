#!/usr/bin/env bash
# End-to-end check: Postgres → landing → canonical (CE+Avro) → Redis + Iceberg
#
# Avoids kafka-console-consumer as the primary assertion (fragile under timeout /
# wrong topic names). Proves the pipeline via Redis, Trino/Iceberg, SR, offsets.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "${ROOT}"

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
SR_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
CONNECTOR_NAME="${CONNECTOR_NAME:-crm-customers-source}"
LANDING_TOPIC="${LANDING_TOPIC:-landing.crm.customers}"
CANONICAL_TOPIC="${CANONICAL_TOPIC:-canonical.customer.changed}"
EMAIL="${TEST_EMAIL:-verify-$(date +%s)@example.com}"
POLL_ATTEMPTS="${POLL_ATTEMPTS:-60}"
POLL_SLEEP="${POLL_SLEEP:-3}"
ICEBERG_TABLE="${ICEBERG_TABLE:-iceberg.crm.customer}"

compose() {
  docker compose "$@"
}

pass() { echo "OK  $*"; }
fail() { echo "FAIL $*" >&2; exit 1; }
step() { echo; echo "==> $*"; }

topic_offset() {
  local topic="$1"
  # e.g. landing.crm.customers:0:12  → 12
  compose exec -T kafka /kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server kafka:9092 \
    --topic "${topic}" 2>/dev/null \
    | awk -F: -v t="${topic}" '$1==t {print $3; found=1} END{if(!found) print 0}'
}

wait_connector_running() {
  step "Wait for connector ${CONNECTOR_NAME} RUNNING"
  for i in $(seq 1 60); do
    status="$(curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" 2>/dev/null || true)"
    if echo "${status}" | grep -q '"state"[[:space:]]*:[[:space:]]*"RUNNING"' \
      && echo "${status}" | grep -q '"tasks"'; then
      pass "connector is RUNNING"
      return
    fi
    sleep 2
  done
  fail "connector ${CONNECTOR_NAME} not RUNNING (is the stack up? register-connector.sh?)"
}

wait_subject() {
  step "Check Schema Registry subject ${CANONICAL_TOPIC}-value"
  for i in $(seq 1 30); do
    if curl -sf "${SR_URL}/subjects/${CANONICAL_TOPIC}-value/versions/latest" >/dev/null; then
      pass "schema subject registered"
      curl -s "${SR_URL}/subjects/${CANONICAL_TOPIC}-value/versions/latest" | head -c 200
      echo
      return
    fi
    sleep 2
  done
  fail "schema subject missing (schema-init / register-schema.sh)"
}

customer_id() {
  compose exec -T postgres psql -U crm -d crm -Atc \
    "SELECT id FROM crm.customers WHERE email='${EMAIL}' LIMIT 1;"
}

wait_offset_advanced() {
  local topic="$1"
  local before="$2"
  step "Wait for ${topic} offset to advance (before=${before})"
  for i in $(seq 1 "${POLL_ATTEMPTS}"); do
    local now
    now="$(topic_offset "${topic}")"
    if [[ "${now}" =~ ^[0-9]+$ ]] && [[ "${now}" -gt "${before}" ]]; then
      pass "${topic} offset ${before} → ${now}"
      return
    fi
    echo "  … offset still ${now:-?} (attempt ${i}/${POLL_ATTEMPTS})"
    sleep "${POLL_SLEEP}"
  done
  fail "${topic} offset did not advance past ${before}"
}

wait_redis_key() {
  local id="$1"
  local key="customer:${id}"
  step "Wait for Redis key ${key}"
  for i in $(seq 1 "${POLL_ATTEMPTS}"); do
    val="$(compose exec -T redis redis-cli GET "${key}" 2>/dev/null || true)"
    if [[ -n "${val}" && "${val}" != "(nil)" ]]; then
      pass "Redis GET ${key}"
      echo "${val}" | head -c 500
      echo
      echo "${val}" | grep -q 'ce_id' || fail "Redis JSON missing ce_id (CloudEvents projection)"
      echo "${val}" | grep -q 'ce_specversion\|ce_type\|ce_source' || fail "Redis JSON missing CE fields"
      echo "${val}" | grep -q "${EMAIL}" || fail "Redis JSON missing email ${EMAIL}"
      return
    fi
    sleep "${POLL_SLEEP}"
  done
  fail "Redis key ${key} not found"
}

wait_redis_gone() {
  local id="$1"
  local key="customer:${id}"
  step "Wait for Redis DEL ${key}"
  for i in $(seq 1 "${POLL_ATTEMPTS}"); do
    val="$(compose exec -T redis redis-cli GET "${key}" 2>/dev/null || true)"
    if [[ -z "${val}" || "${val}" == "(nil)" ]]; then
      pass "Redis key deleted"
      return
    fi
    sleep "${POLL_SLEEP}"
  done
  fail "Redis key ${key} still present after delete"
}

trino_sql() {
  compose exec -T trino trino --execute "$1" 2>/dev/null || true
}

wait_iceberg_row() {
  local id="$1"
  local expect_substr="${2:-}"
  step "Wait for Iceberg row source_customer_id=${id}"
  for i in $(seq 1 "${POLL_ATTEMPTS}"); do
    out="$(trino_sql "SELECT source_customer_id, email, last_name, op FROM ${ICEBERG_TABLE} WHERE source_customer_id='${id}'")"
    if echo "${out}" | grep -q "${id}"; then
      if [[ -n "${expect_substr}" ]] && ! echo "${out}" | grep -q "${expect_substr}"; then
        echo "  … row present but missing '${expect_substr}' (attempt ${i}/${POLL_ATTEMPTS})"
        sleep "${POLL_SLEEP}"
        continue
      fi
      pass "Iceberg row present"
      echo "${out}"
      return
    fi
    echo "  … no Iceberg row yet (attempt ${i}/${POLL_ATTEMPTS})"
    sleep "${POLL_SLEEP}"
  done
  fail "Iceberg row for ${id} not found"
}

wait_iceberg_gone() {
  local id="$1"
  step "Wait for Iceberg DELETE source_customer_id=${id}"
  for i in $(seq 1 "${POLL_ATTEMPTS}"); do
    out="$(trino_sql "SELECT count(*) FROM ${ICEBERG_TABLE} WHERE source_customer_id='${id}'")"
    # Trino --execute prints "0" (possibly quoted)
    if echo "${out}" | grep -Eq '^"?0"?$'; then
      pass "Iceberg row deleted"
      return
    fi
    echo "  … still present: ${out:-?} (attempt ${i}/${POLL_ATTEMPTS})"
    sleep "${POLL_SLEEP}"
  done
  fail "Iceberg row for ${id} still present after delete"
}

step "Integration verify (email=${EMAIL})"
echo "Note: canonical topic name is '${CANONICAL_TOPIC}'"
echo "      (not 'canonical.customer' — that wrong name auto-creates an empty topic)"

wait_connector_running
wait_subject

landing_before="$(topic_offset "${LANDING_TOPIC}")"
canonical_before="$(topic_offset "${CANONICAL_TOPIC}")"
pass "offsets before insert: landing=${landing_before} canonical=${canonical_before}"

step "INSERT into crm.customers"
compose exec -T postgres psql -U crm -d crm -v ON_ERROR_STOP=1 -c \
  "INSERT INTO crm.customers (email, first_name, last_name)
   VALUES ('${EMAIL}', 'Grace', 'Hopper');"
pass "inserted"

id="$(customer_id)"
[[ -n "${id}" ]] || fail "could not resolve customer id for ${EMAIL}"
pass "customer id=${id}"

wait_offset_advanced "${LANDING_TOPIC}" "${landing_before}"
wait_offset_advanced "${CANONICAL_TOPIC}" "${canonical_before}"
wait_redis_key "${id}"
wait_iceberg_row "${id}" "${EMAIL}"

step "UPDATE last_name"
compose exec -T postgres psql -U crm -d crm -v ON_ERROR_STOP=1 -c \
  "UPDATE crm.customers SET last_name='Hopper-Updated' WHERE email='${EMAIL}';"
for i in $(seq 1 "${POLL_ATTEMPTS}"); do
  updated="$(compose exec -T redis redis-cli GET "customer:${id}" 2>/dev/null || true)"
  if echo "${updated}" | grep -q 'Hopper-Updated'; then
    pass "Redis reflects UPDATE"
    break
  fi
  if [[ "${i}" -eq "${POLL_ATTEMPTS}" ]]; then
    fail "Redis not updated after UPDATE"
  fi
  sleep "${POLL_SLEEP}"
done
wait_iceberg_row "${id}" "Hopper-Updated"

step "DELETE customer"
compose exec -T postgres psql -U crm -d crm -v ON_ERROR_STOP=1 -c \
  "DELETE FROM crm.customers WHERE email='${EMAIL}';"
wait_redis_gone "${id}"
wait_iceberg_gone "${id}"

echo
pass "integration verify succeeded"
echo
echo "Manual checks:"
echo "  docker compose exec trino trino --execute \"SELECT * FROM ${ICEBERG_TABLE}\""
echo "  docker compose exec kafka /kafka/bin/kafka-console-consumer.sh \\"
echo "    --bootstrap-server kafka:9092 --topic ${CANONICAL_TOPIC} --property print.headers=true --from-beginning --timeout-ms 10000"

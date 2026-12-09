#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CFG="$(cd "$(dirname "$0")/.." && pwd)/connect/postgres-source.json"

echo "Waiting for Kafka Connect at ${CONNECT_URL} ..."
for i in $(seq 1 60); do
  if curl -sf "${CONNECT_URL}/connectors" >/dev/null; then
    break
  fi
  sleep 2
  if [[ "$i" -eq 60 ]]; then
    echo "Connect did not become ready" >&2
    exit 1
  fi
done

NAME="$(python3 -c "import json; print(json.load(open('${CFG}'))['name'])")"
if curl -sf "${CONNECT_URL}/connectors/${NAME}" >/dev/null 2>&1; then
  echo "Connector ${NAME} already exists — deleting and recreating"
  curl -sf -X DELETE "${CONNECT_URL}/connectors/${NAME}" >/dev/null
  sleep 2
fi

echo "Registering ${NAME} from ${CFG}"
curl -sf -X POST -H "Content-Type: application/json" \
  --data @"${CFG}" \
  "${CONNECT_URL}/connectors"
echo
echo "Status:"
curl -sf "${CONNECT_URL}/connectors/${NAME}/status"
echo

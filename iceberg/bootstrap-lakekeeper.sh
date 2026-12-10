#!/bin/sh
# Bootstrap Lakekeeper (idempotent) and create the `lake` warehouse.
set -eu

LK="${LAKEKEEPER_URL:-http://lakekeeper:8181}"

echo "Bootstrapping Lakekeeper at ${LK} ..."
code="$(curl -s -o /tmp/boot.out -w '%{http_code}' -X POST \
  "${LK}/management/v1/bootstrap" \
  -H 'Content-Type: application/json' \
  -d '{"accept-terms-of-use": true}')" || true
echo "bootstrap HTTP ${code}"
case "${code}" in
  200|201|204) ;;
  400|409)
    if grep -Eq 'CatalogAlreadyBootstrapped|already' /tmp/boot.out 2>/dev/null; then
      echo "already bootstrapped"
    else
      echo "bootstrap failed:"; cat /tmp/boot.out; exit 1
    fi
    ;;
  *) echo "bootstrap failed:"; cat /tmp/boot.out; exit 1 ;;
esac

echo "Creating warehouse 'lake' ..."
code="$(curl -s -o /tmp/wh.out -w '%{http_code}' -X POST \
  "${LK}/management/v1/warehouse" \
  -H 'Content-Type: application/json' \
  --data-binary @/create-warehouse.json)" || true
echo "warehouse HTTP ${code}"
case "${code}" in
  200|201|204) ;;
  400|409)
    if curl -sf "${LK}/management/v1/warehouse" | grep -q '"name"[[:space:]]*:[[:space:]]*"lake"'; then
      echo "warehouse lake already present"
      exit 0
    fi
    if grep -Eq 'Overlap|already|Conflict|Exists' /tmp/wh.out 2>/dev/null; then
      echo "warehouse create reported conflict; treating as ready"
      cat /tmp/wh.out
      exit 0
    fi
    echo "warehouse create failed:"; cat /tmp/wh.out; exit 1
    ;;
  *)
    if curl -sf "${LK}/management/v1/warehouse" | grep -q '"name"[[:space:]]*:[[:space:]]*"lake"'; then
      echo "warehouse lake already present"
      exit 0
    fi
    echo "warehouse create failed:"; cat /tmp/wh.out; exit 1
    ;;
esac

echo "Lakekeeper warehouse ready."

#!/usr/bin/env bash
set -euo pipefail

OS_URL="${OPENSEARCH_URL:-http://opensearch:9200}"
TEMPLATE_NAME="logs-oracle-log4plsql-template"
DATA_STREAMS="${OPENSEARCH_DATA_STREAMS:-logs-oracle.log4plsql-prod logs-oracle.log4plsql-uat}"

echo "[opensearch-init] Tworzenie/aktualizacja Index Template '${TEMPLATE_NAME}'..."
curl -fsS -X PUT "${OS_URL}/_index_template/${TEMPLATE_NAME}" \
  -H "Content-Type: application/json" \
  --data-binary @/init/index-template.json
echo ""

for DS in $DATA_STREAMS; do
  echo "[opensearch-init] Inicjalizacja Data Stream '${DS}'..."
  HTTP_CODE="$(curl -sS -o /tmp/ds_resp.json -w '%{http_code}' -X PUT "${OS_URL}/_data_stream/${DS}")"
  if [ "$HTTP_CODE" = "200" ]; then
    echo "[opensearch-init] Utworzono nowy Data Stream '${DS}'."
  elif grep -q "resource_already_exists_exception" /tmp/ds_resp.json 2>/dev/null; then
    echo "[opensearch-init] Data Stream '${DS}' już istnieje — pomijam."
  else
    echo "[opensearch-init] Błąd tworzenia Data Stream '${DS}' (HTTP ${HTTP_CODE}):" >&2
    cat /tmp/ds_resp.json >&2
    exit 1
  fi
done

echo "[opensearch-init] Weryfikacja Data Streamów:"
curl -fsS "${OS_URL}/_data_stream/logs-oracle.log4plsql-*?pretty"
echo ""

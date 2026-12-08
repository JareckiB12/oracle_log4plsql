#!/usr/bin/env bash
set -euo pipefail

OS_URL="${OPENSEARCH_URL:-http://opensearch:9200}"
TEMPLATE_NAME="logs-oracle-log4plsql-template"
DATA_STREAM_NAME="${OPENSEARCH_DATA_STREAM:-logs-oracle.log4plsql-lab}"

echo "[opensearch-init] Tworzenie/aktualizacja Index Template '${TEMPLATE_NAME}'..."
curl -fsS -X PUT "${OS_URL}/_index_template/${TEMPLATE_NAME}" \
  -H "Content-Type: application/json" \
  --data-binary @/init/index-template.json
echo ""

echo "[opensearch-init] Inicjalizacja Data Stream '${DATA_STREAM_NAME}'..."
HTTP_CODE="$(curl -sS -o /tmp/ds_resp.json -w '%{http_code}' -X PUT "${OS_URL}/_data_stream/${DATA_STREAM_NAME}")"
if [ "$HTTP_CODE" = "200" ]; then
  echo "[opensearch-init] Utworzono nowy Data Stream '${DATA_STREAM_NAME}'."
elif grep -q "resource_already_exists_exception" /tmp/ds_resp.json 2>/dev/null; then
  echo "[opensearch-init] Data Stream '${DATA_STREAM_NAME}' już istnieje — pomijam."
else
  echo "[opensearch-init] Błąd tworzenia Data Stream (HTTP ${HTTP_CODE}):" >&2
  cat /tmp/ds_resp.json >&2
  exit 1
fi

echo "[opensearch-init] Weryfikacja Data Stream:"
curl -fsS "${OS_URL}/_data_stream/${DATA_STREAM_NAME}?pretty"
echo ""

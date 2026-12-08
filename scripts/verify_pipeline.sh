#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

echo "=== 1. Oracle: stan tabeli LOG4PLSQL.TLOG ==="
docker compose exec -T oracle sqlplus -s / as sysdba <<'EOF' | sed '/^$/d'
SET PAGESIZE 50 LINESIZE 120 FEEDBACK OFF HEADING ON
ALTER SESSION SET CONTAINER = FREEPDB1;
SELECT COUNT(*) AS TOTAL_ROWS, MIN(ID) AS MIN_ID, MAX(ID) AS MAX_ID FROM LOG4PLSQL.TLOG;
SELECT lv.LCODE, COUNT(*) AS CNT
FROM LOG4PLSQL.TLOG t
JOIN LOG4PLSQL.TLOGLEVEL lv ON lv.LLEVEL = t.LLEVEL
GROUP BY lv.LCODE
ORDER BY CNT DESC;
EXIT;
EOF

echo ""
echo "=== 2. Logstash: ostatnio pobrane ID (:sql_last_value) ==="
docker compose exec -T logstash sh -c 'if [ -f /usr/share/logstash/state/.logstash_jdbc_last_run ]; then cat /usr/share/logstash/state/.logstash_jdbc_last_run; else echo "(brak pliku stanu — pierwszy cykl jeszcze nie zakończony)"; fi'

echo ""
echo "=== 3. Vector: pliki NDJSON w ./output ==="
for f in output/parsed-logs.ndjson output/errors.ndjson; do
  if [ -f "$f" ]; then
    echo "  $f : $(wc -l < "$f") zdarzeń"
  else
    echo "  $f : (jeszcze nie utworzony)"
  fi
done

echo ""
echo "=== 4. OpenSearch: status Data Stream (logs-oracle.log4plsql-lab) ==="
docker compose exec -T opensearch curl -sf "http://localhost:9200/_data_stream/logs-oracle.log4plsql-lab?pretty" || echo "Brak Data Stream logs-oracle.log4plsql-lab"

echo ""
echo "=== 5. OpenSearch: zindeksowane dokumenty w Data Stream ==="
docker compose exec -T opensearch curl -sf "http://localhost:9200/logs-oracle.log4plsql-lab/_count?pretty" || echo "Brak jeszcze dokumentów w logs-oracle.log4plsql-lab"

echo ""
echo "=== 6. OpenSearch: rozkład po log.level oraz parse_format ==="
docker compose exec -T opensearch curl -sf -X POST "http://localhost:9200/logs-oracle.log4plsql-lab/_search?pretty" \
  -H "Content-Type: application/json" \
  -d '{
    "size": 1,
    "sort": [{"@timestamp": {"order": "desc"}}],
    "aggs": {
      "by_level": { "terms": { "field": "log.level", "size": 10 } },
      "by_format": { "terms": { "field": "parse_format", "size": 10 } }
    }
  }' || true

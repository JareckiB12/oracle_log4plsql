#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

PDB_LIST=$(grep -oE '"pdb"[[:space:]]*:[[:space:]]*"[^"]+"' inventory/databases.json | sed -E 's/.*"([^"]+)"$/\1/')

echo "=== 1. Oracle: status 6 baz PDB i liczba rekordów w LOG4PLSQL.TLOG ==="
docker compose exec -T oracle sqlplus -s / as sysdba <<'EOF' | sed '/^$/d'
SET PAGESIZE 50 LINESIZE 120 FEEDBACK OFF HEADING ON
COLUMN NAME FORMAT A18
COLUMN OPEN_MODE FORMAT A12
SELECT NAME, OPEN_MODE FROM V$PDBS WHERE NAME NOT IN ('PDB$SEED', 'FREEPDB1') ORDER BY NAME;
EXIT;
EOF

echo ""
printf "  %-16s %10s %10s\n" "BAZA (PDB)" "WIERSZE" "MAX_ID"
printf "  %-16s %10s %10s\n" "----------------" "----------" "----------"
for PDB in $PDB_LIST; do
  ROW=$(docker compose exec -T oracle sqlplus -s / as sysdba <<EOF | tail -n 1
SET PAGESIZE 0 FEEDBACK OFF HEADING OFF VERIFY OFF ECHO OFF
ALTER SESSION SET CONTAINER = ${PDB};
SELECT COUNT(*) || ' ' || NVL(MAX(ID), 0) FROM LOG4PLSQL.TLOG;
EXIT;
EOF
)
  CNT=$(echo "$ROW" | awk '{print $1}')
  MAXID=$(echo "$ROW" | awk '{print $2}')
  printf "  %-16s %10s %10s\n" "$PDB" "${CNT:-N/A}" "${MAXID:-N/A}"
done

echo ""
echo "=== 2. Logstash Tier 1 (dedykowane pipeline'y): pliki stanu :sql_last_value ==="
docker compose exec -T logstash-tier1 sh -c 'for f in /usr/share/logstash/state/last_run_*.yml; do [ -f "$f" ] && printf "  %-34s -> %s\n" "$(basename "$f")" "$(tr "\n" " " < "$f")"; done'

echo ""
echo "=== 3. Logstash Tier 2 (wspólny pipeline): pliki stanu :sql_last_value ==="
docker compose exec -T logstash-tier2 sh -c 'for f in /usr/share/logstash/state/last_run_*.yml; do [ -f "$f" ] && printf "  %-34s -> %s\n" "$(basename "$f")" "$(tr "\n" " " < "$f")"; done'

echo ""
echo "=== 4. Vector: pliki NDJSON w ./output ==="
for f in output/parsed-logs.ndjson output/errors.ndjson; do
  if [ -f "$f" ]; then
    echo "  $f : $(wc -l < "$f") zdarzeń"
  else
    echo "  $f : (jeszcze nie utworzony)"
  fi
done

echo ""
echo "=== 5. OpenSearch: status Data Streamów (logs-oracle.log4plsql-*) ==="
docker compose exec -T opensearch curl -sf "http://localhost:9200/_data_stream/logs-oracle.log4plsql-*?pretty" || echo "Brak Data Streamów"

echo ""
echo "=== 6. OpenSearch: rozkład po bazie (oracle.source_db), kolektorze (logstash) i Data Streamie ==="
docker compose exec -T opensearch curl -sf -X POST "http://localhost:9200/logs-oracle.log4plsql-*/_search?pretty" \
  -H "Content-Type: application/json" \
  -d '{
    "size": 1,
    "sort": [{"@timestamp": {"order": "desc"}}],
    "aggs": {
      "by_source_db": { "terms": { "field": "oracle.source_db", "size": 20 } },
      "by_collector": { "terms": { "field": "pipeline.collector_instance", "size": 10 } },
      "by_env": { "terms": { "field": "oracle.env", "size": 10 } },
      "by_level": { "terms": { "field": "log.level", "size": 10 } }
    }
  }' || true

#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

PDB_LIST=$(grep -oE '"pdb"[[:space:]]*:[[:space:]]*"[^"]+"' inventory/databases.json | sed -E 's/.*"([^"]+)"$/\1/')

echo "=== 1. Oracle: status 8 baz PDB i liczba rekordów w LOG4PLSQL.TLOG ==="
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
echo "=== 2. Stan aktywnych kolektorów (Java Poller + Logstash Tier 1/2) ==="
if docker ps --format '{{.Names}}' | grep -q '^loglab-java-poller$'; then
  echo "  [java-poller] /status:"
  docker exec loglab-java-poller wget -qO- http://127.0.0.1:8081/status | head -n 35
fi
if docker ps --format '{{.Names}}' | grep -q '^loglab-logstash-tier1$'; then
  echo "  [logstash-tier1] pliki stanu:"
  docker exec loglab-logstash-tier1 sh -c 'for f in /usr/share/logstash/state/last_run_*.yml; do [ -f "$f" ] && printf "    %-34s -> %s\n" "$(basename "$f")" "$(tr "\n" " " < "$f")"; done'
fi
if docker ps --format '{{.Names}}' | grep -q '^loglab-logstash-tier2$'; then
  echo "  [logstash-tier2] pliki stanu:"
  docker exec loglab-logstash-tier2 sh -c 'for f in /usr/share/logstash/state/last_run_*.yml; do [ -f "$f" ] && printf "    %-34s -> %s\n" "$(basename "$f")" "$(tr "\n" " " < "$f")"; done'
fi

echo ""
echo "=== 3. OpenSearch: Data Streamy i rozkład po bazie, kolektorze oraz węźle Vectora (HAProxy) ==="
docker compose exec -T opensearch curl -sf -X POST "http://localhost:9200/logs-oracle.log4plsql-*/_search?pretty" \
  -H "Content-Type: application/json" \
  -d '{
    "size": 0,
    "aggs": {
      "by_source_db": { "terms": { "field": "oracle.source_db", "size": 20 } },
      "by_collector": { "terms": { "field": "pipeline.collector_instance", "size": 10 } },
      "by_vector_node": { "terms": { "field": "pipeline.aggregator_node", "size": 10 } },
      "by_env": { "terms": { "field": "oracle.env", "size": 10 } }
    }
  }' || true

echo ""
echo "=== 4. Prometheus: status celów scrapowania ==="
docker exec loglab-prometheus wget -qO- 'http://127.0.0.1:9090/api/v1/targets' \
  | grep -oE '"job":"[^"]+"|"health":"[^"]+"' | paste - - | sort | uniq -c || true

echo ""
echo "=== 5. Zużycie pamięci kontenerów (Java Poller vs Logstash!) ==="
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}" \
  $(docker ps --format '{{.Names}}' | grep '^loglab-' | sort) || true

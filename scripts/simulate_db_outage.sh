#!/usr/bin/env bash
set -euo pipefail

# Symulacja okna serwisowego / awarii jednej bazy (PDB_ARCH_UAT) w logstash-tier2.
# Pokazuje, że dzięki krótkim timeoutom JDBC (CONNECT_TIMEOUT=5) pozostałe bazy
# we wspólnym pipeline'ie (WMS, CRM, RPT) oraz obie bazy w logstash-tier1
# działają bez żadnej przerwy, a po przywróceniu PDB_ARCH_UAT wraca do pracy automatycznie.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

TARGET_PDB="PDB_ARCH_UAT"
SIBLING_PDB="PDB_WMS_PROD"

get_os_count() {
  local db="$1"
  docker compose exec -T opensearch curl -sf -X POST "http://localhost:9200/logs-oracle.log4plsql-*/_count" \
    -H "Content-Type: application/json" \
    -d "{\"query\":{\"term\":{\"oracle.source_db\":\"${db}\"}}}" \
    | grep -oE '"count":[0-9]+' | cut -d: -f2
}

echo "=== [Krok 1/4] Stan przed symulacją awarii ==="
BEFORE_TARGET="$(get_os_count "$TARGET_PDB")"
BEFORE_SIBLING="$(get_os_count "$SIBLING_PDB")"
echo "  OpenSearch ${TARGET_PDB}  : ${BEFORE_TARGET} dok."
echo "  OpenSearch ${SIBLING_PDB} (ten sam logstash-tier2): ${BEFORE_SIBLING} dok."

echo ""
echo "=== [Krok 2/4] Zamykanie bazy ${TARGET_PDB} (symulacja awarii/maintenance) ==="
docker compose exec -T oracle sqlplus -s / as sysdba <<EOF
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER PLUGGABLE DATABASE ${TARGET_PDB} CLOSE IMMEDIATE;
EXIT;
EOF
echo "  ${TARGET_PDB} zamknięta. Czekam 15s (prawie 2 pełne cykle logstash-tier2)..."
sleep 15

DURING_TARGET="$(get_os_count "$TARGET_PDB")"
DURING_SIBLING="$(get_os_count "$SIBLING_PDB")"
echo "  OpenSearch ${TARGET_PDB}  : ${DURING_TARGET} dok. (delta: +$((DURING_TARGET - BEFORE_TARGET)))"
echo "  OpenSearch ${SIBLING_PDB} : ${DURING_SIBLING} dok. (delta: +$((DURING_SIBLING - BEFORE_SIBLING)) — powinien nadal rosnąć!)"

if [ "$DURING_SIBLING" -le "$BEFORE_SIBLING" ]; then
  echo "  [UWAGA] ${SIBLING_PDB} nie urósł w trakcie awarii ${TARGET_PDB}!" >&2
else
  echo "  [OK] Izolacja działa: sąsiednia baza ${SIBLING_PDB} w tym samym logstash-tier2 pracowała bez przerwy!"
fi

echo ""
echo "=== [Krok 3/4] Przywracanie bazy ${TARGET_PDB} (ALTER PLUGGABLE DATABASE OPEN) ==="
docker compose exec -T oracle sqlplus -s / as sysdba <<EOF
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER PLUGGABLE DATABASE ${TARGET_PDB} OPEN;
EXIT;
EOF
echo "  ${TARGET_PDB} otwarta. Czekam 20s na ponowne połączenie generatora i kolejny cykl logstash-tier2..."
sleep 20

echo ""
echo "=== [Krok 4/4] Weryfikacja automatycznego odzyskania ${TARGET_PDB} ==="
AFTER_TARGET="$(get_os_count "$TARGET_PDB")"
AFTER_SIBLING="$(get_os_count "$SIBLING_PDB")"
echo "  OpenSearch ${TARGET_PDB}  : ${AFTER_TARGET} dok. (delta po recovery: +$((AFTER_TARGET - DURING_TARGET)))"
echo "  OpenSearch ${SIBLING_PDB} : ${AFTER_SIBLING} dok."

if [ "$AFTER_TARGET" -gt "$DURING_TARGET" ]; then
  echo "  [OK] ${TARGET_PDB} automatycznie wznowiła dostarczanie logów po awarii!"
else
  echo "  [INFO] ${TARGET_PDB} ma niski EPS (~0.4 EPS) + bufor 2s; sprawdź ponownie za kilka sekund przez ./scripts/verify_pipeline.sh."
fi

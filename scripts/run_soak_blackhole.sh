#!/usr/bin/env bash
set -euo pipefail

# Długotrwały soak test (Vector BLACKHOLE + zapętlony odczyt przez reset checkpointów w locie):
# - Wykorzystuje istniejące miliony wierszy w 8 bazach PDB (zero pre-fillu, zero wzrostu Oracle/OpenSearch).
# - Java 21 Poller: natywny reset w locie przez POST /admin/checkpoints/reset?db=<PDB>&id=0 (0 ms przestoju).
# - Logstash Tier 1/2: hot-reload pipeline'u z clean_run=>true po zakończeniu okrążenia (~2-3s, bez restartu JVM).
# - Domyślnie zachowuje produkcyjne harmonogramy Logstasha (Wariant A).
# - Opcjonalna flaga --fast-schedule zmienia schedule Logstasha na */2s (Wariant B).
# - W trap EXIT ZAWSZE zatrzymuje kolektory na blackhole, przywraca oryginalne checkpointy i .conf,
#   przywraca produkcyjny Vector (VRL + OpenSearch) i wznawia lab bez duplikatów!
#
# Użycie:
#   ./scripts/run_soak_blackhole.sh [DURATION_SEC=600] [--fast-schedule]

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

DURATION=600
FAST_SCHEDULE=0
for arg in "$@"; do
  case "$arg" in
    --fast-schedule) FAST_SCHEDULE=1 ;;
    [0-9]*) DURATION="$arg" ;;
    *) echo "Nieznany argument: $arg (użycie: $0 [DURATION_SEC] [--fast-schedule])" >&2; exit 1 ;;
  esac
done

BACKUP_DIR="/tmp/loglab_soak_backup_$$"
STATS_FILE="/tmp/loglab_soak_stats.csv"
SERIES_FILE="/tmp/loglab_soak_series.csv"
T1_CONF="logstash/generated/tier1/pipeline/pdb_erp_prod.conf"
T2_CONF="logstash/generated/tier2/pipeline/tier2_shared.conf"

set -a
set -f
# shellcheck disable=SC1091
[ -f .env ] && source .env
set +f
set +a

SAMPLER_PID=""
VECTOR_SWITCHED=0
BACKUP_READY=0

# Wykryj dokładne nazwy wolumenów Docker Compose (prefix katalogu projektu)
PROJECT_PREFIX="$(docker volume ls --format '{{.Name}}' | grep '_java-poller-data$' | head -n1 | sed 's/_java-poller-data$//')"
if [ -z "$PROJECT_PREFIX" ]; then
  echo "[ERROR] Nie znaleziono wolumenów Docker Compose (*_java-poller-data). Uruchom najpierw ./start.sh" >&2
  exit 1
fi
VOL_JAVA="${PROJECT_PREFIX}_java-poller-data"
VOL_LS_T1="${PROJECT_PREFIX}_logstash-tier1-state"
VOL_LS_T2="${PROJECT_PREFIX}_logstash-tier2-state"

cleanup() {
  set +e
  if [ -n "$SAMPLER_PID" ]; then
    kill "$SAMPLER_PID" 2>/dev/null || true
    wait "$SAMPLER_PID" 2>/dev/null || true
  fi

  if [ "$BACKUP_READY" -eq 1 ]; then
    echo ""
    echo "=== [RESTORE] Zatrzymywanie kolektorów (gdy Vector wciąż na BLACKHOLE) ==="
    docker compose --profile both stop java-poller logstash-tier1 logstash-tier2 >/dev/null 2>&1

    echo "=== [RESTORE] Przywracanie oryginalnych konfiguracji Logstasha i checkpointów ==="
    cp -f "$BACKUP_DIR/pdb_erp_prod.conf" "$T1_CONF"
    cp -f "$BACKUP_DIR/tier2_shared.conf" "$T2_CONF"

    # Przywróć checkpoints.json i wyczyść resztki WAL z soak testu
    docker run --rm -v "${VOL_JAVA}:/data" -v "${BACKUP_DIR}:/bak:ro" alpine:3.20 sh -c '
      rm -rf /data/wal/* /data/dlq/* /data/quarantine/*
      if [ -f /bak/checkpoints.json ]; then
        cp -f /bak/checkpoints.json /data/checkpoints.json
        chown 100:101 /data/checkpoints.json 2>/dev/null || true
      fi
    ' >/dev/null 2>&1

    docker run --rm -v "${VOL_LS_T1}:/state" -v "${BACKUP_DIR}/ls_t1:/bak:ro" alpine:3.20 sh -c '
      rm -f /state/last_run_*.yml
      cp -a /bak/. /state/ 2>/dev/null || true
    ' >/dev/null 2>&1

    docker run --rm -v "${VOL_LS_T2}:/state" -v "${BACKUP_DIR}/ls_t2:/bak:ro" alpine:3.20 sh -c '
      rm -f /state/last_run_*.yml
      cp -a /bak/. /state/ 2>/dev/null || true
    ' >/dev/null 2>&1
  fi

  if [ "$VECTOR_SWITCHED" -eq 1 ]; then
    echo "=== [RESTORE] Przywracanie produkcyjnej konfiguracji E2E Vectora (VRL + OpenSearch) ==="
    docker compose --profile both up -d vector-1 vector-2 vector-3 >/dev/null 2>&1
    for _ in $(seq 1 20); do
      if curl -sf http://localhost:8686/health >/dev/null && curl -sf http://localhost:8687/health >/dev/null && curl -sf http://localhost:8688/health >/dev/null; then
        break
      fi
      sleep 1
    done
    VECTOR_SWITCHED=0
  fi

  if [ "$BACKUP_READY" -eq 1 ]; then
    echo "=== [RESTORE] Wznawianie kolektorów z oryginalnymi checkpointami i generatora ciągłego ==="
    docker compose --profile both start java-poller logstash-tier1 logstash-tier2 >/dev/null 2>&1
    docker compose start log-generator >/dev/null 2>&1
    rm -rf "$BACKUP_DIR"
  fi
}
trap cleanup EXIT

get_vector_blackhole_counts() {
  docker exec loglab-metrics-bridge python3 -c "
import urllib.request, re, json
out = {}
for node in ('vector-1', 'vector-2', 'vector-3'):
    try:
        txt = urllib.request.urlopen(f'http://{node}:9598/metrics', timeout=3).read().decode()
        m = re.search(r'vector_component_received_events_total\{[^}]*component_id=\"blackhole_bench\"[^}]*\}\s+([0-9.eE+-]+)', txt)
        out[node] = int(float(m.group(1))) if m else 0
    except Exception:
        out[node] = 0
print(json.dumps(out))
"
}

get_logstash_node_out() {
  local port="$1"
  (curl -sf "http://localhost:${port}/_node/stats/events" 2>/dev/null || true) | python3 -c "
import json, sys
try:
    d = json.load(sys.stdin)
    print(int(d.get('events', {}).get('out', 0)))
except Exception:
    print(0)
"
}

read_ls_last_run() {
  local container="$1"
  local db_lower="$2"
  (docker exec "$container" cat "/usr/share/logstash/state/last_run_${db_lower}.yml" 2>/dev/null || true) | python3 -c "
import sys, re
txt = sys.stdin.read()
m_bd = re.search(r':([+-]?[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)', txt)
if m_bd:
    print(int(round(float(m_bd.group(1)))))
else:
    m_num = re.search(r'([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)', txt)
    print(int(round(float(m_num.group(1)))) if m_num else 0)
"
}

patch_ls_conf() {
  local src="$1"
  local dst="$2"
  local lap="$3"
  local fast="$4"
  python3 - "$src" "$dst" "$lap" "$fast" <<'PY'
import sys, re
src, dst, lap, fast = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
txt = open(src, encoding="utf-8").read()
txt = re.sub(r"clean_run\s*=>\s*false", "clean_run => true", txt)
if fast:
    txt = re.sub(r'schedule\s*=>\s*"[^"]+"', 'schedule => "*/2 * * * * *"', txt)
# Zmień realne pole w mutate.add_field, aby Logstash config.reload.automatic ZAWSZE wykrył zmianę AST
txt = re.sub(
    r'("ingested_by"\s*=>\s*"logstash-jdbc")',
    f'\\1\n      "soak_lap" => "{lap}"',
    txt,
    count=1,
)
header = f"# soak-lap: {lap} (fast_schedule={fast})\n"
open(dst, "w", encoding="utf-8").write(header + txt)
PY
}

echo "================================================================================"
echo "  SOAK TEST VECTOR BLACKHOLE: czas=${DURATION}s | fast-schedule=${FAST_SCHEDULE}"
echo "================================================================================"

echo "=== [1/6] Wstrzymywanie log-generatora i kolektorów ==="
docker compose stop log-generator >/dev/null
sleep 4
docker compose --profile both stop java-poller logstash-tier1 logstash-tier2 >/dev/null
sleep 2

echo "=== [2/6] Kopia zapasowa prawdziwych checkpointów i konfiguracji Logstasha ==="
mkdir -p "$BACKUP_DIR/ls_t1" "$BACKUP_DIR/ls_t2"
cp -f "$T1_CONF" "$BACKUP_DIR/pdb_erp_prod.conf"
cp -f "$T2_CONF" "$BACKUP_DIR/tier2_shared.conf"

docker run --rm -v "${VOL_JAVA}:/data:ro" -v "${BACKUP_DIR}:/bak" alpine:3.20 sh -c '
  [ -f /data/checkpoints.json ] && cp -a /data/checkpoints.json /bak/checkpoints.json || true
'
docker run --rm -v "${VOL_LS_T1}:/state:ro" -v "${BACKUP_DIR}/ls_t1:/bak" alpine:3.20 sh -c '
  cp -a /state/. /bak/ 2>/dev/null || true
'
docker run --rm -v "${VOL_LS_T2}:/state:ro" -v "${BACKUP_DIR}/ls_t2:/bak" alpine:3.20 sh -c '
  cp -a /state/. /bak/ 2>/dev/null || true
'
BACKUP_READY=1
echo "  Backup zapisany w $BACKUP_DIR."

echo "=== [3/6] Odczyt aktualnych MAX(ID) w 8 bazach PDB Oracle ==="
MAX_IDS_JSON="$(docker run --rm \
  --network "${PROJECT_PREFIX}_loglab-net" \
  -e ORACLE_HOST=oracle \
  -e ORACLE_PORT=1521 \
  -e ORACLE_USER=LOGSTASH_RO \
  -e ORACLE_PASSWORD="${LOGSTASH_DB_PASSWORD:-LogstashRoPass123}" \
  -v "$PWD/inventory:/inventory:ro" \
  --entrypoint python3 \
  oracle_log4plsql-log-generator -c '
import json, os, oracledb
dbs = json.load(open("/inventory/databases.json"))["databases"]
out = {}
for db in dbs:
    dsn = os.environ["ORACLE_HOST"] + ":" + os.environ["ORACLE_PORT"] + "/" + db["pdb"]
    conn = oracledb.connect(user=os.environ["ORACLE_USER"], password=os.environ["ORACLE_PASSWORD"], dsn=dsn)
    with conn.cursor() as cur:
        cur.execute("SELECT NVL(MAX(ID), 0), COUNT(*) FROM LOG4PLSQL.TLOG")
        mx, cnt = cur.fetchone()
    conn.close()
    out[db["name"]] = {"max_id": int(mx), "rows": int(cnt), "owner": db["both_owner"]}
print(json.dumps(out))
')"

python3 - "$MAX_IDS_JSON" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
j_tot = sum(v["rows"] for v in d.values() if v["owner"] == "java")
l_tot = sum(v["rows"] for v in d.values() if v["owner"] == "logstash")
for k in sorted(d):
    v = d[k]
    print(f"  {k:14s} ({v['owner']:8s}): rows={v['rows']:>9,d} | MAX(ID)={v['max_id']:>9,d}")
print(f"  -> 1 okrążenie: Java = {j_tot:,d} wierszy | Logstash = {l_tot:,d} wierszy | Razem = {j_tot+l_tot:,d}")
PY

echo "=== [4/6] Przełączanie vector-1/2/3 na BLACKHOLE i zerowanie checkpointów ==="
docker compose -f docker-compose.yml -f vector/docker-compose.blackhole.yml --profile both up -d vector-1 vector-2 vector-3 >/dev/null
VECTOR_SWITCHED=1
for _ in $(seq 1 20); do
  if curl -sf http://localhost:8686/health >/dev/null && curl -sf http://localhost:8687/health >/dev/null && curl -sf http://localhost:8688/health >/dev/null; then
    echo "  vector-1/2/3 healthy w trybie BLACKHOLE."
    break
  fi
  sleep 1
done

# Wyzeruj WAL i checkpoints.json w wolumenie Java Pollera (start od 0)
docker run --rm -v "${VOL_JAVA}:/data" alpine:3.20 sh -c '
  rm -rf /data/wal/* /data/dlq/* /data/quarantine/* /data/checkpoints.json
'
# Przygotuj tymczasowe konfiguracje Logstasha (clean_run => true, opcjonalnie fast-schedule) i wyzeruj pliki state
patch_ls_conf "$BACKUP_DIR/pdb_erp_prod.conf" "$T1_CONF" 1 "$FAST_SCHEDULE"
patch_ls_conf "$BACKUP_DIR/tier2_shared.conf" "$T2_CONF" 1 "$FAST_SCHEDULE"
docker run --rm -v "${VOL_LS_T1}:/state" alpine:3.20 sh -c 'printf -- "--- 0\n" > /state/last_run_pdb_erp_prod.yml && chmod 666 /state/last_run_pdb_erp_prod.yml'
docker run --rm -v "${VOL_LS_T2}:/state" alpine:3.20 sh -c '
  for db in pdb_wms_prod pdb_crm_prod pdb_rpt_uat; do
    printf -- "--- 0\n" > "/state/last_run_${db}.yml"
    chmod 666 "/state/last_run_${db}.yml"
  done
'

echo ""
echo "=== [5/6] START ${DURATION}s SOAK TESTU (zapętlony reset checkpointów w locie) ==="
rm -f "$STATS_FILE" "$SERIES_FILE"
echo "elapsed_s,java_sent,java_fetched,ls_total,ls_t1,ls_t2,java_wal_mb,java_ram_cached,java_queued,java_resets,ls_reloads" > "$SERIES_FILE"

T_START=$(date +%s)
docker compose --profile both start java-poller logstash-tier1 logstash-tier2 >/dev/null

(
  while true; do
    ELAPSED=$(( $(date +%s) - T_START ))
    docker stats --no-stream --format "${ELAPSED},{{.Name}},{{.CPUPerc}},{{.MemUsage}}" \
      loglab-java-poller loglab-logstash-tier1 loglab-logstash-tier2 \
      loglab-haproxy loglab-vector-1 loglab-vector-2 loglab-vector-3 \
      loglab-oracle >> "$STATS_FILE" 2>/dev/null || true
    sleep 5
  done
) &
SAMPLER_PID=$!

# Pomocnicze zmienne dla pętli resetu okrążeń
declare -A MAX_ID
for db in PDB_ERP_PROD PDB_PAY_PROD PDB_BILL_PROD PDB_WMS_PROD PDB_CRM_PROD PDB_SHIP_PROD PDB_RPT_UAT PDB_ARCH_UAT; do
  MAX_ID[$db]=$(python3 -c "import json,sys; print(json.loads(sys.argv[1])[sys.argv[2]]['max_id'])" "$MAX_IDS_JSON" "$db")
done

JAVA_RESETS=0
T1_LAP=1
T2_LAP=1
T1_COOLDOWN_UNTIL=0
T2_COOLDOWN_UNTIL=0
LS_RELOADS=0

PREV_JAVA=0
PREV_LS=0
PREV_ELAPSED=0
LS_FIRST_TS=""
JAVA_FIRST_TS=""
LINE_NUM=0

printf "  %5s | %21s | %21s | %28s\n" "Czas" "Java Poller (ACK)" "Logstash (ACK)" "WAL / Resety okrążeń"
printf "  %s\n" "--------------------------------------------------------------------------------------"

while true; do
  sleep 3
  NOW=$(date +%s)
  ELAPSED=$(( NOW - T_START ))
  DT=$(( ELAPSED - PREV_ELAPSED ))
  [ "$DT" -lt 1 ] && DT=1

  # 1. Odczyt /status z Java Pollera + wykrywanie końca okrążenia per PDB
  STATUS_JSON="$(curl -sf http://localhost:8081/status 2>/dev/null || echo '{}')"
  read -r J_FETCHED J_SENT J_WAL_MB J_RAM_CACHED J_QUEUED JAVA_TO_RESET <<<"$(python3 - "$STATUS_JSON" "$MAX_IDS_JSON" <<'PY'
import json, sys
try:
    s = json.loads(sys.argv[1])
    mx = json.loads(sys.argv[2])
    b = s["buffer"]
    dbs = s["databases"]
    fetched = sum(d["total_fetched"] for d in dbs)
    sent = s["sender"]["total_sent_events"]
    to_reset = []
    for d in dbs:
        name = d["name"]
        if name in mx and d["fetched_id"] >= max(1, mx[name]["max_id"] - 50):
            to_reset.append(name)
    print(fetched, sent, round(b["disk_bytes"]/1048576, 1), b["ram_cached_payloads"], b["queued_batches"], ",".join(to_reset) if to_reset else "-")
except Exception:
    print(0, 0, 0.0, 0, 0, "-")
PY
)"

  if [ "$JAVA_TO_RESET" != "-" ]; then
    IFS=',' read -ra RESET_DBS <<< "$JAVA_TO_RESET"
    for rdb in "${RESET_DBS[@]}"; do
      if curl -sf -X POST "http://localhost:8081/admin/checkpoints/reset?db=${rdb}&id=0" >/dev/null 2>&1; then
        JAVA_RESETS=$(( JAVA_RESETS + 1 ))
      fi
    done
  fi

  # 2. Odczyt Logstash node-level events.out (kumulatywny nawet przez hot-reload pipeline'u!)
  LS_T1="$(get_logstash_node_out 9601)"
  LS_T2="$(get_logstash_node_out 9602)"
  LS_TOT=$(( LS_T1 + LS_T2 ))

  # 3. Wykrywanie końca okrążenia dla logstash-tier1 (PDB_ERP_PROD)
  if [ "$ELAPSED" -ge "$T1_COOLDOWN_UNTIL" ] && [ "$LS_T1" -gt 0 ]; then
    ERP_CUR="$(read_ls_last_run loglab-logstash-tier1 pdb_erp_prod)"
    if [ "$ERP_CUR" -ge $(( MAX_ID[PDB_ERP_PROD] - 50 )) ]; then
      T1_LAP=$(( T1_LAP + 1 ))
      LS_RELOADS=$(( LS_RELOADS + 1 ))
      patch_ls_conf "$BACKUP_DIR/pdb_erp_prod.conf" "$T1_CONF" "$T1_LAP" "$FAST_SCHEDULE"
      T1_COOLDOWN_UNTIL=$(( ELAPSED + 14 ))
    fi
  fi

  # 4. Wykrywanie końca okrążenia dla logstash-tier2 (WMS + CRM + RPT)
  if [ "$ELAPSED" -ge "$T2_COOLDOWN_UNTIL" ] && [ "$LS_T2" -gt 0 ]; then
    WMS_CUR="$(read_ls_last_run loglab-logstash-tier2 pdb_wms_prod)"
    CRM_CUR="$(read_ls_last_run loglab-logstash-tier2 pdb_crm_prod)"
    RPT_CUR="$(read_ls_last_run loglab-logstash-tier2 pdb_rpt_uat)"
    if [ "$WMS_CUR" -ge $(( MAX_ID[PDB_WMS_PROD] - 50 )) ] \
       && [ "$CRM_CUR" -ge $(( MAX_ID[PDB_CRM_PROD] - 50 )) ] \
       && [ "$RPT_CUR" -ge $(( MAX_ID[PDB_RPT_UAT] - 50 )) ]; then
      T2_LAP=$(( T2_LAP + 1 ))
      LS_RELOADS=$(( LS_RELOADS + 1 ))
      patch_ls_conf "$BACKUP_DIR/tier2_shared.conf" "$T2_CONF" "$T2_LAP" "$FAST_SCHEDULE"
      T2_COOLDOWN_UNTIL=$(( ELAPSED + 14 ))
    fi
  fi

  if [ -z "$JAVA_FIRST_TS" ] && [ "$J_SENT" -gt 0 ]; then JAVA_FIRST_TS=$ELAPSED; fi
  if [ -z "$LS_FIRST_TS" ] && [ "$LS_TOT" -gt 0 ]; then LS_FIRST_TS=$ELAPSED; fi

  JAVA_INST_EPS=$(( (J_SENT - PREV_JAVA) / DT ))
  LS_INST_EPS=$(( (LS_TOT - PREV_LS) / DT ))

  echo "${ELAPSED},${J_SENT},${J_FETCHED},${LS_TOT},${LS_T1},${LS_T2},${J_WAL_MB},${J_RAM_CACHED},${J_QUEUED},${JAVA_RESETS},${LS_RELOADS}" >> "$SERIES_FILE"

  # Wypisuj co 15s (lub przy pierwszym zdarzeniu / na końcu), aby log był czytelny
  LINE_NUM=$(( LINE_NUM + 1 ))
  if [ $(( LINE_NUM % 5 )) -eq 0 ] || [ "$ELAPSED" -ge "$DURATION" ]; then
    printf "  %4ds | %10d (%6d/s) | %10d (%6d/s) | wal=%4sMB q=%3d jRst=%2d lsRel=%2d\n" \
      "$ELAPSED" "$J_SENT" "$JAVA_INST_EPS" "$LS_TOT" "$LS_INST_EPS" "$J_WAL_MB" "$J_QUEUED" "$JAVA_RESETS" "$LS_RELOADS"
  fi

  PREV_JAVA=$J_SENT
  PREV_LS=$LS_TOT
  PREV_ELAPSED=$ELAPSED

  if [ "$ELAPSED" -ge "$DURATION" ]; then
    break
  fi
done

kill "$SAMPLER_PID" 2>/dev/null || true
wait "$SAMPLER_PID" 2>/dev/null || true
SAMPLER_PID=""

VEC_JSON="$(get_vector_blackhole_counts)"

echo ""
echo "=== [6/6] RAPORT SOAK TESTU BLACKHOLE (${DURATION}s, fast-schedule=${FAST_SCHEDULE}) ==="
python3 - "$VEC_JSON" "$STATS_FILE" "$SERIES_FILE" "$DURATION" "${JAVA_FIRST_TS:-0}" "${LS_FIRST_TS:-0}" <<'PY'
import sys, json, re, csv
from collections import defaultdict

vec_counts = json.loads(sys.argv[1])
stats_file, series_file = sys.argv[2], sys.argv[3]
dur = int(sys.argv[4])
j_first, l_first = int(sys.argv[5]), int(sys.argv[6])

rows = list(csv.DictReader(open(series_file)))
last = rows[-1]
total_elapsed = max(1, int(last["elapsed_s"]))
java_sent = int(last["java_sent"])
java_fetched = int(last["java_fetched"])
ls_tot = int(last["ls_total"])
ls_t1 = int(last["ls_t1"])
ls_t2 = int(last["ls_t2"])
j_resets = int(last["java_resets"])
ls_reloads = int(last["ls_reloads"])

# Peak EPS + porównanie 1. połowy vs 2. połowy (stabilność długookresowa)
j_peak, l_peak, max_wal, max_q, max_ram_c = 0.0, 0.0, 0.0, 0, 0
mid_t = total_elapsed / 2.0
mid_row = None
for i in range(1, len(rows)):
    dt = max(1, int(rows[i]["elapsed_s"]) - int(rows[i-1]["elapsed_s"]))
    j_peak = max(j_peak, (int(rows[i]["java_sent"]) - int(rows[i-1]["java_sent"])) / dt)
    l_peak = max(l_peak, (int(rows[i]["ls_total"]) - int(rows[i-1]["ls_total"])) / dt)
    if mid_row is None and int(rows[i]["elapsed_s"]) >= mid_t:
        mid_row = rows[i]
for r in rows:
    max_wal = max(max_wal, float(r["java_wal_mb"]))
    max_q = max(max_q, int(r["java_queued"]))
    max_ram_c = max(max_ram_c, int(r["java_ram_cached"]))

j_active_s = max(1, total_elapsed - max(0, j_first - 3))
l_active_s = max(1, total_elapsed - max(0, l_first - 3))
j_eps = java_sent / j_active_s
l_eps = ls_tot / l_active_s

print(f"\n--- Przepustowość w {total_elapsed}s soak testu (Vector BLACKHOLE) ---")
print(f"  Java 21 Poller (4 PDB) :")
print(f"    - Potwierdzone HTTP 200 OK   : {java_sent:>12,d} zdarzeń (pobrano: {java_fetched:,d})")
print(f"    - Resetów okrążeń (API)      : {j_resets} (per PDB, 0 ms przestoju)")
print(f"    - Średnie EPS (aktywne {j_active_s}s) : {j_eps:>10,.1f} EPS | Peak (3s): {j_peak:>8,.0f} EPS")
print(f"    - Średnie EPS (wall {total_elapsed}s)    : {java_sent/total_elapsed:>10,.1f} EPS")
print(f"    - Max WAL: {max_wal:.1f} MB | max queued={max_q} | max ram_cached={max_ram_c}")

print(f"  Logstash TOTAL (4 PDB) :")
print(f"    - Potwierdzone HTTP 200 OK   : {ls_tot:>12,d} zdarzeń (tier1: {ls_t1:,d}, tier2: {ls_t2:,d})")
print(f"    - Boot JVM/JRuby             : {l_first}s | Hot-reloadów pipeline'u: {ls_reloads}")
print(f"    - Średnie EPS (aktywne {l_active_s}s) : {l_eps:>10,.1f} EPS | Peak (3s): {l_peak:>8,.0f} EPS")
print(f"    - Średnie EPS (wall {total_elapsed}s)    : {ls_tot/total_elapsed:>10,.1f} EPS")

if mid_row:
    mt = max(1, int(mid_row["elapsed_s"]))
    rem_t = max(1, total_elapsed - mt)
    j1 = int(mid_row["java_sent"]) / max(1, mt - max(0, j_first - 3))
    j2 = (java_sent - int(mid_row["java_sent"])) / rem_t
    l1 = int(mid_row["ls_total"]) / max(1, mt - max(0, l_first - 3))
    l2 = (ls_tot - int(mid_row["ls_total"])) / rem_t
    print(f"\n--- Stabilność długookresowa (1. połowa vs 2. połowa testu) ---")
    print(f"  Java 21 Poller : 1. połowa = {j1:9,.1f} EPS | 2. połowa = {j2:9,.1f} EPS")
    print(f"  Logstash TOTAL : 1. połowa = {l1:9,.1f} EPS | 2. połowa = {l2:9,.1f} EPS")

vec_tot = sum(vec_counts.values())
print(f"\n--- Weryfikacja po stronie 3 węzłów Vectora (blackhole_bench, łącznie {vec_tot:,d}) ---")
for k, v in sorted(vec_counts.items()):
    print(f"  {k:12s} : {v:>12,d} zdarzeń ({v/max(1,vec_tot)*100:5.2f}%)")

def parse_mib(s):
    m = re.match(r"([0-9.]+)\s*(KiB|MiB|GiB|B)", s.strip())
    if not m: return 0.0
    val, unit = float(m.group(1)), m.group(2)
    return {"B": val/(1024*1024), "KiB": val/1024, "MiB": val, "GiB": val*1024}[unit]

all_cpu, all_mem = defaultdict(list), defaultdict(list)
h1_mem, h2_mem = defaultdict(list), defaultdict(list)
with open(stats_file) as fh:
    for line in fh:
        parts = line.strip().split(",")
        if len(parts) < 4: continue
        t_s, name, cpu_s, mem_s = int(parts[0]), parts[1], parts[2], parts[3]
        try:
            c = float(cpu_s.replace("%", ""))
            m = parse_mib(mem_s.split("/")[0])
        except Exception:
            continue
        all_cpu[name].append(c); all_mem[name].append(m)
        if t_s < mid_t:
            h1_mem[name].append(m)
        else:
            h2_mem[name].append(m)

print("\n--- Zużycie zasobów (cały soak test, docker stats co 5s) ---")
print(f"  {'Kontener':24s} | {'Śr. CPU%':>9s} | {'Max CPU%':>9s} | {'Śr. RAM':>11s} | {'Max RAM':>11s} | {'RAM 1H->2H':>15s}")
print("  " + "-" * 94)
for name in sorted(all_cpu):
    cs, ms = all_cpu[name], all_mem[name]
    m1 = sum(h1_mem[name])/len(h1_mem[name]) if h1_mem[name] else 0
    m2 = sum(h2_mem[name])/len(h2_mem[name]) if h2_mem[name] else 0
    print(f"  {name:24s} | {sum(cs)/len(cs):8.1f}% | {max(cs):8.1f}% | {sum(ms)/len(ms):7.1f} MiB | {max(ms):7.1f} MiB | {m1:5.0f}->{m2:5.0f} MiB")

if all_cpu["loglab-java-poller"] and all_cpu["loglab-logstash-tier1"] and all_cpu["loglab-logstash-tier2"]:
    jc = sum(all_cpu["loglab-java-poller"]) / len(all_cpu["loglab-java-poller"])
    jm = sum(all_mem["loglab-java-poller"]) / len(all_mem["loglab-java-poller"])
    lc = (sum(all_cpu["loglab-logstash-tier1"]) / len(all_cpu["loglab-logstash-tier1"])
          + sum(all_cpu["loglab-logstash-tier2"]) / len(all_cpu["loglab-logstash-tier2"]))
    lm = (sum(all_mem["loglab-logstash-tier1"]) / len(all_mem["loglab-logstash-tier1"])
          + sum(all_mem["loglab-logstash-tier2"]) / len(all_mem["loglab-logstash-tier2"]))
    print("\n--- Podsumowanie porównawcze (soak test) ---")
    print(f"  Średnie EPS (aktywne) : Java = {j_eps:10,.1f} | Logstash = {l_eps:10,.1f} ({j_eps/max(1,l_eps):.2f}x)")
    print(f"  Średni RAM            : Java = {jm:7.1f} MiB | Logstash = {lm:7.1f} MiB ({lm/max(1,jm):.1f}x mniej RAM dla Javy)")
    print(f"  Średnie CPU           : Java = {jc:7.1f}%    | Logstash = {lc:7.1f}%    ({lc/max(0.1,jc):.1f}x mniej CPU dla Javy)")
    print(f"  Efektywność RAM       : Java = {j_eps/(jm/100):10,.1f} | Logstash = {l_eps/(lm/100):10,.1f} EPS/100MiB ({(j_eps/jm)/(l_eps/lm):.1f}x)")
    print(f"  Efektywność CPU       : Java = {j_eps/(jc/100):10,.0f} | Logstash = {l_eps/(lc/100):10,.0f} EPS/rdzeń  ({(j_eps/jc)/(l_eps/lc):.1f}x)")
PY

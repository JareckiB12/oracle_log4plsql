#!/usr/bin/env bash
set -euo pipefail

# Pakiet 6 testów chaosu, odporności i skali na żywym labie (Oracle 23ai + Java 21 Poller + HAProxy + 3x Vector + OpenSearch):
#   1: Twardy SIGKILL podczas aktywnego drenażu 60 000 wierszy E2E -> weryfikacja 0 braków w OpenSearch
#   2: Awaria całego downstreamu (HAProxy + 3x Vector OFF) -> RAM spill (ramQueueCapacity=10) + BACKPRESSURED (HTTP 503) + pełny drenaż
#   3: Błędne hasło (ORA-01017) -> zamknięcie puli HikariCP, brak blokady konta LOGSTASH_RO, powrót po /admin/reload
#   4: Skala 170 baz Oracle w 1 kontenerze java-poller (RAM, wątki OS, /metrics, hot-reload 170 baz)
#   5: Live TRUNCATE + reset sekwencji SQ_STLOG na PDB_ARCH_UAT -> stan HALTED -> wznowienie przez /admin/checkpoints/reset
#   6: Live DLQ + POST /admin/dlq/replay + logi JSON (STDOUT_JSON) + strefa czasowa dbTimezone=Europe/Warsaw
#
# Użycie:
#   ./scripts/run_chaos_suite.sh              # wszystkie 6 testów (kolejność: 1 2 3 5 6 4)
#   ./scripts/run_chaos_suite.sh 1 2 3        # wybrane testy

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

if [ "$#" -gt 0 ]; then
  TESTS=("$@")
else
  TESTS=(1 2 3 5 6 4)
fi

set -a
set -f
# shellcheck disable=SC1091
[ -f .env ] && source .env
set +f
set +a

PROJECT_PREFIX="$(docker volume ls --format '{{.Name}}' | grep '_java-poller-data$' | head -n1 | sed 's/_java-poller-data$//')"
VOL_JAVA="${PROJECT_PREFIX}_java-poller-data"
NET_NAME="${PROJECT_PREFIX}_loglab-net"
POLLER_YAML="java-poller/config/poller.yaml"
BACKUP_DIR="/tmp/loglab_chaos_backup_$$"
mkdir -p "$BACKUP_DIR"
cp -f "$POLLER_YAML" "$BACKUP_DIR/poller.yaml"

PASSED=0
FAILED=0
SUMMARY_LINES=()

record_pass() {
  PASSED=$((PASSED + 1))
  SUMMARY_LINES+=("PASS | $1")
  echo "  [PASS] $1"
}

record_fail() {
  FAILED=$((FAILED + 1))
  SUMMARY_LINES+=("FAIL | $1")
  echo "  [FAIL] $1" >&2
}

cleanup() {
  set +e
  echo ""
  echo "=== [CLEANUP] Przywracanie domyślnego poller.yaml i normalnej pracy labu ==="
  docker rm -f loglab-chaos-400 >/dev/null 2>&1 || true
  rm -f /tmp/chaos_json_override.yml
  if [ -f "$BACKUP_DIR/poller.yaml" ]; then
    cp -f "$BACKUP_DIR/poller.yaml" "$POLLER_YAML"
  fi
  docker compose --profile both up -d vector-1 vector-2 vector-3 haproxy java-poller logstash-tier1 logstash-tier2 >/dev/null 2>&1
  docker compose start log-generator >/dev/null 2>&1
  rm -rf "$BACKUP_DIR"
}
trap cleanup EXIT

wait_java_healthy() {
  for _ in $(seq 1 30); do
    if curl -sf http://localhost:8081/health/live >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  return 1
}

oracle_py() {
  local code="$1"
  docker run --rm \
    --network "$NET_NAME" \
    -e ORACLE_HOST=oracle \
    -e ORACLE_PORT=1521 \
    -e ORACLE_USER=LOG4PLSQL \
    -e ORACLE_PASSWORD="${LOG4PLSQL_PASSWORD:-Log4PlsqlPass123}" \
    --entrypoint python3 \
    oracle_log4plsql-log-generator -c "$code"
}

os_refresh() {
  docker exec loglab-metrics-bridge python3 -c "
import urllib.request
urllib.request.urlopen(urllib.request.Request('http://opensearch:9200/logs-oracle.log4plsql-*/_refresh', method='POST'), timeout=15).read()
" >/dev/null
}

# Dokładne policzenie: total_hits, liczba zduplikowanych dokumentów i exact_unique_ids w zakresie ID
os_range_audit() {
  local index="$1"
  local db="$2"
  local min_id="$3"
  local max_id="$4"
  docker exec loglab-metrics-bridge python3 -c "
import urllib.request, json
body = {
    'size': 0,
    'track_total_hits': True,
    'query': {
        'bool': {
            'filter': [
                {'term': {'oracle.source_db': '${db}'}},
                {'range': {'oracle.tlog_id': {'gte': ${min_id}, 'lte': ${max_id}}}}
            ]
        }
    },
    'aggs': {
        'dup_ids': {
            'terms': {
                'field': 'oracle.tlog_id',
                'min_doc_count': 2,
                'size': 10000
            }
        }
    }
}
req = urllib.request.Request(
    'http://opensearch:9200/${index}/_search',
    data=json.dumps(body).encode(),
    headers={'Content-Type': 'application/json'},
    method='POST'
)
d = json.loads(urllib.request.urlopen(req, timeout=20).read())
total = d['hits']['total']['value']
dups = d['aggregations']['dup_ids']['buckets']
extra_dups = sum(b['doc_count'] - 1 for b in dups)
exact_unique = total - extra_dups
print(json.dumps({'total_hits': total, 'dup_keys': len(dups), 'extra_dups': extra_dups, 'exact_unique': exact_unique}))
"
}

# =============================================================================
# TEST 1: Twardy SIGKILL podczas aktywnego drenażu E2E (60 000 wierszy)
# =============================================================================
run_test_1() {
  echo ""
  echo "================================================================================"
  echo "  TEST #1: Twardy SIGKILL podczas drenażu 60 000 wierszy E2E (0 braków w OpenSearch)"
  echo "================================================================================"
  docker compose stop log-generator >/dev/null
  sleep 3
  docker compose --profile both stop java-poller >/dev/null

  START_ID="$(oracle_py '
import os, oracledb
c = oracledb.connect(user=os.environ["ORACLE_USER"], password=os.environ["ORACLE_PASSWORD"], dsn="oracle:1521/PDB_PAY_PROD")
with c.cursor() as cur:
    cur.execute("SELECT NVL(MAX(ID), 0) FROM LOG4PLSQL.TLOG")
    print(int(cur.fetchone()[0]))
c.close()
')"
  echo "  [1] START_ID w PDB_PAY_PROD = ${START_ID}. Wstawianie 60 000 dojrzałych wierszy..."

  oracle_py '
import os, oracledb
c = oracledb.connect(user=os.environ["ORACLE_USER"], password=os.environ["ORACLE_PASSWORD"], dsn="oracle:1521/PDB_PAY_PROD")
sql = """
INSERT INTO LOG4PLSQL.TLOG (ID, LDATE, LHSECS, LLEVEL, LSECTION, LTEXTE, LUSER)
SELECT LOG4PLSQL.SQ_STLOG.NEXTVAL, SYSDATE - NUMTODSINTERVAL(10, '\''SECOND'\''), MOD(LEVEL, 100), 50,
       '\''CHAOS.TEST1.SIGKILL.RUN'\'', '\''Sigkill test seq='\'' || TO_CHAR(LEVEL), '\''CHAOS_USER'\''
FROM DUAL CONNECT BY LEVEL <= 30000
"""
with c.cursor() as cur:
    cur.execute(sql); c.commit()
    cur.execute(sql); c.commit()
c.close()
'
  END_ID=$(( START_ID + 60000 ))
  echo "  [2] Zakres wstawiony: $((START_ID + 1)) .. ${END_ID}. Start java-poller i czekanie na środek drenażu..."

  docker compose --profile both start java-poller >/dev/null
  wait_java_healthy

  KILLED=0
  for _ in $(seq 1 80); do
    CUR_F="$(curl -sf http://localhost:8081/status 2>/dev/null | python3 -c "
import json,sys
try:
    s=json.load(sys.stdin)
    for d in s['databases']:
        if d['name']=='PDB_PAY_PROD': print(d['fetched_id'])
except Exception:
    print(0)
" || echo 0)"
    if [ "$CUR_F" -ge $(( START_ID + 10000 )) ] && [ "$CUR_F" -lt "$END_ID" ]; then
      echo "  [3] fetched_id=${CUR_F} (w połowie drenażu!) -> WYSYŁAM SIGKILL (docker kill -s SIGKILL loglab-java-poller)!"
      docker kill -s SIGKILL loglab-java-poller >/dev/null
      KILLED=1
      break
    fi
    sleep 0.25
  done
  if [ "$KILLED" -eq 0 ]; then
    echo "  [3] Poller był tak szybki, że pobrał szybciej — wysyłam SIGKILL podczas opróżniania kolejki!"
    docker kill -s SIGKILL loglab-java-poller >/dev/null
  fi

  sleep 1
  echo "  [4] Restart po SIGKILL (docker start loglab-java-poller)..."
  docker start loglab-java-poller >/dev/null
  wait_java_healthy

  # Poczekaj na pełne opróżnienie kolejki i acked_id >= END_ID
  for _ in $(seq 1 90); do
    DONE="$(curl -sf http://localhost:8081/status 2>/dev/null | python3 -c "
import json,sys
s=json.load(sys.stdin)
q=s['buffer']['queued_batches']
ack=[d['acked_id'] for d in s['databases'] if d['name']=='PDB_PAY_PROD'][0]
print(1 if (q==0 and ack>=${END_ID}) else 0)
" || echo 0)"
    [ "$DONE" -eq 1 ] && break
    sleep 1
  done
  sleep 4
  os_refresh

  REC_LINE="$(docker compose logs --tail=25 java-poller | grep "WAL recovery" | tail -n 1 || echo "(brak niepotwierdzonych w WAL)")"
  echo "  [5] Log recovery: ${REC_LINE}"

  AUDIT="$(os_range_audit logs-oracle.log4plsql-prod PDB_PAY_PROD $((START_ID + 1)) "$END_ID")"
  echo "  [6] Audyt OpenSearch: ${AUDIT}"

  EXACT_UNIQUE="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['exact_unique'])" "$AUDIT")"
  EXTRA_DUPS="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['extra_dups'])" "$AUDIT")"
  if [ "$EXACT_UNIQUE" -eq 60000 ]; then
    record_pass "TEST #1 SIGKILL: 60 000 / 60 000 unikalnych ID w OpenSearch (0 braków, duplikaty at-least-once: ${EXTRA_DUPS})"
  else
    record_fail "TEST #1 SIGKILL: oczekiwano 60000 unikalnych ID, znaleziono ${EXACT_UNIQUE} (${AUDIT})"
  fi
}

# =============================================================================
# TEST 2: Całkowita awaria downstreamu -> RAM spill + BACKPRESSURED (HTTP 503) + Recovery
# =============================================================================
run_test_2() {
  echo ""
  echo "================================================================================"
  echo "  TEST #2: HAProxy + 3x Vector OFF -> RAM spill (cap=10) + BACKPRESSURED (503) + Recovery"
  echo "================================================================================"
  docker compose stop log-generator >/dev/null

  # Konfiguracja małego bufora do wywołania RAM spill i backpressure 85%
  python3 - "$BACKUP_DIR/poller.yaml" "$POLLER_YAML" <<'PY'
import sys, re
txt = open(sys.argv[1]).read()
txt = re.sub(r"segmentMaxBytes:\s*\d+", "segmentMaxBytes: 131072", txt)
txt = re.sub(r"diskMaxMb:\s*\d+", "diskMaxMb: 1", txt)
txt = re.sub(r"ramQueueCapacity:\s*\d+", "ramQueueCapacity: 10", txt)
open(sys.argv[2], "w").write(txt)
PY

  docker compose --profile both restart java-poller >/dev/null
  wait_java_healthy

  echo "  [1] Zatrzymywanie HAProxy oraz vector-1, vector-2, vector-3..."
  docker compose stop haproxy vector-1 vector-2 vector-3 >/dev/null

  START_ID="$(oracle_py '
import os, oracledb
c = oracledb.connect(user=os.environ["ORACLE_USER"], password=os.environ["ORACLE_PASSWORD"], dsn="oracle:1521/PDB_PAY_PROD")
with c.cursor() as cur:
    cur.execute("SELECT NVL(MAX(ID), 0) FROM LOG4PLSQL.TLOG")
    print(int(cur.fetchone()[0]))
c.close()
')"
  echo "  [2] Wstawianie 12 000 wierszy wysokiej entropii DBMS_RANDOM (~1,3 MB gzip > 85% z 1 MB, 24 paczki > ramQueueCapacity=10)..."
  oracle_py '
import os, oracledb
c = oracledb.connect(user=os.environ["ORACLE_USER"], password=os.environ["ORACLE_PASSWORD"], dsn="oracle:1521/PDB_PAY_PROD")
sql = """
INSERT INTO LOG4PLSQL.TLOG (ID, LDATE, LHSECS, LLEVEL, LSECTION, LTEXTE, LUSER)
SELECT LOG4PLSQL.SQ_STLOG.NEXTVAL, SYSDATE - NUMTODSINTERVAL(10, '\''SECOND'\''), MOD(LEVEL, 100), 50,
       '\''CHAOS.TEST2.BACKPRESSURE'\'',
       '\''BP_ENTROPY '\'' || DBMS_RANDOM.STRING('\''X'\'', 220),
       '\''CHAOS_USER'\''
FROM DUAL CONNECT BY LEVEL <= 12000
"""
with c.cursor() as cur:
    cur.execute(sql); c.commit()
c.close()
'
  END_ID=$(( START_ID + 12000 ))

  SAW_SPILL=0
  SAW_BP=0
  READY_CODE=200
  SNAP=""
  for _ in $(seq 1 25); do
    READY_CODE="$(curl -s -o /dev/null -w '%{http_code}' http://localhost:8081/health/ready || echo 000)"
    SNAP="$(curl -sf http://localhost:8081/status | python3 -c "
import json,sys
s=json.load(sys.stdin); b=s['buffer']
st=[d['state'] for d in s['databases'] if d['name']=='PDB_PAY_PROD'][0]
print(b['queued_batches'], b['ram_cached_payloads'], round(b['disk_bytes']/1024,1), b['backpressured'], st)
")"
    read -r Q_B RAM_C DISK_KB BP_FLAG DB_ST <<<"$SNAP"
    if [ "$Q_B" -gt 10 ] && [ "$RAM_C" -le 10 ]; then SAW_SPILL=1; fi
    if [ "$BP_FLAG" = "True" ] && [ "$READY_CODE" = "503" ]; then SAW_BP=1; break; fi
    sleep 1
  done
  echo "  [3] Podczas awarii: queued=${Q_B}, ram_cached=${RAM_C}/10, disk=${DISK_KB}KB, backpressured=${BP_FLAG}, /health/ready=HTTP ${READY_CODE}, db_state=${DB_ST}"

  echo "  [4] Przywracanie vector-1/2/3 oraz haproxy — obserwuję doczytywanie z WAL i opróżnianie..."
  docker compose start vector-1 vector-2 vector-3 >/dev/null
  sleep 4
  docker compose start haproxy >/dev/null

  RECOVERED=0
  for _ in $(seq 1 60); do
    READY_AFTER="$(curl -s -o /dev/null -w '%{http_code}' http://localhost:8081/health/ready || echo 000)"
    DONE="$(curl -sf http://localhost:8081/status | python3 -c "
import json,sys
s=json.load(sys.stdin); b=s['buffer']
ack=[d['acked_id'] for d in s['databases'] if d['name']=='PDB_PAY_PROD'][0]
print(1 if (b['queued_batches']==0 and not b['backpressured'] and ack>=${END_ID}) else 0)
" || echo 0)"
    if [ "$DONE" -eq 1 ] && [ "$READY_AFTER" = "200" ]; then
      RECOVERED=1
      break
    fi
    sleep 1
  done
  sleep 3
  os_refresh
  AUDIT="$(os_range_audit logs-oracle.log4plsql-prod PDB_PAY_PROD $((START_ID + 1)) "$END_ID")"
  echo "  [5] Po odzyskaniu: /health/ready=HTTP ${READY_AFTER}, OpenSearch=${AUDIT}"

  # Przywróć oryginalny poller.yaml
  cp -f "$BACKUP_DIR/poller.yaml" "$POLLER_YAML"
  docker compose --profile both restart java-poller >/dev/null
  wait_java_healthy

  EXACT_UNIQUE="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['exact_unique'])" "$AUDIT")"
  if [ "$SAW_SPILL" -eq 1 ] && [ "$SAW_BP" -eq 1 ] && [ "$RECOVERED" -eq 1 ] && [ "$EXACT_UNIQUE" -eq 12000 ]; then
    record_pass "TEST #2 BACKPRESSURE+SPILL: ram_cached=${RAM_C}/10 przy queued=${Q_B}, HTTP 503 przy ${DISK_KB}KB, pełny drenaż 12 000/12 000 do OpenSearch"
  else
    record_fail "TEST #2 BACKPRESSURE+SPILL: spill=${SAW_SPILL}, bp=${SAW_BP}, rec=${RECOVERED}, unique=${EXACT_UNIQUE}/12000"
  fi
}

# =============================================================================
# TEST 3: Ochrona konta Oracle (ORA-01017) + brak blokady FAILED_LOGIN_ATTEMPTS
# =============================================================================
run_test_3() {
  echo ""
  echo "================================================================================"
  echo "  TEST #3: Ochrona konta Oracle (ORA-01017) — zamknięcie HikariCP i brak blokady konta"
  echo "================================================================================"
  LCOUNT_BEFORE="$(docker exec -i loglab-oracle sqlplus -s / as sysdba <<< "SET HEADING OFF FEEDBACK OFF PAGESIZE 0
ALTER SESSION SET CONTAINER=PDB_ARCH_UAT;
SELECT LCOUNT FROM SYS.USER\$ WHERE NAME='LOGSTASH_RO';
EXIT;" | tr -dc '0-9')"
  echo "  [1] Stan początkowy LOGSTASH_RO w PDB_ARCH_UAT: LCOUNT=${LCOUNT_BEFORE:-0}"

  # Ustaw błędne hasło tylko dla PDB_ARCH_UAT + pollIntervalSec=2 i przeładuj hot-reloadem
  python3 - "$BACKUP_DIR/poller.yaml" "$POLLER_YAML" <<'PY'
import sys
txt = open(sys.argv[1]).read()
needle = "  - name: PDB_ARCH_UAT\n"
rep = "  - name: PDB_ARCH_UAT\n    pollIntervalSec: 2\n    jitterOffsetSec: 0\n    password: WRONG_CHAOS_PASSWORD\n"
assert needle in txt
open(sys.argv[2], "w").write(txt.replace(needle, rep, 1))
PY

  RELOAD_RESP="$(curl -sf -X POST http://localhost:8081/admin/reload)"
  echo "  [2] Hot-reload z błędnym hasłem na PDB_ARCH_UAT: $(echo "$RELOAD_RESP" | tr '\n' ' ')"
  echo "  [3] Czekam 35s (dłużej niż 30s cykl housekeeping HikariCP) sprawdzając czy nie ma prób logowania w tle..."
  sleep 35

  AUTH_CHECK="$(curl -sf http://localhost:8081/status | python3 -c "
import json,sys
s=json.load(sys.stdin)
arch=[d for d in s['databases'] if d['name']=='PDB_ARCH_UAT'][0]
others_ok=all(d['state']=='HEALTHY' and d['up'] for d in s['databases'] if d['name']!='PDB_ARCH_UAT')
print(json.dumps({'state': arch['state'], 'up': arch['up'], 'errs': arch['consecutive_errors'], 'last_error': arch['last_error'], 'others_ok': others_ok}))
")"
  echo "  [4] Status po 35s: ${AUTH_CHECK}"

  ORA_USER_STATE="$(docker exec -i loglab-oracle sqlplus -s / as sysdba <<< "SET HEADING OFF FEEDBACK OFF PAGESIZE 0
ALTER SESSION SET CONTAINER=PDB_ARCH_UAT;
SELECT u.ACCOUNT_STATUS || '|' || s.LCOUNT FROM DBA_USERS u JOIN SYS.USER\$ s ON s.NAME = u.USERNAME WHERE u.USERNAME='LOGSTASH_RO';
EXIT;" | tr -d ' \r\n')"
  echo "  [5] Oracle PDB_ARCH_UAT (ACCOUNT_STATUS|LCOUNT): ${ORA_USER_STATE}"

  # Przywróć poprawne hasło przez hot-reload (bez restartu!)
  cp -f "$BACKUP_DIR/poller.yaml" "$POLLER_YAML"
  curl -sf -X POST http://localhost:8081/admin/reload >/dev/null
  sleep 12
  AFTER_STATE="$(curl -sf http://localhost:8081/status | python3 -c "
import json,sys
s=json.load(sys.stdin)
arch=[d for d in s['databases'] if d['name']=='PDB_ARCH_UAT'][0]
print(arch['state'], arch['up'], arch['consecutive_errors'])
")"
  echo "  [6] Status PDB_ARCH_UAT po przywróceniu hasła + /admin/reload: ${AFTER_STATE}"

  ACC_STATUS="${ORA_USER_STATE%%|*}"
  LCOUNT_AFTER="${ORA_USER_STATE##*|}"
  LCOUNT_DELTA=$(( ${LCOUNT_AFTER:-0} - ${LCOUNT_BEFORE:-0} ))
  OK_AUTH="$(python3 -c "import json,sys; d=json.loads(sys.argv[1]); print(1 if (d['state']=='AUTH_PAUSED' and not d['up'] and d['errs']==1 and d['others_ok'] and 'ORA-01017' in str(d['last_error'])) else 0)" "$AUTH_CHECK")"

  if [ "$OK_AUTH" -eq 1 ] && [ "$ACC_STATUS" = "OPEN" ] && [ "$LCOUNT_DELTA" -le 2 ] && [[ "$AFTER_STATE" == "HEALTHY True 0" ]]; then
    record_pass "TEST #3 ORA-01017: AUTH_PAUSED (errs=1 po 35s), konto OPEN (LCOUNT delta=+${LCOUNT_DELTA}), pozostałe PDB HEALTHY, powrót po reload"
  else
    record_fail "TEST #3 ORA-01017: ok_auth=${OK_AUTH}, acc=${ACC_STATUS}, lcount_delta=${LCOUNT_DELTA}, after=${AFTER_STATE}"
  fi
}

# =============================================================================
# TEST 5: Live TRUNCATE + reset sekwencji SQ_STLOG -> HALTED -> /admin/checkpoints/reset
# =============================================================================
run_test_5() {
  echo ""
  echo "================================================================================"
  echo "  TEST #5: Live TRUNCATE + reset SQ_STLOG (warn_and_halt -> HALTED -> API reset)"
  echo "================================================================================"
  # Ustaw na czas testu onSequenceReset: warn_and_halt i pollIntervalSec: 2 na PDB_ARCH_UAT
  python3 - "$BACKUP_DIR/poller.yaml" "$POLLER_YAML" <<'PY'
import sys
txt = open(sys.argv[1]).read()
old_block = """  - name: PDB_ARCH_UAT
    tier: tier3
    env: uat
    host: oracle
    port: 1521
    serviceName: PDB_ARCH_UAT
    pollIntervalSec: 10
    jitterOffsetSec: 8
    onSequenceReset: warn_and_reset"""
new_block = """  - name: PDB_ARCH_UAT
    tier: tier3
    env: uat
    host: oracle
    port: 1521
    serviceName: PDB_ARCH_UAT
    pollIntervalSec: 2
    jitterOffsetSec: 0
    onSequenceReset: warn_and_halt"""
assert old_block in txt
open(sys.argv[2], "w").write(txt.replace(old_block, new_block, 1))
PY
  curl -sf -X POST http://localhost:8081/admin/reload >/dev/null
  sleep 3

  echo "  [1] TRUNCATE TABLE LOG4PLSQL.TLOG + RESTART SQ_STLOG + 50 nowych wierszy w PDB_ARCH_UAT..."
  oracle_py '
import os, oracledb
c = oracledb.connect(user=os.environ["ORACLE_USER"], password=os.environ["ORACLE_PASSWORD"], dsn="oracle:1521/PDB_ARCH_UAT")
with c.cursor() as cur:
    cur.execute("TRUNCATE TABLE LOG4PLSQL.TLOG")
    cur.execute("ALTER SEQUENCE LOG4PLSQL.SQ_STLOG RESTART START WITH 1")
    cur.execute("""
        INSERT INTO LOG4PLSQL.TLOG (ID, LDATE, LHSECS, LLEVEL, LSECTION, LTEXTE, LUSER)
        SELECT LOG4PLSQL.SQ_STLOG.NEXTVAL, SYSDATE - NUMTODSINTERVAL(10, '\''SECOND'\''), MOD(LEVEL, 100), 50,
               '\''CHAOS.TEST5.TRUNCATE'\'', '\''After truncate row='\'' || TO_CHAR(LEVEL), '\''CHAOS_USER'\''
        FROM DUAL CONNECT BY LEVEL <= 50
    """)
    c.commit()
c.close()
'
  echo "  [2] Oczekiwanie na wykrycie resetu sekwencji (max 15s)..."
  GOT_HALTED=0
  for _ in $(seq 1 16); do
    ST="$(curl -sf http://localhost:8081/status | python3 -c "
import json,sys
d=[x for x in json.load(sys.stdin)['databases'] if x['name']=='PDB_ARCH_UAT'][0]
print(d['state'], d['up'], d['last_error'])
")"
    if [[ "$ST" == HALTED\ False* ]]; then
      echo "  [3] Wykryto stan: ${ST}"
      GOT_HALTED=1
      break
    fi
    sleep 1
  done

  RESET_METRIC="$(curl -sf http://localhost:8081/metrics | grep 'poller_sequence_resets_total{db="PDB_ARCH_UAT"' || echo "NONE")"
  echo "  [4] Metryka Prometheus: ${RESET_METRIC}"

  echo "  [5] Wznawianie przez POST /admin/checkpoints/reset?db=PDB_ARCH_UAT&id=0 ..."
  RST_RESP="$(curl -sf -X POST "http://localhost:8081/admin/checkpoints/reset?db=PDB_ARCH_UAT&id=0")"
  echo "  [6] Odpowiedź API: $(echo "$RST_RESP" | tr '\n' ' ')"

  RESUMED=0
  for _ in $(seq 1 20); do
    RES_ST="$(curl -sf http://localhost:8081/status | python3 -c "
import json,sys
d=[x for x in json.load(sys.stdin)['databases'] if x['name']=='PDB_ARCH_UAT'][0]
print(d['state'], d['up'], d['epoch'], d['fetched_id'], d['acked_id'])
")"
    if [[ "$RES_ST" == HEALTHY\ True\ *\ 50\ 50 ]]; then
      echo "  [7] Po wznowieniu: ${RES_ST}"
      RESUMED=1
      break
    fi
    sleep 1
  done

  # Przywróć oryginalną konfigurację PDB_ARCH_UAT
  cp -f "$BACKUP_DIR/poller.yaml" "$POLLER_YAML"
  curl -sf -X POST http://localhost:8081/admin/reload >/dev/null

  if [ "$GOT_HALTED" -eq 1 ] && [ "$RESUMED" -eq 1 ] && [[ "$RESET_METRIC" == *poller_sequence_resets_total* ]]; then
    record_pass "TEST #5 TRUNCATE+HALTED: przeszedł w HALTED (up=false, metryka zapisana), a /admin/checkpoints/reset wznowił do HEALTHY (50/50)"
  else
    record_fail "TEST #5 TRUNCATE+HALTED: halted=${GOT_HALTED}, resumed=${RESUMED}, metric=${RESET_METRIC}"
  fi
}

# =============================================================================
# TEST 6: Live DLQ + Replay + STDOUT_JSON + dbTimezone=Europe/Warsaw
# =============================================================================
run_test_6() {
  echo ""
  echo "================================================================================"
  echo "  TEST #6: Live DLQ + POST /admin/dlq/replay + STDOUT_JSON + dbTimezone=Europe/Warsaw"
  echo "================================================================================"

  # Uruchom lekki mock HTTP 400 na sieci loglab-net
  docker rm -f loglab-chaos-400 >/dev/null 2>&1 || true
  docker run -d --rm --name loglab-chaos-400 --network "$NET_NAME" python:3.12-slim \
    python3 -c '
from http.server import HTTPServer, BaseHTTPRequestHandler
class H(BaseHTTPRequestHandler):
    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        if n: self.rfile.read(n)
        body = b"{\"error\":\"simulated_poison_pill_400\"}"
        self.send_response(400)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args): pass
HTTPServer(("0.0.0.0", 8089), H).serve_forever()
' >/dev/null
  sleep 2

  # Tymczasowy poller.yaml -> mock 400 + dbTimezone: Europe/Warsaw na PDB_ARCH_UAT + pollIntervalSec: 2
  python3 - "$BACKUP_DIR/poller.yaml" "$POLLER_YAML" <<'PY'
import sys, re
txt = open(sys.argv[1]).read()
txt = re.sub(
    r"primaryEndpoints:\n(\s+- .*\n)+",
    "primaryEndpoints:\n    - http://loglab-chaos-400:8089/oracle/log4plsql\n",
    txt,
)
txt = re.sub(
    r"fallbackEndpoints:\n(\s+- .*\n)+",
    "fallbackEndpoints: []\n",
    txt,
)
txt = re.sub(r"poisonPillMaxAttempts:\s*\d+", "poisonPillMaxAttempts: 2", txt)
needle = "  - name: PDB_ARCH_UAT\n"
rep = "  - name: PDB_ARCH_UAT\n    pollIntervalSec: 2\n    jitterOffsetSec: 0\n    dbTimezone: Europe/Warsaw\n"
txt = txt.replace(needle, rep, 1)
open(sys.argv[2], "w").write(txt)
PY

  # Tymczasowy override: włącz logi JSON (POLLER_LOG_APPENDER=STDOUT_JSON)
  cat >/tmp/chaos_json_override.yml <<'EOF'
services:
  java-poller:
    environment:
      POLLER_LOG_APPENDER: "STDOUT_JSON"
EOF

  echo "  [1] Restart java-poller w trybie STDOUT_JSON + dbTimezone=Europe/Warsaw + mock HTTP 400..."
  docker compose -f docker-compose.yml -f /tmp/chaos_json_override.yml --profile both up -d java-poller >/dev/null
  wait_java_healthy

  MARKER="CHAOS_DLQ_REPLAY_$$"
  echo "  [2] Wstawianie 25 wierszy z markerem ${MARKER} i czasem 2026-12-09 18:00:00 (Warsaw CET -> oczekiwane 17:00:00 UTC)..."
  oracle_py "
import os, oracledb
c = oracledb.connect(user=os.environ['ORACLE_USER'], password=os.environ['ORACLE_PASSWORD'], dsn='oracle:1521/PDB_ARCH_UAT')
with c.cursor() as cur:
    cur.execute('''
        INSERT INTO LOG4PLSQL.TLOG (ID, LDATE, LHSECS, LLEVEL, LSECTION, LTEXTE, LUSER)
        SELECT LOG4PLSQL.SQ_STLOG.NEXTVAL,
               TO_DATE('2026-12-09 18:00:00', 'YYYY-MM-DD HH24:MI:SS'),
               0, 50,
               'CHAOS.TEST6.DLQ',
               '${MARKER} seq=' || TO_CHAR(LEVEL),
               'CHAOS_USER'
        FROM DUAL CONNECT BY LEVEL <= 25
    ''')
    c.commit()
c.close()
"
  sleep 8

  DLQ_LIST="$(curl -sf http://localhost:8081/admin/dlq)"
  echo "  [3] GET /admin/dlq: $(echo "$DLQ_LIST" | tr '\n' ' ')"

  # Weryfikacja logów JSON na stdout
  JSON_LOG_OK="$(docker compose logs --tail=20 java-poller | python3 -c "
import sys, json
valid = 0
for line in sys.stdin:
    idx = line.find('{')
    if idx >= 0:
        try:
            obj = json.loads(line[idx:])
            if '@timestamp' in obj and 'level' in obj and 'message' in obj:
                valid += 1
        except Exception:
            pass
print(valid)
")"
  echo "  [4] Poprawnych linii JSON (LogstashEncoder) w logach: ${JSON_LOG_OK}"

  # Przywróć normalne endpointy HAProxy + Vector (i zwykłe logi)
  docker rm -f loglab-chaos-400 >/dev/null 2>&1 || true
  cp -f "$BACKUP_DIR/poller.yaml" "$POLLER_YAML"
  rm -f /tmp/chaos_json_override.yml
  docker compose --profile both up -d java-poller >/dev/null
  wait_java_healthy

  echo "  [5] Wywołanie POST /admin/dlq/replay?db=PDB_ARCH_UAT ..."
  REPLAY_RESP="$(curl -sf -X POST "http://localhost:8081/admin/dlq/replay?db=PDB_ARCH_UAT")"
  echo "  [6] Odpowiedź replay: $(echo "$REPLAY_RESP" | tr '\n' ' ')"
  sleep 5
  os_refresh

  DLQ_AFTER="$(curl -sf http://localhost:8081/admin/dlq | python3 -c "import json,sys; d=json.load(sys.stdin); print(d['dlq_batches'], d['dlq_bytes'])")"
  OS_CHECK="$(docker exec loglab-metrics-bridge python3 -c "
import urllib.request, json
body = {'size': 1, 'track_total_hits': True, 'query': {'match_phrase': {'raw_message': '${MARKER}'}}}
req = urllib.request.Request('http://opensearch:9200/logs-oracle.log4plsql-uat/_search',
    data=json.dumps(body).encode(), headers={'Content-Type': 'application/json'}, method='POST')
d = json.loads(urllib.request.urlopen(req, timeout=10).read())
cnt = d['hits']['total']['value']
ts = d['hits']['hits'][0]['_source']['@timestamp'] if d['hits']['hits'] else ''
print(json.dumps({'count': cnt, 'sample_ts': ts}))
")"
  echo "  [7] Po replay: dlq_after=(${DLQ_AFTER}), OpenSearch=${OS_CHECK}"

  DLQ_CNT_BEFORE="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['dlq_batches'])" "$DLQ_LIST")"
  OS_CNT="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['count'])" "$OS_CHECK")"
  OS_TS="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['sample_ts'])" "$OS_CHECK")"

  if [ "$DLQ_CNT_BEFORE" -ge 1 ] && [ "$JSON_LOG_OK" -ge 3 ] && [ "$DLQ_AFTER" = "0 0" ] && [ "$OS_CNT" -eq 25 ] && [[ "$OS_TS" == 2026-12-09T17:00:00* ]]; then
    record_pass "TEST #6 DLQ+JSON+TZ: DLQ przechwycił 400 -> replay dostarczył 25/25 do OpenSearch, STDOUT_JSON OK (${JSON_LOG_OK} linii), Warsaw 18:00 -> ${OS_TS}"
  else
    record_fail "TEST #6 DLQ+JSON+TZ: dlq_before=${DLQ_CNT_BEFORE}, json=${JSON_LOG_OK}, dlq_after=${DLQ_AFTER}, os_cnt=${OS_CNT}, ts=${OS_TS}"
  fi
}

# =============================================================================
# TEST 4: Symulacja skali 170 baz Oracle w 1 kontenerze java-poller
# =============================================================================
run_test_4() {
  echo ""
  echo "================================================================================"
  echo "  TEST #4: Skala docelowa — 170 baz Oracle (15 T1 + 45 T2 + 110 T3) w 1 kontenerze"
  echo "================================================================================"
  docker compose stop log-generator >/dev/null

  # Wstrzymaj logstash-tier1/2 na czas testu 170 baz (zwolnienie slotów Oracle Free PROCESSES=200)
  docker compose --profile both stop java-poller logstash-tier1 logstash-tier2 >/dev/null
  docker run --rm -v "${VOL_JAVA}:/data:ro" -v "${BACKUP_DIR}:/bak" alpine:3.20 sh -c 'cp -a /data/checkpoints.json /bak/checkpoints_pre170.json'

  # Wygeneruj poller.yaml ze 170 bazami (15 T1 @ 10s + 45 T2 @ 20s + 110 T3 @ 45s — realistyczny podział floty,
  # z poolMinIdle=0 + idleTimeout=10s, żeby 170 pul mieściło się w pojedynczym Oracle Free PROCESSES=200!)
  ARCH_MAX="$(oracle_py '
import os, oracledb
c = oracledb.connect(user=os.environ["ORACLE_USER"], password=os.environ["ORACLE_PASSWORD"], dsn="oracle:1521/PDB_ARCH_UAT")
with c.cursor() as cur:
    cur.execute("SELECT NVL(MAX(ID), 0) FROM LOG4PLSQL.TLOG")
    print(int(cur.fetchone()[0]))
c.close()
')"

  python3 - "$POLLER_YAML" "$BACKUP_DIR/checkpoints_170.json" "$ARCH_MAX" <<'PY'
import sys, json
yaml_out, cp_out, arch_max = sys.argv[1], sys.argv[2], int(sys.argv[3])
lines = [
    'collectorInstance: "java-poller"',
    'httpPort: 8081',
    'vector:',
    '  primaryEndpoints:',
    '    - http://haproxy:8080/oracle/log4plsql',
    '  fallbackEndpoints:',
    '    - http://vector-1:8080/oracle/log4plsql',
    '    - http://vector-2:8080/oracle/log4plsql',
    '    - http://vector-3:8080/oracle/log4plsql',
    '  compression: true',
    '  senderConcurrency: 8',
    'buffer:',
    '  dataDir: /var/lib/poller',
    'defaults:',
    '  fetchSize: 1000',
    '  maxRowsPerPoll: 50000',
    '  commitLagSeconds: 2',
    '  username: LOGSTASH_RO',
    '  password: "${ORACLE_RO_PASSWORD}"',
    '  onSequenceReset: warn_and_halt',
    'tiers:',
    '  tier1: { pollIntervalSec: 20, poolMaxSize: 1, poolMinIdle: 0 }',
    '  tier2: { pollIntervalSec: 45, poolMaxSize: 1, poolMinIdle: 0 }',
    '  tier3: { pollIntervalSec: 90, poolMaxSize: 1, poolMinIdle: 0 }',
    'databases:',
]
cp_dbs = {}
for i in range(1, 171):
    name = f"SIM_DB_{i:03d}"
    tier = "tier1" if i <= 15 else ("tier2" if i <= 60 else "tier3")
    env = "prod" if i <= 120 else "uat"
    # Równomierny rozkład jitterOffsetSec w oknie interwału (unika thundering herd i mieści się w Oracle Free PROCESSES=200)
    interval = 20 if i <= 15 else (45 if i <= 60 else 90)
    jitter = i % interval
    lines.append(f"  - name: {name}")
    lines.append(f"    tier: {tier}")
    lines.append(f"    env: {env}")
    lines.append("    host: oracle")
    lines.append("    port: 1521")
    lines.append("    serviceName: PDB_ARCH_UAT")
    lines.append(f"    jitterOffsetSec: {jitter}")
    cp_dbs[name] = {"fetchedId": arch_max, "ackedId": arch_max, "epoch": 0, "updatedAt": "2026-12-09T00:00:00Z"}

open(yaml_out, "w").write("\n".join(lines) + "\n")
open(cp_out, "w").write(json.dumps({"nextBatchId": 100000, "databases": cp_dbs}))
PY

  docker run --rm -v "${VOL_JAVA}:/data" -v "${BACKUP_DIR}:/bak:ro" alpine:3.20 sh -c '
    rm -rf /data/wal/*
    cp -f /bak/checkpoints_170.json /data/checkpoints.json
    chown 100:101 /data/checkpoints.json 2>/dev/null || true
  '

  echo "  [1] Start 1 kontenera java-poller ze 170 bazami Oracle (staggered 20s/45s/90s + shared Hikari housekeeper)..."
  T0=$(date +%s)
  docker compose --profile both start java-poller >/dev/null
  wait_java_healthy

  ALL_UP=0
  HEALTHY_CNT=0
  for _ in $(seq 1 110); do
    HEALTHY_CNT="$(curl -sf http://localhost:8081/status | python3 -c "
import json,sys
dbs=json.load(sys.stdin)['databases']
print(sum(1 for d in dbs if d['state']=='HEALTHY' and d['up']))
" || echo 0)"
    if [ "$HEALTHY_CNT" -eq 170 ]; then
      ALL_UP=1
      break
    fi
    sleep 1
  done
  T_READY=$(( $(date +%s) - T0 ))

  STATS_170="$(docker stats --no-stream --format '{{.CPUPerc}} | {{.MemUsage}}' loglab-java-poller)"
  JVM_INFO="$(curl -sf http://localhost:8081/metrics | python3 -c "
import sys, re
txt = sys.stdin.read()
lines = [l for l in txt.splitlines() if l and not l.startswith('#')]
m_th = re.search(r'^jvm_threads_live_threads\s+([0-9.eE+-]+)', txt, re.M)
heap = sum(float(m.group(1)) for m in re.finditer(r'^jvm_memory_used_bytes\{[^}]*area=\"heap\"[^}]*\}\s+([0-9.eE+-]+)', txt, re.M))
print(f'os_threads={int(float(m_th.group(1))) if m_th else 0}, heap_mb={heap/1048576:.1f}, metric_series={len(lines)}')
")"
  SCRAPE_MS="$(curl -sf -o /dev/null -w '%{time_total}' http://localhost:8081/metrics | python3 -c "import sys; print(round(float(sys.stdin.read())*1000, 1))")"

  echo "  [2] 170/170 baz gotowe w ${T_READY}s (${HEALTHY_CNT}/170 HEALTHY)"
  echo "  [3] Zasoby przy 170 bazach: docker=[${STATS_170}] | ${JVM_INFO} | /metrics scrape=${SCRAPE_MS}ms"

  # Test hot-reload: zmień 5 baz, usuń 5 baz (166..170), dodaj 5 nowych (171..175)
  python3 - "$POLLER_YAML" <<'PY'
import sys, re
txt = open(sys.argv[1]).read()
for i in range(1, 6):
    txt = txt.replace(f"  - name: SIM_DB_{i:03d}\n    tier: tier1", f"  - name: SIM_DB_{i:03d}\n    tier: tier2")
for i in range(166, 171):
    txt = re.sub(rf"  - name: SIM_DB_{i:03d}\n(?:    .*\n)+", "", txt)
for i in range(171, 176):
    txt += f"  - name: SIM_DB_{i:03d}\n    tier: tier3\n    env: uat\n    host: oracle\n    port: 1521\n    serviceName: PDB_ARCH_UAT\n    jitterOffsetSec: {i % 60}\n"
open(sys.argv[1], "w").write(txt)
PY

  T_R0=$(date +%s%3N)
  RLD="$(curl -sf -X POST http://localhost:8081/admin/reload)"
  T_R1=$(date +%s%3N)
  RELOAD_MS=$(( T_R1 - T_R0 ))
  echo "  [4] Hot-reload przy 170 bazach (+5, ~5, -5) w ${RELOAD_MS} ms: $(echo "$RLD" | tr '\n' ' ')"

  # Przywróć oryginalne 4 bazy, checkpoints.json i wznów logstash-tier1/2
  docker compose --profile both stop java-poller >/dev/null
  cp -f "$BACKUP_DIR/poller.yaml" "$POLLER_YAML"
  docker run --rm -v "${VOL_JAVA}:/data" -v "${BACKUP_DIR}:/bak:ro" alpine:3.20 sh -c '
    rm -rf /data/wal/*
    cp -f /bak/checkpoints_pre170.json /data/checkpoints.json
    chown 100:101 /data/checkpoints.json 2>/dev/null || true
  '
  docker compose --profile both start java-poller logstash-tier1 logstash-tier2 >/dev/null
  wait_java_healthy

  RLD_OK="$(python3 -c "import json,sys; d=json.loads(sys.argv[1]); print(1 if (d.get('added')==5 and d.get('updated')==5 and d.get('removed')==5) else 0)" "$RLD")"
  if [ "$ALL_UP" -eq 1 ] && [ "$RLD_OK" -eq 1 ]; then
    record_pass "TEST #4 SKALA 170 BAZ: 170/170 HEALTHY w ${T_READY}s, [${STATS_170}], ${JVM_INFO}, /metrics=${SCRAPE_MS}ms, hot-reload(+5/~5/-5)=${RELOAD_MS}ms"
  else
    record_fail "TEST #4 SKALA 170 BAZ: healthy=${HEALTHY_CNT}/170, reload_ok=${RLD_OK} (${RLD})"
  fi
}

for t in "${TESTS[@]}"; do
  case "$t" in
    1) run_test_1 ;;
    2) run_test_2 ;;
    3) run_test_3 ;;
    4) run_test_4 ;;
    5) run_test_5 ;;
    6) run_test_6 ;;
    *) echo "Nieznany numer testu: $t" >&2; exit 1 ;;
  esac
done

echo ""
echo "================================================================================"
echo "  PODSUMOWANIE PAKIETU TESTÓW CHAOSU I SKALI: ${PASSED} PASS / ${FAILED} FAIL"
echo "================================================================================"
for line in "${SUMMARY_LINES[@]}"; do
  echo "  $line"
done

[ "$FAILED" -eq 0 ]

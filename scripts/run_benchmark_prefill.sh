#!/usr/bin/env bash
set -euo pipefail

# Benchmark maksymalnej wydajności (Pre-Fill + Full-Throttle Backlog Drain):
# 1. Zatrzymuje generator i oba pollery.
# 2. Zapełnia wszystkie 8 baz PDB jednakowym backlogiem (domyślnie 250 000 wierszy/PDB
#    = 1 000 000 dla Java 21 Pollera i 1 000 000 dla Logstasha).
# 3. Uruchamia jednocześnie java-poller oraz logstash-tier1 + logstash-tier2 i mierzy:
#    - czas opróżnienia (wall-clock + active drain po starcie JVM/JRuby),
#    - średnie i szczytowe EPS, szybkość odczytu Oracle -> WAL w Javie,
#    - zużycie CPU i RAM (docker stats co 5s) dla każdego kontenera,
#    - rozkład na 3 węzły Vectora przez HAProxy.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

ROWS_PER_DB="${1:-250000}"
TARGET_PER_SIDE=$(( ROWS_PER_DB * 4 ))
MAX_WAIT_SEC="${2:-600}"
STATS_FILE="/tmp/loglab_prefill_stats.csv"
SERIES_FILE="/tmp/loglab_prefill_series.csv"

set -a
set -f
# shellcheck disable=SC1091
[ -f .env ] && source .env
set +f
set +a

get_counts() {
  docker exec loglab-metrics-bridge python3 -c "
import urllib.request, json
req = urllib.request.Request(
    'http://opensearch:9200/logs-oracle.log4plsql-*/_search',
    data=json.dumps({
        'size': 0,
        'track_total_hits': True,
        'aggs': {
            'by_collector': {'terms': {'field': 'pipeline.collector_instance', 'size': 10}},
            'by_vector': {'terms': {'field': 'pipeline.aggregator_node', 'size': 10}},
            'by_db': {'terms': {'field': 'oracle.source_db', 'size': 20}},
        }
    }).encode(),
    headers={'Content-Type': 'application/json'},
    method='POST'
)
d = json.loads(urllib.request.urlopen(req, timeout=15).read())
print(json.dumps({
    'total': d['hits']['total']['value'],
    'by_collector': {b['key']: b['doc_count'] for b in d['aggregations']['by_collector']['buckets']},
    'by_vector': {b['key']: b['doc_count'] for b in d['aggregations']['by_vector']['buckets']},
    'by_db': {b['key']: b['doc_count'] for b in d['aggregations']['by_db']['buckets']},
}))
"
}

echo "=== [1/5] Wstrzymywanie generatora i opróżnienie bieżącej końcówki (6s) ==="
docker compose stop log-generator >/dev/null
sleep 6

echo "=== [2/5] Zatrzymywanie java-poller, logstash-tier1 i logstash-tier2 ==="
docker compose --profile both stop java-poller logstash-tier1 logstash-tier2 >/dev/null
sleep 2

BEFORE_JSON="$(get_counts)"
echo "  BASELINE OpenSearch: $BEFORE_JSON"

echo ""
echo "=== [3/5] Pre-fill 8 baz PDB (${ROWS_PER_DB} wierszy/PDB = ${TARGET_PER_SIDE} na kolektor) ==="
docker run --rm \
  --network oracle_log4plsql_loglab-net \
  -e ORACLE_HOST=oracle \
  -e ORACLE_PORT=1521 \
  -e ORACLE_USER=LOG4PLSQL \
  -e ORACLE_PASSWORD="${LOG4PLSQL_PASSWORD:-Log4PlsqlPass123}" \
  -e INVENTORY_PATH=/inventory/databases.json \
  -v "$PWD/inventory:/inventory:ro" \
  -v "$PWD/scripts/prefill_backlog.py:/app/prefill_backlog.py:ro" \
  --entrypoint python3 \
  oracle_log4plsql-log-generator \
  -u /app/prefill_backlog.py --rows-per-db "$ROWS_PER_DB" --chunk-size 50000

echo ""
echo "=== [4/5] START równoczesnego drenażu (java-poller vs logstash-tier1 + logstash-tier2) ==="
rm -f "$STATS_FILE" "$SERIES_FILE"
echo "elapsed_s,java_os,ls_os,ls_t1_os,ls_t2_os,java_fetched,java_sent,java_wal_mb,java_ram_cached,java_queued" > "$SERIES_FILE"

T_START=$(date +%s)
docker compose --profile both start java-poller logstash-tier1 logstash-tier2 >/dev/null

# Tłowe próbkowanie docker stats co 5s (zapisuje czas od startu, aby liczyć osobno aktywne okno)
(
  while true; do
    ELAPSED=$(( $(date +%s) - T_START ))
    docker stats --no-stream --format "${ELAPSED},{{.Name}},{{.CPUPerc}},{{.MemUsage}}" \
      loglab-java-poller loglab-logstash-tier1 loglab-logstash-tier2 \
      loglab-haproxy loglab-vector-1 loglab-vector-2 loglab-vector-3 \
      loglab-oracle loglab-opensearch >> "$STATS_FILE" 2>/dev/null || true
    sleep 5
  done
) &
SAMPLER_PID=$!

cleanup() {
  kill "$SAMPLER_PID" 2>/dev/null || true
  wait "$SAMPLER_PID" 2>/dev/null || true
}
trap cleanup EXIT

# Monitorowanie co 5s aż oba kolektory dostarczą 100% swoich TARGET_PER_SIDE wierszy do OpenSearch
BASE_JAVA=$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['by_collector'].get('java-poller', 0))" "$BEFORE_JSON")
BASE_T1=$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['by_collector'].get('logstash-tier1', 0))" "$BEFORE_JSON")
BASE_T2=$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['by_collector'].get('logstash-tier2', 0))" "$BEFORE_JSON")
BASE_LS=$(( BASE_T1 + BASE_T2 ))

JAVA_FIRST_TS=""
JAVA_WAL_DONE_TS=""
JAVA_DONE_TS=""
LS_FIRST_TS=""
LS_DONE_TS=""
PREV_JAVA=0
PREV_LS=0
PREV_ELAPSED=0

printf "  %5s | %18s | %18s | %28s\n" "Czas" "Java Poller (OS)" "Logstash (OS)" "Java WAL (fetch/wal/ram)"
printf "  %s\n" "-------------------------------------------------------------------------------"

while true; do
  sleep 5
  NOW=$(date +%s)
  ELAPSED=$(( NOW - T_START ))
  DT=$(( ELAPSED - PREV_ELAPSED ))
  [ "$DT" -lt 1 ] && DT=1

  CUR_JSON="$(get_counts 2>/dev/null || echo "$BEFORE_JSON")"
  read -r CUR_JAVA CUR_T1 CUR_T2 <<<"$(python3 -c "
import json,sys
c = json.loads(sys.argv[1])['by_collector']
print(c.get('java-poller',0), c.get('logstash-tier1',0), c.get('logstash-tier2',0))
" "$CUR_JSON")"

  D_JAVA=$(( CUR_JAVA - BASE_JAVA ))
  D_T1=$(( CUR_T1 - BASE_T1 ))
  D_T2=$(( CUR_T2 - BASE_T2 ))
  D_LS=$(( D_T1 + D_T2 ))

  JAVA_INST_EPS=$(( (D_JAVA - PREV_JAVA) / DT ))
  LS_INST_EPS=$(( (D_LS - PREV_LS) / DT ))

  # Odczyt /status z java-poller
  read -r J_FETCHED J_SENT J_WAL_MB J_RAM_CACHED J_QUEUED <<<"$(curl -sf http://localhost:8081/status 2>/dev/null | python3 -c "
import json,sys
try:
    s = json.load(sys.stdin)
    b = s['buffer']
    fetched = sum(d['total_fetched'] for d in s['databases'])
    sent = s['sender']['total_sent_events']
    print(fetched, sent, round(b['disk_bytes']/1048576, 1), b['ram_cached_payloads'], b['queued_batches'])
except Exception:
    print(0, 0, 0.0, 0, 0)
")"

  echo "${ELAPSED},${D_JAVA},${D_LS},${D_T1},${D_T2},${J_FETCHED},${J_SENT},${J_WAL_MB},${J_RAM_CACHED},${J_QUEUED}" >> "$SERIES_FILE"

  if [ -z "$JAVA_FIRST_TS" ] && [ "$D_JAVA" -gt 0 ]; then JAVA_FIRST_TS=$ELAPSED; fi
  if [ -z "$JAVA_WAL_DONE_TS" ] && [ "$J_FETCHED" -ge "$TARGET_PER_SIDE" ]; then JAVA_WAL_DONE_TS=$ELAPSED; fi
  if [ -z "$JAVA_DONE_TS" ] && [ "$D_JAVA" -ge "$TARGET_PER_SIDE" ]; then JAVA_DONE_TS=$ELAPSED; fi

  if [ -z "$LS_FIRST_TS" ] && [ "$D_LS" -gt 0 ]; then LS_FIRST_TS=$ELAPSED; fi
  if [ -z "$LS_DONE_TS" ] && [ "$D_LS" -ge "$TARGET_PER_SIDE" ]; then LS_DONE_TS=$ELAPSED; fi

  printf "  %4ds | %8d (%5d/s) | %8d (%5d/s) | f=%7d wal=%5sMB ram=%3d q=%4d\n" \
    "$ELAPSED" "$D_JAVA" "$JAVA_INST_EPS" "$D_LS" "$LS_INST_EPS" "$J_FETCHED" "$J_WAL_MB" "$J_RAM_CACHED" "$J_QUEUED"

  PREV_JAVA=$D_JAVA
  PREV_LS=$D_LS
  PREV_ELAPSED=$ELAPSED

  if [ -n "$JAVA_DONE_TS" ] && [ -n "$LS_DONE_TS" ]; then
    break
  fi
  if [ "$ELAPSED" -ge "$MAX_WAIT_SEC" ]; then
    echo "  [WARN] Osiągnięto limit czasu ${MAX_WAIT_SEC}s przed pełnym drenażem."
    break
  fi
done

# 3 sekundy na końcowy refresh OpenSearch
sleep 3
cleanup
AFTER_JSON="$(get_counts)"

echo ""
echo "=== [5/5] RAPORT BENCHMARKU FULL-THROTTLE DRAIN (${TARGET_PER_SIDE} wierszy/kolektor) ==="
python3 - "$BEFORE_JSON" "$AFTER_JSON" "$STATS_FILE" "$SERIES_FILE" \
  "${TARGET_PER_SIDE}" "${JAVA_FIRST_TS:-0}" "${JAVA_WAL_DONE_TS:-0}" "${JAVA_DONE_TS:-0}" \
  "${LS_FIRST_TS:-0}" "${LS_DONE_TS:-0}" <<'PY'
import sys, json, re, csv
from collections import defaultdict

before = json.loads(sys.argv[1])
after = json.loads(sys.argv[2])
stats_file, series_file = sys.argv[3], sys.argv[4]
target = int(sys.argv[5])
j_first, j_wal_done, j_done = int(sys.argv[6]), int(sys.argv[7]), int(sys.argv[8])
l_first, l_done = int(sys.argv[9]), int(sys.argv[10])

def diff_map(a, b):
    return {k: b.get(k, 0) - a.get(k, 0) for k in sorted(set(a) | set(b))}

d_coll = diff_map(before["by_collector"], after["by_collector"])
d_vec = diff_map(before["by_vector"], after["by_vector"])
d_db = diff_map(before["by_db"], after["by_db"])

java_docs = d_coll.get("java-poller", 0)
ls_t1 = d_coll.get("logstash-tier1", 0)
ls_t2 = d_coll.get("logstash-tier2", 0)
ls_docs = ls_t1 + ls_t2
tot_docs = java_docs + ls_docs

# Analiza serii czasowej (peak EPS, max WAL, max RAM cached)
rows = list(csv.DictReader(open(series_file)))
j_peak_eps = 0.0
l_peak_eps = 0.0
j_fetch_peak = 0.0
max_wal_mb = 0.0
max_ram_cached = 0
max_queued = 0
for i in range(1, len(rows)):
    dt = max(1, int(rows[i]["elapsed_s"]) - int(rows[i-1]["elapsed_s"]))
    j_eps = (int(rows[i]["java_os"]) - int(rows[i-1]["java_os"])) / dt
    l_eps = (int(rows[i]["ls_os"]) - int(rows[i-1]["ls_os"])) / dt
    f_eps = (int(rows[i]["java_fetched"]) - int(rows[i-1]["java_fetched"])) / dt
    j_peak_eps = max(j_peak_eps, j_eps)
    l_peak_eps = max(l_peak_eps, l_eps)
    j_fetch_peak = max(j_fetch_peak, f_eps)
for r in rows:
    max_wal_mb = max(max_wal_mb, float(r["java_wal_mb"]))
    max_ram_cached = max(max_ram_cached, int(r["java_ram_cached"]))
    max_queued = max(max_queued, int(r["java_queued"]))

j_active_s = max(1, j_done - max(0, j_first - 5)) if j_done > 0 else max(1, int(rows[-1]["elapsed_s"]))
l_active_s = max(1, l_done - max(0, l_first - 5)) if l_done > 0 else max(1, int(rows[-1]["elapsed_s"]))

print(f"\n--- Czasy opróżnienia i przepustowość (cel: {target:,} dok. na stronę) ---")
print(f"  Java 21 Poller (4 PDB) :")
print(f"    - Dostarczono do OpenSearch : +{java_docs:,} dok.")
print(f"    - Odczyt Oracle -> WAL      : 100% w {j_wal_done}s ({target/max(1,j_wal_done):,.1f} śr. EPS, peak {j_fetch_peak:,.0f} EPS)")
print(f"    - Max bufor WAL na dysku    : {max_wal_mb:.1f} MB | max queued_batches={max_queued} | max ram_cached_payloads={max_ram_cached}")
print(f"    - E2E do OpenSearch (total) : {j_done}s ({java_docs/max(1,j_done):,.1f} śr. EPS, peak {j_peak_eps:,.0f} EPS)")
print(f"    - E2E aktywne okno          : ~{j_active_s}s ({java_docs/j_active_s:,.1f} śr. EPS)")

print(f"  Logstash TOTAL (4 PDB) :")
print(f"    - Dostarczono do OpenSearch : +{ls_docs:,} dok. (tier1: +{ls_t1:,}, tier2: +{ls_t2:,})")
print(f"    - Pierwszy wpis po starcie  : {l_first}s (czas bootu JVM/JRuby)")
print(f"    - E2E do OpenSearch (total) : {l_done}s ({ls_docs/max(1,l_done):,.1f} śr. EPS, peak {l_peak_eps:,.0f} EPS)")
print(f"    - E2E aktywne okno (po boocie): ~{l_active_s}s ({ls_docs/l_active_s:,.1f} śr. EPS)")

print(f"\n--- Rozkład na 3 węzły Vectora (przez HAProxy) ---")
for k, v in d_vec.items():
    print(f"  {k:12s} : +{v:>9,d} dok. ({v/max(tot_docs,1)*100:5.2f}%)")

print(f"\n--- Rozkład per baza PDB ---")
for k, v in d_db.items():
    print(f"  {k:14s} : +{v:>9,d} dok.")

def parse_mib(s):
    m = re.match(r"([0-9.]+)\s*(KiB|MiB|GiB|B)", s.strip())
    if not m: return 0.0
    val, unit = float(m.group(1)), m.group(2)
    return {"B": val/(1024*1024), "KiB": val/1024, "MiB": val, "GiB": val*1024}[unit]

# Próbki zasobów: całe okno oraz aktywne okno danej usługi
all_cpu, all_mem = defaultdict(list), defaultdict(list)
act_cpu, act_mem = defaultdict(list), defaultdict(list)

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
        all_cpu[name].append(c)
        all_mem[name].append(m)
        if name == "loglab-java-poller" and (j_done == 0 or t_s <= j_done):
            act_cpu[name].append(c); act_mem[name].append(m)
        elif name in ("loglab-logstash-tier1", "loglab-logstash-tier2") and (l_done == 0 or t_s <= l_done):
            act_cpu[name].append(c); act_mem[name].append(m)

print("\n--- Zużycie zasobów (cały test, próbkowanie co 5s, docker stats) ---")
print(f"  {'Kontener':24s} | {'Śr. CPU%':>9s} | {'Max CPU%':>9s} | {'Śr. RAM':>11s} | {'Max RAM':>11s}")
print("  " + "-" * 76)
for name in sorted(all_cpu):
    cs, ms = all_cpu[name], all_mem[name]
    print(f"  {name:24s} | {sum(cs)/len(cs):8.1f}% | {max(cs):8.1f}% | {sum(ms)/len(ms):7.1f} MiB | {max(ms):7.1f} MiB")

if act_cpu["loglab-java-poller"] and act_cpu["loglab-logstash-tier1"] and act_cpu["loglab-logstash-tier2"]:
    jc = sum(act_cpu["loglab-java-poller"]) / len(act_cpu["loglab-java-poller"])
    jm = sum(act_mem["loglab-java-poller"]) / len(act_mem["loglab-java-poller"])
    lc = (sum(act_cpu["loglab-logstash-tier1"]) / len(act_cpu["loglab-logstash-tier1"])
          + sum(act_cpu["loglab-logstash-tier2"]) / len(act_cpu["loglab-logstash-tier2"]))
    lm = (sum(act_mem["loglab-logstash-tier1"]) / len(act_mem["loglab-logstash-tier1"])
          + sum(act_mem["loglab-logstash-tier2"]) / len(act_mem["loglab-logstash-tier2"]))
    j_eps_act = java_docs / j_active_s
    l_eps_act = ls_docs / l_active_s
    print("\n--- Porównanie w aktywnym oknie drenażu każdego kolektora ---")
    print(f"  Aktywne EPS : Java = {j_eps_act:8,.1f} EPS | Logstash = {l_eps_act:8,.1f} EPS ({j_eps_act/max(1,l_eps_act):.2f}x)")
    print(f"  Średni RAM  : Java = {jm:7.1f} MiB  | Logstash = {lm:7.1f} MiB  ({lm/max(1,jm):.1f}x mniej RAM dla Javy)")
    print(f"  Średnie CPU : Java = {jc:7.1f}%     | Logstash = {lc:7.1f}%     ({lc/max(0.1,jc):.1f}x mniej CPU dla Javy)")
    print(f"  EPS/100 MiB : Java = {j_eps_act/(jm/100):8,.1f}     | Logstash = {l_eps_act/(lm/100):8,.1f}")
PY

echo ""
echo "=== Wznawianie standardowego generatora ciągłego ==="
docker compose start log-generator >/dev/null

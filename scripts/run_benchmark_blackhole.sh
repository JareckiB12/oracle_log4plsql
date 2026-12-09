#!/usr/bin/env bash
set -euo pipefail

# Benchmark czystego sufitu wydajności pollerów (Pre-Fill + Vector BLACKHOLE):
# 1. Zatrzymuje generator i oba pollery.
# 2. Tymczasowo przełącza vector-1/2/3 na sink `blackhole` (bez narzutu VRL, dysku i OpenSearch).
# 3. Zapełnia 8 baz PDB po ROWS_PER_DB wierszy (domyślnie 250 000/PDB = 1 000 000 na kolektor).
# 4. Uruchamia jednocześnie java-poller oraz logstash-tier1 + logstash-tier2 i co 2s mierzy:
#    - dokładną liczbę zdarzeń potwierdzonych HTTP 200 OK (Java /status, Logstash _node/stats, Vector /metrics),
#    - czas opróżnienia (wall-clock + aktywne okno po starcie JVM/JRuby), peak EPS i śr. EPS,
#    - zużycie CPU i RAM (docker stats co 2s).
# 5. W `trap EXIT` zawsze przywraca standardową konfigurację E2E Vectora (OpenSearch) i wznawia log-generator.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

ROWS_PER_DB="${1:-250000}"
TARGET_PER_SIDE=$(( ROWS_PER_DB * 4 ))
MAX_WAIT_SEC="${2:-300}"
STATS_FILE="/tmp/loglab_blackhole_stats.csv"
SERIES_FILE="/tmp/loglab_blackhole_series.csv"

set -a
set -f
# shellcheck disable=SC1091
[ -f .env ] && source .env
set +f
set +a

SAMPLER_PID=""
VECTOR_SWITCHED=0

cleanup() {
  if [ -n "$SAMPLER_PID" ]; then
    kill "$SAMPLER_PID" 2>/dev/null || true
    wait "$SAMPLER_PID" 2>/dev/null || true
  fi
  if [ "$VECTOR_SWITCHED" -eq 1 ]; then
    echo ""
    echo "=== Przywracanie produkcyjnej konfiguracji E2E Vectora (VRL + OpenSearch) ==="
    docker compose --profile both up -d vector-1 vector-2 vector-3 >/dev/null
    sleep 4
    VECTOR_SWITCHED=0
  fi
  echo "=== Wznawianie standardowego generatora ciągłego ==="
  docker compose start log-generator >/dev/null || true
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

get_logstash_out() {
  local port="$1"
  (curl -sf "http://localhost:${port}/_node/stats/pipelines" 2>/dev/null || true) | python3 -c "
import json, sys
try:
    d = json.load(sys.stdin)
    tot = sum(p.get('events', {}).get('out', 0) for p in d.get('pipelines', {}).values())
    print(int(tot))
except Exception:
    print(0)
"
}

echo "=== [1/6] Wstrzymywanie generatora i opróżnienie bieżącej końcówki (5s) ==="
docker compose stop log-generator >/dev/null
sleep 5

echo "=== [2/6] Zatrzymywanie java-poller, logstash-tier1 i logstash-tier2 ==="
docker compose --profile both stop java-poller logstash-tier1 logstash-tier2 >/dev/null
sleep 2

echo "=== [3/6] Tymczasowe przełączenie vector-1/2/3 na konfigurację BLACKHOLE ==="
docker compose -f docker-compose.yml -f vector/docker-compose.blackhole.yml --profile both up -d vector-1 vector-2 vector-3 >/dev/null
VECTOR_SWITCHED=1
for i in $(seq 1 20); do
  if curl -sf http://localhost:8686/health >/dev/null && curl -sf http://localhost:8687/health >/dev/null && curl -sf http://localhost:8688/health >/dev/null; then
    echo "  vector-1/2/3 healthy w trybie BLACKHOLE."
    break
  fi
  sleep 1
done

echo ""
echo "=== [4/6] Pre-fill 8 baz PDB (${ROWS_PER_DB} wierszy/PDB = ${TARGET_PER_SIDE} na kolektor) ==="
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
echo "=== [5/6] START równoczesnego drenażu BLACKHOLE (java-poller vs logstash-tier1 + logstash-tier2) ==="
rm -f "$STATS_FILE" "$SERIES_FILE"
echo "elapsed_s,java_sent,java_fetched,ls_total,ls_t1,ls_t2,java_wal_mb,java_ram_cached,java_queued" > "$SERIES_FILE"

T_START=$(date +%s)
docker compose --profile both start java-poller logstash-tier1 logstash-tier2 >/dev/null

(
  while true; do
    ELAPSED=$(( $(date +%s) - T_START ))
    docker stats --no-stream --format "${ELAPSED},{{.Name}},{{.CPUPerc}},{{.MemUsage}}" \
      loglab-java-poller loglab-logstash-tier1 loglab-logstash-tier2 \
      loglab-haproxy loglab-vector-1 loglab-vector-2 loglab-vector-3 \
      loglab-oracle >> "$STATS_FILE" 2>/dev/null || true
    sleep 2
  done
) &
SAMPLER_PID=$!

JAVA_FIRST_TS=""
JAVA_WAL_DONE_TS=""
JAVA_DONE_TS=""
LS_FIRST_TS=""
LS_DONE_TS=""
PREV_JAVA=0
PREV_LS=0
PREV_ELAPSED=0

printf "  %5s | %19s | %19s | %28s\n" "Czas" "Java Poller (ACK)" "Logstash (ACK)" "Java WAL (fetch/wal/ram)"
printf "  %s\n" "--------------------------------------------------------------------------------"

while true; do
  sleep 2
  NOW=$(date +%s)
  ELAPSED=$(( NOW - T_START ))
  DT=$(( ELAPSED - PREV_ELAPSED ))
  [ "$DT" -lt 1 ] && DT=1

  read -r J_FETCHED J_SENT J_WAL_MB J_RAM_CACHED J_QUEUED <<<"$((curl -sf http://localhost:8081/status 2>/dev/null || true) | python3 -c "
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

  LS_T1="$(get_logstash_out 9601)"
  LS_T2="$(get_logstash_out 9602)"
  LS_TOT=$(( LS_T1 + LS_T2 ))

  JAVA_INST_EPS=$(( (J_SENT - PREV_JAVA) / DT ))
  LS_INST_EPS=$(( (LS_TOT - PREV_LS) / DT ))

  echo "${ELAPSED},${J_SENT},${J_FETCHED},${LS_TOT},${LS_T1},${LS_T2},${J_WAL_MB},${J_RAM_CACHED},${J_QUEUED}" >> "$SERIES_FILE"

  if [ -z "$JAVA_FIRST_TS" ] && [ "$J_SENT" -gt 0 ]; then JAVA_FIRST_TS=$ELAPSED; fi
  if [ -z "$JAVA_WAL_DONE_TS" ] && [ "$J_FETCHED" -ge "$TARGET_PER_SIDE" ]; then JAVA_WAL_DONE_TS=$ELAPSED; fi
  if [ -z "$JAVA_DONE_TS" ] && [ "$J_SENT" -ge "$TARGET_PER_SIDE" ]; then JAVA_DONE_TS=$ELAPSED; fi

  if [ -z "$LS_FIRST_TS" ] && [ "$LS_TOT" -gt 0 ]; then LS_FIRST_TS=$ELAPSED; fi
  if [ -z "$LS_DONE_TS" ] && [ "$LS_TOT" -ge "$TARGET_PER_SIDE" ]; then LS_DONE_TS=$ELAPSED; fi

  printf "  %4ds | %8d (%6d/s) | %8d (%6d/s) | f=%7d wal=%5sMB ram=%3d q=%4d\n" \
    "$ELAPSED" "$J_SENT" "$JAVA_INST_EPS" "$LS_TOT" "$LS_INST_EPS" "$J_FETCHED" "$J_WAL_MB" "$J_RAM_CACHED" "$J_QUEUED"

  PREV_JAVA=$J_SENT
  PREV_LS=$LS_TOT
  PREV_ELAPSED=$ELAPSED

  if [ -n "$JAVA_DONE_TS" ] && [ -n "$LS_DONE_TS" ]; then
    break
  fi
  if [ "$ELAPSED" -ge "$MAX_WAIT_SEC" ]; then
    echo "  [WARN] Osiągnięto limit czasu ${MAX_WAIT_SEC}s."
    break
  fi
done

sleep 2
kill "$SAMPLER_PID" 2>/dev/null || true
wait "$SAMPLER_PID" 2>/dev/null || true
SAMPLER_PID=""

VEC_JSON="$(get_vector_blackhole_counts)"

echo ""
echo "=== [6/6] RAPORT BENCHMARKU VECTOR BLACKHOLE (${TARGET_PER_SIDE} wierszy/kolektor) ==="
python3 - "$VEC_JSON" "$STATS_FILE" "$SERIES_FILE" \
  "${TARGET_PER_SIDE}" "${JAVA_FIRST_TS:-0}" "${JAVA_WAL_DONE_TS:-0}" "${JAVA_DONE_TS:-0}" \
  "${LS_FIRST_TS:-0}" "${LS_DONE_TS:-0}" <<'PY'
import sys, json, re, csv
from collections import defaultdict

vec_counts = json.loads(sys.argv[1])
stats_file, series_file = sys.argv[2], sys.argv[3]
target = int(sys.argv[4])
j_first, j_wal_done, j_done = int(sys.argv[5]), int(sys.argv[6]), int(sys.argv[7])
l_first, l_done = int(sys.argv[8]), int(sys.argv[9])

rows = list(csv.DictReader(open(series_file)))
last = rows[-1]
java_sent = int(last["java_sent"])
ls_tot = int(last["ls_total"])
ls_t1 = int(last["ls_t1"])
ls_t2 = int(last["ls_t2"])

j_peak_eps = 0.0
l_peak_eps = 0.0
j_fetch_peak = 0.0
max_wal_mb = 0.0
max_ram_cached = 0
max_queued = 0
for i in range(1, len(rows)):
    dt = max(1, int(rows[i]["elapsed_s"]) - int(rows[i-1]["elapsed_s"]))
    j_peak_eps = max(j_peak_eps, (int(rows[i]["java_sent"]) - int(rows[i-1]["java_sent"])) / dt)
    l_peak_eps = max(l_peak_eps, (int(rows[i]["ls_total"]) - int(rows[i-1]["ls_total"])) / dt)
    j_fetch_peak = max(j_fetch_peak, (int(rows[i]["java_fetched"]) - int(rows[i-1]["java_fetched"])) / dt)
for r in rows:
    max_wal_mb = max(max_wal_mb, float(r["java_wal_mb"]))
    max_ram_cached = max(max_ram_cached, int(r["java_ram_cached"]))
    max_queued = max(max_queued, int(r["java_queued"]))

j_active_s = max(1, j_done - max(0, j_first - 2)) if j_done > 0 else max(1, int(last["elapsed_s"]))
l_active_s = max(1, l_done - max(0, l_first - 2)) if l_done > 0 else max(1, int(last["elapsed_s"]))

print(f"\n--- Czasy opróżnienia i czysta wydajność (Vector BLACKHOLE, cel: {target:,}/kolektor) ---")
print(f"  Java 21 Poller (4 PDB) :")
print(f"    - Potwierdzone HTTP 200 OK   : {java_sent:,} zdarzeń")
print(f"    - Odczyt Oracle -> WAL       : 100% w {j_wal_done}s ({target/max(1,j_wal_done):,.1f} śr. EPS, peak {j_fetch_peak:,.0f} EPS)")
print(f"    - Max bufor WAL na dysku     : {max_wal_mb:.1f} MB | max queued={max_queued} | max ram_cached={max_ram_cached}")
print(f"    - Drenaż total (od startu)   : {j_done}s ({java_sent/max(1,j_done):,.1f} śr. EPS, peak {j_peak_eps:,.0f} EPS)")
print(f"    - Aktywne okno drenażu       : ~{j_active_s}s ({java_sent/j_active_s:,.1f} śr. EPS)")

print(f"  Logstash TOTAL (4 PDB) :")
print(f"    - Potwierdzone HTTP 200 OK   : {ls_tot:,} zdarzeń (tier1: {ls_t1:,}, tier2: {ls_t2:,})")
print(f"    - Pierwszy wpis po starcie   : {l_first}s (czas bootu JVM/JRuby)")
print(f"    - Drenaż total (od startu)   : {l_done}s ({ls_tot/max(1,l_done):,.1f} śr. EPS, peak {l_peak_eps:,.0f} EPS)")
print(f"    - Aktywne okno (po boocie)   : ~{l_active_s}s ({ls_tot/l_active_s:,.1f} śr. EPS)")

vec_tot = sum(vec_counts.values())
print(f"\n--- Zdarzenia odebrane przez 3 węzły Vectora (blackhole_bench, łącznie {vec_tot:,}) ---")
for k, v in sorted(vec_counts.items()):
    print(f"  {k:12s} : {v:>10,d} zdarzeń ({v/max(1,vec_tot)*100:5.2f}%)")

def parse_mib(s):
    m = re.match(r"([0-9.]+)\s*(KiB|MiB|GiB|B)", s.strip())
    if not m: return 0.0
    val, unit = float(m.group(1)), m.group(2)
    return {"B": val/(1024*1024), "KiB": val/1024, "MiB": val, "GiB": val*1024}[unit]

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
        all_cpu[name].append(c); all_mem[name].append(m)
        if name == "loglab-java-poller" and (j_done == 0 or t_s <= j_done):
            act_cpu[name].append(c); act_mem[name].append(m)
        elif name in ("loglab-logstash-tier1", "loglab-logstash-tier2") and (l_done == 0 or (t_s >= max(0, l_first - 2) and t_s <= l_done)):
            act_cpu[name].append(c); act_mem[name].append(m)

print("\n--- Zużycie zasobów (cały test, próbkowanie co 2s, docker stats) ---")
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
    j_eps_act = java_sent / j_active_s
    l_eps_act = ls_tot / l_active_s
    print("\n--- Porównanie w aktywnym oknie drenażu BLACKHOLE ---")
    print(f"  Aktywne EPS : Java = {j_eps_act:9,.1f} EPS | Logstash = {l_eps_act:9,.1f} EPS ({j_eps_act/max(1,l_eps_act):.2f}x szybciej Java)")
    print(f"  Peak EPS    : Java = {j_peak_eps:9,.0f} EPS | Logstash = {l_peak_eps:9,.0f} EPS")
    print(f"  Średni RAM  : Java = {jm:7.1f} MiB  | Logstash = {lm:7.1f} MiB  ({lm/max(1,jm):.1f}x mniej RAM dla Javy)")
    print(f"  Średnie CPU : Java = {jc:7.1f}%     | Logstash = {lc:7.1f}%     ({lc/max(0.1,jc):.1f}x mniej CPU dla Javy)")
    print(f"  EPS/100 MiB : Java = {j_eps_act/(jm/100):9,.1f}     | Logstash = {l_eps_act/(lm/100):9,.1f} ({(j_eps_act/jm)/(l_eps_act/lm):.1f}x wyższa)")
    print(f"  EPS/1 rdzeń : Java = {j_eps_act/(jc/100):9,.0f}     | Logstash = {l_eps_act/(lc/100):9,.0f} ({(j_eps_act/jc)/(l_eps_act/lc):.1f}x wyższa)")
PY

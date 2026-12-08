#!/usr/bin/env bash
set -euo pipefail

# 5-minutowy benchmark maksymalnego obciążenia:
# - 4 bazy PDB obsługiwane przez Logstash (logstash-tier1 + logstash-tier2)
# - 4 bazy PDB obsługiwane przez Java 21 Poller (java-poller)
# Próbkuje co 10s zużycie CPU i RAM (docker stats) oraz zlicza dostarczone zdarzenia
# w OpenSearch Data Streams po opróżnieniu buforów.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

DURATION="${1:-300}"
STATS_FILE="/tmp/loglab_benchmark_stats.csv"

set -a
set -f
# shellcheck disable=SC1091
[ -f .env ] && source .env
set +f
set +a

get_collector_counts() {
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
d = json.loads(urllib.request.urlopen(req, timeout=10).read())
print(json.dumps({
    'total': d['hits']['total']['value'],
    'by_collector': {b['key']: b['doc_count'] for b in d['aggregations']['by_collector']['buckets']},
    'by_vector': {b['key']: b['doc_count'] for b in d['aggregations']['by_vector']['buckets']},
    'by_db': {b['key']: b['doc_count'] for b in d['aggregations']['by_db']['buckets']},
}))
"
}

echo "=== [1/5] Wstrzymywanie zwykłego generatora (dla 100% symetrycznego obciążenia) ==="
docker compose stop log-generator >/dev/null
sleep 4

echo "=== [2/5] Zapisywanie stanu początkowego OpenSearch ==="
BEFORE_JSON="$(get_collector_counts)"
echo "  BEFORE: $BEFORE_JSON"

echo "=== [3/5] Start ${DURATION}-sekundowego benchmarku maksymalnego obciążenia + próbkowanie docker stats ==="
rm -f "$STATS_FILE"

# Tłowe próbkowanie docker stats co 10s
(
  END_TS=$(( $(date +%s) + DURATION + 25 ))
  while [ "$(date +%s)" -lt "$END_TS" ]; do
    TS="$(date +%H:%M:%S)"
    docker stats --no-stream --format "${TS},{{.Name}},{{.CPUPerc}},{{.MemUsage}}" \
      loglab-java-poller loglab-logstash-tier1 loglab-logstash-tier2 \
      loglab-haproxy loglab-vector-1 loglab-vector-2 loglab-vector-3 \
      loglab-oracle loglab-opensearch >> "$STATS_FILE" 2>/dev/null || true
    sleep 10
  done
) &
SAMPLER_PID=$!

# Uruchomienie 8-wątkowego obciążenia w jednorazowym kontenerze (obraz log-generator ma już oracledb)
docker run --rm \
  --network oracle_log4plsql_loglab-net \
  -e ORACLE_HOST=oracle \
  -e ORACLE_PORT=1521 \
  -e ORACLE_USER=LOG4PLSQL \
  -e ORACLE_PASSWORD="${LOG4PLSQL_PASSWORD:-Log4PlsqlPass123}" \
  -e INVENTORY_PATH=/inventory/databases.json \
  -v "$PWD/inventory:/inventory:ro" \
  -v "$PWD/scripts/benchmark_load.py:/app/benchmark_load.py:ro" \
  --entrypoint python3 \
  oracle_log4plsql-log-generator \
  -u /app/benchmark_load.py --duration "$DURATION" --batch-size 250 --max-rows-per-db 400000

echo ""
echo "=== [4/5] Oczekiwanie 25s na opróżnienie buforów (commit lag 2s + WAL + OpenSearch refresh) ==="
sleep 25
kill "$SAMPLER_PID" 2>/dev/null || true
wait "$SAMPLER_PID" 2>/dev/null || true

AFTER_JSON="$(get_collector_counts)"
echo "  AFTER : $AFTER_JSON"

echo ""
echo "=== [5/5] RAPORT BENCHMARKU (${DURATION}s): LOGSTASH vs JAVA 21 POLLER ==="
docker run --rm \
  -v "$STATS_FILE:/tmp/stats.csv:ro" \
  python:3.12-slim \
  python3 -c '
import sys, json, re
from collections import defaultdict

before = json.loads(sys.argv[1])
after = json.loads(sys.argv[2])
dur = float(sys.argv[3])

def diff_map(a, b):
    keys = sorted(set(a) | set(b))
    return {k: b.get(k, 0) - a.get(k, 0) for k in keys}

d_coll = diff_map(before["by_collector"], after["by_collector"])
d_vec = diff_map(before["by_vector"], after["by_vector"])
d_db = diff_map(before["by_db"], after["by_db"])

java_docs = d_coll.get("java-poller", 0)
ls_t1 = d_coll.get("logstash-tier1", 0)
ls_t2 = d_coll.get("logstash-tier2", 0)
ls_docs = ls_t1 + ls_t2
tot_docs = java_docs + ls_docs

print(f"\n--- Dostarczone do OpenSearch w czasie testu ({int(dur)}s + drain) ---")
print(f"  Java 21 Poller (4 PDB)            : +{java_docs:>9d} dok. ({java_docs/dur:7.1f} śr. EPS)")
print(f"  Logstash TOTAL (4 PDB)            : +{ls_docs:>9d} dok. ({ls_docs/dur:7.1f} śr. EPS)")
print(f"    - logstash-tier1 (1 PDB)        : +{ls_t1:>9d} dok.")
print(f"    - logstash-tier2 (3 PDB)        : +{ls_t2:>9d} dok.")
print(f"  Łącznie dostarczono do OpenSearch : +{tot_docs:>9d} dok. ({tot_docs/dur:7.1f} śr. EPS)")

print("\n--- Rozkład na 3 węzły Vectora (przez HAProxy) ---")
for k, v in d_vec.items():
    print(f"  {k:12s} : +{v:>9d} dok. ({v/max(tot_docs,1)*100:5.2f}%)")

print("\n--- Rozkład per baza PDB (dostarczone do OpenSearch) ---")
for k, v in d_db.items():
    print(f"  {k:14s} : +{v:>9d} dok. ({v/dur:6.1f} EPS)")

def parse_mib(s):
    m = re.match(r"([0-9.]+)\s*(KiB|MiB|GiB|B)", s.strip())
    if not m:
        return 0.0
    val, unit = float(m.group(1)), m.group(2)
    return {"B": val/(1024*1024), "KiB": val/1024, "MiB": val, "GiB": val*1024}[unit]

cpu_samples = defaultdict(list)
mem_samples = defaultdict(list)
with open("/tmp/stats.csv") as fh:
    for line in fh:
        parts = line.strip().split(",")
        if len(parts) < 4:
            continue
        _, name, cpu_s, mem_s = parts[0], parts[1], parts[2], parts[3]
        try:
            cpu_samples[name].append(float(cpu_s.replace("%", "")))
            mem_samples[name].append(parse_mib(mem_s.split("/")[0]))
        except Exception:
            pass

print("\n--- Zużycie zasobów podczas testu (próbkowanie co 10s, docker stats) ---")
print(f"  {\"Kontener\":24s} | {\"Śr. CPU%\":>9s} | {\"Max CPU%\":>9s} | {\"Śr. RAM\":>11s} | {\"Max RAM\":>11s}")
print("  " + "-" * 76)
for name in sorted(cpu_samples):
    cs = cpu_samples[name]
    ms = mem_samples[name]
    print(f"  {name:24s} | {sum(cs)/len(cs):8.1f}% | {max(cs):8.1f}% | {sum(ms)/len(ms):7.1f} MiB | {max(ms):7.1f} MiB")

if "loglab-java-poller" in mem_samples and "loglab-logstash-tier1" in mem_samples and "loglab-logstash-tier2" in mem_samples:
    j_mem = sum(mem_samples["loglab-java-poller"]) / len(mem_samples["loglab-java-poller"])
    l_mem = (sum(mem_samples["loglab-logstash-tier1"]) / len(mem_samples["loglab-logstash-tier1"])
             + sum(mem_samples["loglab-logstash-tier2"]) / len(mem_samples["loglab-logstash-tier2"]))
    j_cpu = sum(cpu_samples["loglab-java-poller"]) / len(cpu_samples["loglab-java-poller"])
    l_cpu = (sum(cpu_samples["loglab-logstash-tier1"]) / len(cpu_samples["loglab-logstash-tier1"])
             + sum(cpu_samples["loglab-logstash-tier2"]) / len(cpu_samples["loglab-logstash-tier2"]))
    print("\n--- Zestawienie bezpośrednie: Java 21 Poller vs Logstash (Tier1+Tier2) ---")
    print(f"  Średni RAM : Java Poller = {j_mem:6.1f} MiB | Logstash (2 inst.) = {l_mem:7.1f} MiB ({l_mem/max(j_mem,1):.1f}x mniej RAM dla Javy)")
    print(f"  Średni CPU : Java Poller = {j_cpu:6.1f}%    | Logstash (2 inst.) = {l_cpu:6.1f}%    ({l_cpu/max(j_cpu,0.1):.1f}x mniej CPU dla Javy)")
    print(f"  Efektywność: Java Poller = {(java_docs/dur)/(j_mem/100):6.1f} EPS/100MiB | Logstash = {(ls_docs/dur)/(l_mem/100):6.1f} EPS/100MiB")
' "$BEFORE_JSON" "$AFTER_JSON" "$DURATION"

echo ""
echo "=== Wznawianie standardowego generatora ciągłego ==="
docker compose start log-generator >/dev/null
rm -f "$STATS_FILE"

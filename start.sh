#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

BUILD_FLAG=""
POLLER_MODE="both"

while [ $# -gt 0 ]; do
  case "$1" in
    --build|-b)
      BUILD_FLAG="--build"
      shift
      ;;
    --poller|-p)
      POLLER_MODE="${2:-}"
      if [[ ! "$POLLER_MODE" =~ ^(both|java|logstash)$ ]]; then
        echo "[BŁĄD] Nieprawidłowy tryb --poller: '$POLLER_MODE'. Dozwolone: both | java | logstash" >&2
        exit 1
      fi
      shift 2
      ;;
    -h|--help)
      cat <<EOF
Użycie: ./start.sh [--poller both|java|logstash] [--build]

Opcje:
  --poller, -p   Wybór trybu kolektora (domyślnie: both):
                   both     - 4 bazy przez Logstash (tier1+tier2) + 4 bazy przez Java 21 Poller
                   java     - wszystkie 8 baz przez Java 21 Poller
                   logstash - wszystkie 8 baz przez Logstash (tier1+tier2)
  --build, -b    Wymusza przebudowę obrazów Docker (java-poller, logstash, log-generator)
EOF
      exit 0
      ;;
    *)
      echo "Nieznana opcja: $1 (użyj --help)" >&2
      exit 1
      ;;
  esac
done

if ! command -v docker >/dev/null 2>&1; then
  echo "[BŁĄD] Docker nie jest zainstalowany lub niedostępny w PATH." >&2
  exit 1
fi

if [ ! -f .env ]; then
  echo "[start] Brak pliku .env — kopiuję domyślną konfigurację z .env.example"
  cp .env.example .env
fi

set -a
set -f
# shellcheck disable=SC1091
source .env
set +f
set +a

mkdir -p output

# Generowanie konfiguracji Logstash + Java Poller z inventory/databases.json w kontenerze
echo "[start] Generowanie konfiguracji (tryb: ${POLLER_MODE}) z inventory/databases.json..."
docker run --rm \
  -u "$(id -u):$(id -g)" \
  -v "$PWD:/work" \
  -w /work \
  python:3.12-slim \
  python3 /work/scripts/render_configs.py --mode "$POLLER_MODE"

echo "[start] Uruchamianie labu (profil: ${POLLER_MODE}): 8 PDB Oracle -> Pollers -> HAProxy -> 3x Vector -> OpenSearch + Prometheus/Grafana..."
docker compose --profile "$POLLER_MODE" up -d $BUILD_FLAG --remove-orphans

wait_for_healthy() {
  local service="$1"
  local timeout="${2:-180}"
  local elapsed=0

  printf "[start] Oczekiwanie na gotowość usługi %-22s" "$service..."
  while [ "$elapsed" -lt "$timeout" ]; do
    local cid
    cid="$(docker compose --profile "$POLLER_MODE" ps -q "$service" 2>/dev/null || true)"
    if [ -n "$cid" ]; then
      local status
      status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid" 2>/dev/null || echo "starting")"
      if [ "$status" = "healthy" ] || { [ "$status" = "running" ] && [ "$service" = "log-generator" ]; }; then
        echo " OK (${elapsed}s)"
        return 0
      fi
      if [ "$status" = "exited" ] || [ "$status" = "dead" ]; then
        echo " BŁĄD (status: $status)"
        docker compose --profile "$POLLER_MODE" logs --tail=30 "$service"
        return 1
      fi
    fi
    sleep 3
    elapsed=$((elapsed + 3))
  done

  echo " TIMEOUT (${timeout}s)"
  docker compose --profile "$POLLER_MODE" logs --tail=30 "$service"
  return 1
}

wait_for_healthy oracle 480
wait_for_healthy opensearch 180
wait_for_healthy vector-1 90
wait_for_healthy vector-2 90
wait_for_healthy vector-3 90
wait_for_healthy haproxy 60

if [ "$POLLER_MODE" = "logstash" ] || [ "$POLLER_MODE" = "both" ]; then
  wait_for_healthy logstash-tier1 180
  wait_for_healthy logstash-tier2 180
fi
if [ "$POLLER_MODE" = "java" ] || [ "$POLLER_MODE" = "both" ]; then
  wait_for_healthy java-poller 120
fi

wait_for_healthy opensearch-dashboards 180
wait_for_healthy prometheus 90
wait_for_healthy grafana 120
wait_for_healthy log-generator 60

echo "[start] Konfigurowanie Index Pattern 'logs-oracle.log4plsql-*' w OpenSearch Dashboards..."
docker compose exec -T opensearch curl -sf -X POST \
  "http://opensearch-dashboards:5601/api/saved_objects/index-pattern/logs-oracle-log4plsql" \
  -H "osd-xsrf: true" \
  -H "Content-Type: application/json" \
  -d '{"attributes":{"title":"logs-oracle.log4plsql-*","timeFieldName":"@timestamp"}}' \
  >/dev/null 2>&1 || true

cat <<EOF

===============================================================================
  Lab GOTOWY! (profil: ${POLLER_MODE} | 8 PDB | HAProxy + 3x Vector | Monitoring)
===============================================================================
  Grafana (Dashboardy)   : http://localhost:${GRAFANA_PORT:-3000}
  Prometheus             : http://localhost:${PROMETHEUS_PORT:-9092}
  HAProxy Stats UI       : http://localhost:${HAPROXY_STATS_PORT:-8404}/stats
  OpenSearch Dashboards  : http://localhost:${DASHBOARDS_PORT:-5601}/app/discover
  OpenSearch API         : http://localhost:${OPENSEARCH_PORT:-9200}
  Java 21 Poller Status  : http://localhost:${JAVA_POLLER_PORT:-8081}/status  (oraz /metrics)
  Logstash Tier 1 / 2    : http://localhost:${LOGSTASH_TIER1_API_PORT:-9601} | http://localhost:${LOGSTASH_TIER2_API_PORT:-9602}
  Vector APIs (1/2/3)    : :${VECTOR1_API_PORT:-8686} / :${VECTOR2_API_PORT:-8687} / :${VECTOR3_API_PORT:-8688}

  Przydatne skrypty i komendy (100% w kontenerach):
    ./scripts/verify_pipeline.sh                  # Weryfikacja E2E wszystkich 8 PDB, kolektorów i 3 Vectorów
    ./scripts/simulate_haproxy_outage.sh          # Test awarii HAProxy (failover + bufor WAL)
    ./scripts/simulate_db_outage.sh               # Test awarii 1 PDB (izolacja + auto-odzyskiwanie)
    ./scripts/test_java_poller.sh                 # Testy JUnit 5 Java Pollera (WAL, CB, 413, DLQ)
    ./scripts/test_vrl.sh                         # Testy jednostkowe VRL Vectora
    ./stop.sh [--clean|--purge]                   # Zatrzymanie / reset środowiska
===============================================================================
EOF

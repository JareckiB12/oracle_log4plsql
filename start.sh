#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

BUILD_FLAG=""
for arg in "$@"; do
  case "$arg" in
    --build|-b)
      BUILD_FLAG="--build"
      ;;
    -h|--help)
      echo "Użycie: ./start.sh [--build]"
      echo "  --build, -b   Wymusza przebudowę obrazów Docker (logstash, log-generator)"
      exit 0
      ;;
    *)
      echo "Nieznana opcja: $arg (użyj --help)" >&2
      exit 1
      ;;
  esac
done

if ! command -v docker >/dev/null 2>&1; then
  echo "[BŁĄD] Docker nie jest zainstalowany lub niedostępny w PATH." >&2
  exit 1
fi

if ! docker compose version >/dev/null 2>&1; then
  echo "[BŁĄD] Wymagana jest wtyczka 'docker compose' (v2+)." >&2
  exit 1
fi

if [ ! -f .env ]; then
  echo "[start] Brak pliku .env — kopiuję domyślną konfigurację z .env.example"
  cp .env.example .env
fi

# Wczytanie zmiennych bez rozwijania masek plików
set -a
set -f
# shellcheck disable=SC1091
source .env
set +f
set +a

mkdir -p output

# Generowanie konfiguracji Logstash (tier1 + tier2) z inventory/databases.json wyłącznie w kontenerze
echo "[start] Generowanie konfiguracji Logstash (tier1 + tier2) z inventory/databases.json..."
docker run --rm \
  -u "$(id -u):$(id -g)" \
  -v "$PWD:/work" \
  -w /work \
  python:3.12-slim \
  python3 /work/scripts/render_configs.py

echo "[start] Uruchamianie labu: 6 baz Oracle (PDB) -> 2x Logstash -> Vector -> OpenSearch Data Streams..."
docker compose up -d $BUILD_FLAG

wait_for_healthy() {
  local service="$1"
  local timeout="${2:-180}"
  local elapsed=0

  printf "[start] Oczekiwanie na gotowość usługi %-22s" "$service..."
  while [ "$elapsed" -lt "$timeout" ]; do
    local cid
    cid="$(docker compose ps -q "$service" 2>/dev/null || true)"
    if [ -n "$cid" ]; then
      local status
      status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid" 2>/dev/null || echo "starting")"
      if [ "$status" = "healthy" ] || { [ "$status" = "running" ] && [ "$service" = "log-generator" ]; }; then
        echo " OK (${elapsed}s)"
        return 0
      fi
      if [ "$status" = "exited" ] || [ "$status" = "dead" ]; then
        echo " BŁĄD (status: $status)"
        docker compose logs --tail=30 "$service"
        return 1
      fi
    fi
    sleep 3
    elapsed=$((elapsed + 3))
  done

  echo " TIMEOUT (${timeout}s)"
  docker compose logs --tail=30 "$service"
  return 1
}

wait_for_healthy oracle 360
wait_for_healthy opensearch 180
wait_for_healthy vector 90
wait_for_healthy logstash-tier1 180
wait_for_healthy logstash-tier2 180
wait_for_healthy opensearch-dashboards 180
wait_for_healthy log-generator 60

# Automatyczne utworzenie Index Pattern w OpenSearch Dashboards obejmującego prod + uat Data Streams
echo "[start] Konfigurowanie Index Pattern 'logs-oracle.log4plsql-*' w OpenSearch Dashboards..."
docker compose exec -T opensearch curl -sf -X POST \
  "http://opensearch-dashboards:5601/api/saved_objects/index-pattern/logs-oracle-log4plsql" \
  -H "osd-xsrf: true" \
  -H "Content-Type: application/json" \
  -d '{"attributes":{"title":"logs-oracle.log4plsql-*","timeFieldName":"@timestamp"}}' \
  >/dev/null 2>&1 || true

cat <<EOF

===============================================================================
  Lab: 6 baz Oracle (PDB) -> 2x Logstash -> Vector -> OpenSearch Data Streams
===============================================================================
  OpenSearch Dashboards : http://localhost:${DASHBOARDS_PORT:-5601}/app/discover
  OpenSearch API        : http://localhost:${OPENSEARCH_PORT:-9200}
    - Data Stream PROD  : logs-oracle.log4plsql-prod (ERP, PAY, WMS, CRM)
    - Data Stream UAT   : logs-oracle.log4plsql-uat  (RPT, ARCH)
  Vector API (tap/top)  : http://localhost:${VECTOR_API_PORT:-8686}/health
  Logstash Tier 1 API   : http://localhost:${LOGSTASH_TIER1_API_PORT:-9601}/_node/stats/pipelines
  Logstash Tier 2 API   : http://localhost:${LOGSTASH_TIER2_API_PORT:-9602}/_node/stats/pipelines
  Oracle DB (6 PDBs)    : localhost:${ORACLE_PORT:-1521}/<PDB_NAME>

  Przydatne komendy (wszystko działa w kontenerach):
    ./scripts/verify_pipeline.sh                  # Weryfikacja E2E (6 PDB, 2 Logstashe, 2 Data Streamy)
    ./scripts/simulate_db_outage.sh               # Test awarii 1 bazy (izolacja i auto-odzyskiwanie)
    ./scripts/test_vrl.sh                         # Testy jednostkowe parsera VRL
    docker compose exec vector vector top         # Metryki Vectora na żywo
    docker compose exec vector vector tap         # Strumień sparsowanych zdarzeń na żywo
    docker compose exec log-generator python /app/generator.py --burst 2000 --db PDB_ERP_PROD
    ./stop.sh                                     # Zatrzymanie (z zachowaniem danych)
    ./stop.sh --clean                             # Zatrzymanie i usunięcie danych/wolumenów
===============================================================================
EOF

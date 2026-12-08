#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

MODE="keep"
for arg in "$@"; do
  case "$arg" in
    --clean|-c|-v)
      MODE="clean"
      ;;
    --purge)
      MODE="purge"
      ;;
    -h|--help)
      cat <<EOF
Użycie: ./stop.sh [OPCJA]

Opcje:
  (brak)        Zatrzymuje kontenery, zachowując wolumeny (dane Oracle, stan Logstasha, indeksy OpenSearch)
  --clean, -c   Zatrzymuje kontenery, usuwa wolumeny oraz pliki output/*.ndjson
  --purge       Jak --clean + usuwa lokalnie zbudowane obrazy Docker projektu
EOF
      exit 0
      ;;
    *)
      echo "Nieznana opcja: $arg (użyj --help)" >&2
      exit 1
      ;;
  esac
done

case "$MODE" in
  keep)
    echo "[stop] Zatrzymywanie kontenerów (dane i wolumeny zostają zachowane)..."
    docker compose down --remove-orphans
    echo "[stop] Zatrzymano. Ponowne uruchomienie przez ./start.sh wznowi pracę bez duplikatów."
    ;;
  clean)
    echo "[stop] Zatrzymywanie kontenerów i usuwanie wolumenów oraz plików output/*.ndjson..."
    docker compose down -v --remove-orphans
    rm -f output/*.ndjson output/*.log
    echo "[stop] Wyczyszczono środowisko i wolumeny."
    ;;
  purge)
    echo "[stop] Zatrzymywanie kontenerów, usuwanie wolumenów, plików output i lokalnych obrazów..."
    docker compose down -v --rmi local --remove-orphans
    rm -f output/*.ndjson output/*.log
    echo "[stop] Pełne czyszczenie zakończone."
    ;;
esac

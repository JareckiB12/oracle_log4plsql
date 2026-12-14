#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

BUILDER_IMAGE="maven:3.9.9-eclipse-temurin-21-alpine"
RUNTIME_IMAGE="eclipse-temurin:21-jre-alpine"
PLATFORM="linux/amd64"
OUTPUT_DIR="$REPO_ROOT/dist/airgap-java-poller"
SKIP_IMAGES=false
WITH_PREBUILT=false

while [ $# -gt 0 ]; do
  case "$1" in
    --platform)
      PLATFORM="${2:-}"
      shift 2
      ;;
    --output-dir|-o)
      OUTPUT_DIR="${2:-}"
      shift 2
      ;;
    --skip-images)
      SKIP_IMAGES=true
      shift
      ;;
    --with-prebuilt)
      WITH_PREBUILT=true
      shift
      ;;
    -h|--help)
      cat <<EOF
Użycie: ./scripts/prepare_airgap_bundle.sh [opcje]

Przygotowuje kompletną paczkę do budowania Java 21 Pollera w środowisku airgapped
(100% offline) i weryfikuje build z wyłączoną siecią (--network none + mvn -o).

Opcje:
  --platform <arch>     Architektura docelowa obrazów Docker (domyślnie: linux/amd64)
  -o, --output-dir <d>  Katalog wyjściowy paczki (domyślnie: ./dist/airgap-java-poller)
  --skip-images         Pomiń zapisywanie obrazów bazowych (tylko m2-offline + źródła,
                        np. dla natywnego builda JDK/Maven lub gdy obrazy są w lokalnym registry)
  --with-prebuilt       Dodatkowo zapisz gotowy fat-JAR (poller.jar) oraz gotowy obraz Docker
                        (oracle-log4plsql-java-poller:offline)
  -h, --help            Wyświetl pomoc
EOF
      exit 0
      ;;
    *)
      echo "[BŁĄD] Nieznana opcja: $1 (użyj --help)" >&2
      exit 1
      ;;
  esac
done

if ! command -v docker >/dev/null 2>&1; then
  echo "[BŁĄD] Docker nie jest zainstalowany lub niedostępny w PATH." >&2
  exit 1
fi

mkdir -p "$OUTPUT_DIR"
OUTPUT_DIR="$(cd "$OUTPUT_DIR" && pwd)"

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT

echo "[airgap] Platforma docelowa : $PLATFORM"
echo "[airgap] Katalog wyjściowy  : $OUTPUT_DIR"

echo "[airgap] 1/5 Pobieranie obrazu buildera: $BUILDER_IMAGE ($PLATFORM)..."
docker pull --platform "$PLATFORM" "$BUILDER_IMAGE"

if [ "$SKIP_IMAGES" = false ] || [ "$WITH_PREBUILT" = true ]; then
  echo "[airgap] 1/5 Pobieranie obrazu runtime : $RUNTIME_IMAGE ($PLATFORM)..."
  docker pull --platform "$PLATFORM" "$RUNTIME_IMAGE"
fi

echo "[airgap] 2/5 Kopiowanie źródeł java-poller do katalogu roboczego..."
cp "$REPO_ROOT/java-poller/pom.xml" "$WORK_DIR/pom.xml"
cp "$REPO_ROOT/java-poller/Dockerfile.offline" "$WORK_DIR/Dockerfile.offline"
cp -R "$REPO_ROOT/java-poller/src" "$WORK_DIR/src"
mkdir -p "$WORK_DIR/m2-offline"

echo "[airgap] 3/5 Generowanie kompletnego repozytorium Maven (clean package + testy)..."
docker run --rm --platform "$PLATFORM" \
  -u "$(id -u):$(id -g)" \
  -v "$WORK_DIR:/build" \
  -w /build \
  "$BUILDER_IMAGE" \
  mvn -B -Duser.home=/tmp -Dmaven.repo.local=/build/m2-offline clean package

# Usunięcie plików metadanych _remote.repositories i *.lastUpdated (źródło błędów w trybie offline)
find "$WORK_DIR/m2-offline" -type f \( -name "_remote.repositories" -o -name "*.lastUpdated" \) -delete

echo "[airgap] 4/5 Weryfikacja budowania 100% offline (--network none + mvn -o)..."
docker run --rm --network none --platform "$PLATFORM" \
  -u "$(id -u):$(id -g)" \
  -v "$WORK_DIR:/build" \
  -w /build \
  "$BUILDER_IMAGE" \
  mvn -B -o -Duser.home=/tmp -Dmaven.repo.local=/build/m2-offline clean package

if [ "$SKIP_IMAGES" = false ]; then
  echo "[airgap] 4/5 Weryfikacja pełnego docker build --network none -f Dockerfile.offline..."
  docker build --network none --platform "$PLATFORM" \
    -f "$WORK_DIR/Dockerfile.offline" \
    -t oracle-log4plsql-java-poller:offline \
    "$WORK_DIR"
fi

echo "[airgap] 5/5 Pakowanie artefaktów do $OUTPUT_DIR..."

GENERATED_FILES=()

tar -C "$WORK_DIR" -czf "$OUTPUT_DIR/java-poller-m2-offline.tar.gz" m2-offline
GENERATED_FILES+=("java-poller-m2-offline.tar.gz")

tar -C "$REPO_ROOT" \
  --exclude='java-poller/target' \
  --exclude='java-poller/m2-offline' \
  -czf "$OUTPUT_DIR/java-poller-src.tar.gz" \
  java-poller
GENERATED_FILES+=("java-poller-src.tar.gz")

if [ "$SKIP_IMAGES" = false ]; then
  docker save "$BUILDER_IMAGE" "$RUNTIME_IMAGE" | gzip > "$OUTPUT_DIR/java-poller-base-images.tar.gz"
  GENERATED_FILES+=("java-poller-base-images.tar.gz")
fi

if [ "$WITH_PREBUILT" = true ]; then
  cp "$WORK_DIR/target/poller.jar" "$OUTPUT_DIR/poller.jar"
  GENERATED_FILES+=("poller.jar")
  if [ "$SKIP_IMAGES" = true ]; then
    docker build --network none --platform "$PLATFORM" \
      -f "$WORK_DIR/Dockerfile.offline" \
      -t oracle-log4plsql-java-poller:offline \
      "$WORK_DIR"
  fi
  docker save oracle-log4plsql-java-poller:offline | gzip > "$OUTPUT_DIR/oracle-log4plsql-java-poller-image.tar.gz"
  GENERATED_FILES+=("oracle-log4plsql-java-poller-image.tar.gz")
fi

(
  cd "$OUTPUT_DIR"
  rm -f SHA256SUMS
  sha256sum "${GENERATED_FILES[@]}" > SHA256SUMS
)

cat <<EOF

===============================================================================
  Paczka airgapped GOTOWA w: $OUTPUT_DIR
===============================================================================
  Zawartość i sumy kontrolne (SHA256SUMS):
$(sed 's/^/    /' "$OUTPUT_DIR/SHA256SUMS")

  --- Instrukcja budowania w środowisku airgapped (Docker) ---
    1. Zweryfikuj sumy kontrolne:
         sha256sum -c SHA256SUMS
    2. Załaduj obrazy bazowe:
         docker load -i java-poller-base-images.tar.gz
    3. Rozpakuj źródła i cache Mavena:
         tar -xzf java-poller-src.tar.gz
         tar -xzf java-poller-m2-offline.tar.gz -C java-poller
    4. Zbuduj obraz 100% offline:
         docker build --network none \\
           -f java-poller/Dockerfile.offline \\
           -t oracle-log4plsql-java-poller:latest \\
           ./java-poller

  --- Instrukcja budowania natywnego (bez Dockera, JDK 21 + Maven 3.9.9) ---
    1. tar -xzf java-poller-src.tar.gz
    2. tar -xzf java-poller-m2-offline.tar.gz -C java-poller
    3. cd java-poller && mvn -B -o -Dmaven.repo.local=./m2-offline clean package
    4. Uruchomienie:
         POLLER_CONFIG=/etc/poller/poller.yaml \\
         ORACLE_RO_PASSWORD='...' \\
         java -XX:MaxRAMPercentage=75.0 -XX:+ExitOnOutOfMemoryError \\
              -Dsun.net.inetaddr.ttl=10 -jar target/poller.jar
===============================================================================
EOF

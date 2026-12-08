#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

echo "[test-java] Uruchamianie testów jednostkowych i integracyjnych JUnit 5 w kontenerze Maven..."
docker run --rm \
  -v "$PWD/java-poller:/build" \
  -w /build \
  maven:3.9.9-eclipse-temurin-21-alpine \
  mvn -B test

#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

echo "[test-vrl] Uruchamianie testów jednostkowych VRL w kontenerze Vector..."
docker run --rm \
  -v "$PWD/vector/vector.yaml:/etc/vector/vector.yaml:ro" \
  timberio/vector:0.63.0-alpine \
  test /etc/vector/vector.yaml

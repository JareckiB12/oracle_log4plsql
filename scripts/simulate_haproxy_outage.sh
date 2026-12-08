#!/usr/bin/env bash
set -euo pipefail

# Symulacja awarii HAProxy przed klastrem 3 Vectorów.
# Pokazuje:
# 1. Failover Java Pollera z primary (HAProxy) na fallback (bezpośrednie węzły vector-1/2/3)
#    oraz otwarcie Circuit Breakera na primary.
# 2. Po przywróceniu HAProxy — automatyczny powrót ruchu z powrotem na primary (HAProxy)
#    oraz normalną dystrybucję ruchu przez HAProxy na wszystkie 3 Vectory.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

echo "=== [Krok 1/4] Stan przed awarią HAProxy ==="
docker compose --profile both exec -T java-poller wget -qO- http://127.0.0.1:8081/status | grep -E '"url"|"role"|"state"|"queued_events"|"disk_bytes"' || true

echo ""
echo "=== [Krok 2/4] Zatrzymywanie kontenera HAProxy (symulacja awarii load balancera) ==="
docker compose stop haproxy
echo "  HAProxy zatrzymany. Czekam 15s (Java Poller przełącza się na fallback vector-1/2/3)..."
sleep 15

echo "  Stan Java Pollera w trakcie awarii HAProxy:"
docker compose --profile both exec -T java-poller wget -qO- http://127.0.0.1:8081/status | grep -E '"url"|"role"|"state"|"queued_events"|"disk_bytes"|"total_sent_events"' || true

echo ""
echo "=== [Krok 3/4] Przywracanie kontenera HAProxy ==="
docker compose start haproxy
echo "  HAProxy uruchomiony. Czekam 15s na sondę HALF_OPEN i powrót ruchu na primary..."
sleep 15

echo ""
echo "=== [Krok 4/4] Weryfikacja powrotu ruchu na primary (HAProxy) ==="
docker compose --profile both exec -T java-poller wget -qO- http://127.0.0.1:8081/status | grep -E '"url"|"role"|"state"|"queued_events"|"disk_bytes"|"total_sent_events"' || true
echo ""
echo "[OK] Test awarii HAProxy zakończony. Sprawdź wykres 'Vector HTTP Requests by Role' w Grafanie (http://localhost:3000)!"

# Lab: Oracle (`log4plsql`) → Logstash → Vector → OpenSearch

W pełni skonteneryzowane środowisko testowe do weryfikacji przyrostowego pobierania logów z tabel Oracle **`log4plsql`** (`TLOG` / `TLOGLEVEL`) przez **Logstash (JDBC)**, parsowania i normalizacji zdarzeń w **Vectorze (VRL)** oraz indeksowania i przeglądania w **OpenSearch + OpenSearch Dashboards**.

Wszystkie komponenty (łącznie z ciągłym generatorem logów, sterownikiem `ojdbc11`, testami VRL oraz narzędziami diagnostycznymi) działają wyłącznie w kontenerach Docker — **bez instalowania czegokolwiek w systemie hosta**.

---

## Architektura

```text
┌───────────────────┐     PLOG.*      ┌───────────────────────┐
│  log-generator    │ ──────────────► │  Oracle 23ai Free     │
│  (Python/oracledb)│   ciągły ruch   │  LOG4PLSQL.TLOG       │
└───────────────────┘                 │  LOG4PLSQL.TLOGLEVEL  │
                                      └──────────┬────────────┘
                                                 │ JDBC polling (ojdbc11)
                                                 │ WHERE ID > :sql_last_value
                                                 ▼
                                      ┌───────────────────────┐
                                      │  Logstash 8.17        │
                                      │  (ekstraktor JDBC)    │
                                      └──────────┬────────────┘
                                                 │ HTTP POST (json_batch)
                                                 │ :8686/oracle/log4plsql
                                                 ▼
                                      ┌───────────────────────┐
                                      │  Vector 0.45          │
                                      │  (agregator parsujący)│
                                      │  - VRL: @timestamp    │
                                      │  - VRL: ORA-* / JSON  │
                                      │  - VRL: key=value/PII │
                                      │  - Route: errors      │
                                      └──┬──────────────────┬─┘
                                         │                  │
                         Bulk API (_id)  ▼                  ▼  NDJSON
                              ┌───────────────────┐  ┌─────────────────────┐
                              │  OpenSearch 2.19  │  │ ./output/*.ndjson   │
                              └─────────┬─────────┘  └─────────────────────┘
                                        │
                                        ▼
                              ┌───────────────────┐
                              │ OpenSearch        │
                              │ Dashboards (:5601)│
                              └───────────────────┘
```

### Kontenery w labie
| Usługa | Obraz | Rola |
|---|---|---|
| `oracle` | `gvenzl/oracle-free:23-slim-faststart` | Baza Oracle 23ai z wiernym schematem `log4plsql` (`TLOG`, `TLOGLEVEL`, `SQ_STLOG`, pakiet `PLOG`) i kontem read-only `LOGSTASH_RO`. |
| `log-generator` | `python:3.12-slim` + `oracledb` | Ciągłe zasilanie `TLOG` przez wywołania `LOG4PLSQL.PLOG.*` (różne formaty wpisów i poziomy logów). |
| `logstash` | `logstash:8.17.3` + `ojdbc11` | Przyrostowe pobieranie rekordów przez `logstash-input-jdbc` (z trwałym plikiem stanu na wolumenie) i wysyłka do Vectora. |
| `vector` | `timberio/vector:0.45.0-alpine` | Agregator parsujący: normalizacja, parsowanie błędów `ORA-*`/JSON/`key=value`, maskowanie PII, routing i wysyłka do OpenSearch oraz plików NDJSON. |
| `opensearch` | `opensearchproject/opensearch:2.19.1` | Magazyn i wyszukiwarka sparsowanych logów (indeksy dzienne `oracle-log4plsql-YYYY.MM.DD`). |
| `opensearch-dashboards` | `opensearchproject/opensearch-dashboards:2.19.1` | Interfejs WWW (`http://localhost:5601`) do eksploracji, filtrowania i wizualizacji logów. |

---

## Wybór transportu Logstash → Vector (Za / Przeciw i rekomendacja)

W labie zastosowano **HTTP (`http` output z `json_batch` → Vector `http_server`)**. Poniżej porównanie wszystkich głównych wariantów integracji:

| Transport | Za | Przeciw | Kiedy wybrać |
|---|---|---|---|
| **1. HTTP `json_batch` → Vector `http_server`** *(zastosowany w labie)* | • Wbudowany w Logstash i Vector (zero dodatkowych pluginów).<br>• Natywne potwierdzenia na poziomie aplikacji (HTTP `200 OK` ACK) i poprawny backpressure/retry.<br>• Obsługa batchowania (`json_batch`), łatwe dodanie TLS, autoryzacji (Bearer/Basic) i load balancera L7 (Nginx/Envoy).<br>• Łatwe debugowanie (`curl`, kody HTTP). | • Nieco wyższy narzut nagłówków HTTP niż czysty TCP przy pojedynczych zdarzeniach (niwelowany przez `json_batch` i opcjonalnie `http_compression`). | **Rekomendacja domyślna** dla bezpośredniego połączenia Logstash → Vector w labie i większości wdrożeń bez brokera. |
| **2. TCP `json_lines` → Vector `socket`** | • Bardzo prosty, niski narzut protokołu.<br>• Wbudowany w oba narzędzia. | • Brak potwierdzeń aplikacyjnych (TCP ACK oznacza tylko odbiór przez bufor jądra OS, nie przez pipeline Vectora — ryzyko utraty paczki w locie przy restarcie Vectora).<br>• Trudniejsze równoważenie ruchu (sticky połączenia TCP). | Tylko gdy liczy się absolutna prostota i akceptowalna jest minimalna utrata logów przy restarcie. |
| **3. Lumberjack / Beats (`logstash-output-lumberjack` → Vector `logstash`)** | • Protokół binarny z potwierdzeniami paczek (ACK) i kompresją. | • Logstash **nie ma** wbudowanego pluginu wyjściowego Lumberjack (trzeba doinstalować zewnętrzny plugin, często gorzej utrzymywany niż core plugins). | Głównie przy migracji z Filebeat/Winlogbeat, rzadko dla Logstash → Vector. |
| **4. Broker pośredni (Kafka / Redpanda)** | • Pełne rozdzielenie (decoupling) producenta i konsumenta, długi bufor przy awarii agregatora/OpenSearch, łatwe skalowanie wielu instancji Vectora. | • Dodatkowy złożony komponent do utrzymania (nadmiarowy do podstawowego labu). | **Rekomendacja dla dużej produkcji**, gdy krytyczna jest odporność na długie przestoje downstreamu. |

---

## Wymagania

* **Docker** + **Docker Compose v2** (`docker compose`)
* Ok. **5–6 GB wolnej pamięci RAM** (Oracle ~1.5–2 GB, OpenSearch + Dashboards ~1.5 GB, Logstash ~0.8 GB, Vector + generator ~0.2 GB)
* Dostęp do internetu przy pierwszym uruchomieniu (pobranie obrazów Docker, sterownika `ojdbc11` i pakietu Python `oracledb` wewnątrz builda)

---

## Szybki start

### 1. Uruchomienie całego labu
```bash
./start.sh
```
Skrypt automatycznie:
1. Utworzy plik `.env` na bazie `.env.example` (jeśli jeszcze nie istnieje).
2. Zbuduje obrazy `logstash` (z `ojdbc11`) oraz `log-generator`.
3. Uruchomi wszystkie 6 kontenerów i poczeka na ich healthchecki.
4. Utworzy w OpenSearch Dashboards gotowy **Index Pattern** `oracle-log4plsql-*` z polem czasu `@timestamp`.

> Pierwsze uruchomienie trwa ok. 2–4 minuty (pobranie obrazów + inicjalizacja bazy Oracle). Kolejne starty zajmują ok. 30–60 s.

Jeśli zmienisz `Dockerfile` lub konfigurację builda, wymuś przebudowę:
```bash
./start.sh --build
```

### 2. Weryfikacja przepływu E2E
```bash
./scripts/verify_pipeline.sh
```
Sprawdza liczbę rekordów w Oracle `TLOG`, aktualny stan `:sql_last_value` w Logstashu, pliki `output/*.ndjson` oraz zindeksowane dokumenty i rozkład poziomów/formatów w OpenSearch.

### 3. Zatrzymywanie i sprzątanie
```bash
# Zatrzymanie kontenerów z zachowaniem danych (Oracle, stan Logstasha, indeksy OpenSearch)
./stop.sh

# Zatrzymanie + usunięcie wolumenów oraz lokalnych plików output/*.ndjson (czysty reset labu)
./stop.sh --clean

# Pełne sprzątanie (jak --clean + usunięcie lokalnie zbudowanych obrazów Docker projektu)
./stop.sh --purge
```

---

## Jak korzystać z labu

### Przeglądanie sparsowanych logów w OpenSearch Dashboards
1. Otwórz w przeglądarce: **http://localhost:5601/app/discover**
2. Wybierz wzorzec indeksu `oracle-log4plsql-*` (utworzony automatycznie przez `./start.sh`).
3. Przykładowe filtry DQL w pasku wyszukiwania:
   * Tylko błędy Oracle: `oracle.error_code: *`
   * Konkretny kod błędu: `oracle.error_code: "ORA-00001"`
   * Zdarzenia z zanonimizowanym adresem e-mail: `pii_redacted: true`
   * Logi z osadzonym JSON-em: `parse_format: "embedded_json"`
   * Wolne zapytania (`elapsed_ms > 3000`): `parsed.elapsed_ms > 3000`
   * Konkretny pakiet PL/SQL: `app.package: "PKG_ORDER_PROC"`

### Podgląd na żywo w Vectorze (`vector tap` / `vector top`)
```bash
# Metryki przepustowości, zdarzeń/s i błędów w czasie rzeczywistym
docker compose exec vector vector top

# Podgląd strumienia sparsowanych zdarzeń JSON na żywo
docker compose exec vector vector tap parse_log4plsql
```

### Podgląd plików NDJSON generowanych przez Vector
* Wszystkie sparsowane logi: `output/parsed-logs.ndjson`
* Wyłącznie błędy (`ERROR` / `FATAL`): `output/errors.ndjson`

```bash
tail -f output/parsed-logs.ndjson
tail -f output/errors.ndjson
```

### Sterowanie ciągłym generatorem logów
Generator domyślnie wstawia **3 rekordy co 2 sekundy** (konfigurowalne w `.env`: `GENERATOR_INTERVAL_SEC`, `GENERATOR_BATCH_SIZE`).

```bash
# Podgląd logów generatora
docker compose logs -f log-generator

# Wstrzymanie ciągłego zasilania (np. do spokojnej analizy danych)
docker compose stop log-generator

# Wznowienie ciągłego zasilania
docker compose start log-generator

# Jednorazowy burst (np. 1000 rekordów naraz do testu stronicowania JDBC i wydajności Vectora)
docker compose exec log-generator python /app/generator.py --burst 1000
```

### Ręczne wstawienie własnego rekordu do `TLOG` przez `PLOG`
```bash
docker compose exec -T oracle sqlplus -s LOG4PLSQL/Log4PlsqlPass123@//localhost:1521/FREEPDB1 <<'EOF'
BEGIN
  LOG4PLSQL.PLOG.ERROR(
    'ERP.TEST.PKG_MANUAL.CHECK',
    'ORA-20001: Testowy blad z reki' || CHR(10) ||
    'ORA-06512: at "LOG4PLSQL.PKG_MANUAL", line 17' || CHR(10) ||
    'context: ticket=INC-4242 contact=tester@firma.pl',
    'MANUAL_USER'
  );
END;
/
EXIT;
EOF
```
Po maksymalnie 5 sekundach (interwał `JDBC_POLL_SCHEDULE`) wpis pojawi się w `output/errors.ndjson` i w OpenSearch.

---

## Co parsuje Vector (reguły VRL w `vector/vector.yaml`)

Logstash wykonuje wyłącznie lekki `SELECT` z `TLOG` + `LEFT JOIN TLOGLEVEL` oraz konwersję typów Oracle `NUMBER`. Całą logikę parsowania realizuje Vector w transformacji `parse_log4plsql`:

1. **Precyzyjny `@timestamp`**: łączy kolumnę Oracle `LDATE` (precyzja 1 s) z `LHSECS` (setne sekundy) w poprawny timestamp RFC3339.
2. **Mapowanie poziomu**: numeryczny `LLEVEL` (`10..70`) → `log.level` (`OFF`, `FATAL`, `ERROR`, `WARN`, `INFO`, `DEBUG`, `ALL`).
3. **Hierarchia sekcji (`LSECTION`)**: rozbija np. `ERP.ORDERS.PKG_ORDER_PROC.CREATE_ORDER` na `app.domain`, `app.module`, `app.package`, `app.procedure`.
4. **Parsowanie `LTEXTE`**:
   * Wieloliniowe błędy Oracle (`ORA-xxxxx`, `PLS-xxxxx`) → `oracle.error_code`, `oracle.error_message`, tablica `oracle.stack_trace` (`ORA-06512`) oraz sparsowana linia `context: ...`.
   * Osadzony JSON (np. `Payment gateway response: {...}`) → obiekt `parsed.*` i czyste `message`.
   * Pary `key=value` (w tym polskie znaki UTF-8) → obiekt `parsed.*` z automatyczną konwersją metryk (`duration_ms`, `elapsed_ms`, `latency_ms`, `amount`, itp.) na typy liczbowe.
5. **Redakcja PII**: automatyczne maskowanie adresów e-mail (`[REDACTED_EMAIL]`) z flagą `pii_redacted: true`.
6. **Idempotentność w OpenSearch**: każde zdarzenie dostaje deterministyczny klucz `doc_id = "tlog-<ID>"` mapowany na `_id` dokumentu w OpenSearch — ponowne przesłanie tego samego wiersza z `TLOG` nadpisuje dokument zamiast tworzyć duplikat.
7. **Routing**: strumień błędów (`ERROR` / `FATAL`) kierowany osobno do `output/errors.ndjson` i na konsolę kontenera `vector`.

### Testy jednostkowe reguł VRL
Po każdej zmianie w `vector/vector.yaml` przetestuj reguły bez restartowania Oracle/Logstasha:
```bash
./scripts/test_vrl.sh
```
Następnie przeładuj kontener Vectora:
```bash
docker compose restart vector
```

---

## Scenariusze testowe warte sprawdzenia

### 1. Restart Logstasha bez duplikatów
```bash
# Sprawdź bieżący stan
./scripts/verify_pipeline.sh
# Zrestartuj Logstasha (w tle generator dalej dopisuje rekordy)
docker compose restart logstash
# Odczekaj ~15s i sprawdź ponownie — liczba dokumentów w OpenSearch powinna zgadzać się z MAX(ID)
./scripts/verify_pipeline.sh
```

### 2. Test dużego obciążenia (burst + `vector top`)
W jednym terminalu uruchom:
```bash
docker compose exec vector vector top
```
W drugim wrzuć 2000 rekordów do Oracle:
```bash
docker compose exec log-generator python /app/generator.py --burst 2000
```
Obserwuj stronicowanie po stronie Logstasha (`jdbc_page_size => 1000`) i przepływ paczek przez Vector do OpenSearch.

### 3. Test ponownego zaczytania (idempotentność `_id` w OpenSearch)
Jeśli zresetujesz stan Logstasha (`docker compose exec logstash rm -f /usr/share/logstash/state/.logstash_jdbc_last_run && docker compose restart logstash`), Logstash pobierze ponownie całą tabelę `TLOG` od `ID = 1`, ale w OpenSearch **nie powstaną duplikaty**, ponieważ Vector zapisuje dokumenty pod deterministycznym `_id = tlog-<ID>`.

---

## Rozwiązywanie problemów (Troubleshooting)

* **Logstash nie może połączyć się z Oracle**: sprawdź `docker compose logs logstash` oraz status Oracle `docker compose ps`. Jeśli zmieniłeś hasła w `.env` po utworzeniu wolumenu `oracle-data`, wykonaj `./stop.sh --clean && ./start.sh`.
* **Brak danych w OpenSearch Dashboards**: upewnij się, że w prawym górnym rogu Discover wybrany jest zakres czasu (np. *Last 15 minutes*) oraz uruchom `./scripts/verify_pipeline.sh`.
* **Strefa czasowa w Oracle vs przeglądarka**: Oracle w kontenerze domyślnie pracuje w UTC, a Dashboards przelicza `@timestamp` na strefę czasową przeglądarki.
* **Sprawdzenie logów dowolnego komponentu**:
  ```bash
  docker compose logs -f logstash
  docker compose logs -f vector
  docker compose logs -f oracle
  ```

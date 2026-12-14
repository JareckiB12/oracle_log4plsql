# Lab: Oracle (`log4plsql`) → Logstash → Vector → OpenSearch

W pełni skonteneryzowane środowisko testowe do weryfikacji przyrostowego pobierania logów z tabel Oracle **`log4plsql`** (`TLOG` / `TLOGLEVEL`) przez **Logstash (JDBC)**, parsowania i normalizacji zdarzeń w **Vectorze (VRL)** oraz indeksowania i przeglądania w **OpenSearch + OpenSearch Dashboards**.

Wszystkie komponenty (łącznie z ciągłym generatorem logów, sterownikiem `ojdbc11`, testami VRL oraz narzędziami diagnostycznymi) działają wyłącznie w kontenerach Docker — **bez instalowania czegokolwiek w systemie hosta**.

---

## Architektura

```text
┌───────────────────┐   8 wątków    ┌─────────────────────────────────────────┐
│  log-generator    │ ────────────► │  Oracle 23ai Free — 8 niezależnych PDB  │
│  (Python/oracledb)│  różne EPS    │  • Tier 1: ERP, PAY, BILL (prod)        │
└───────────────────┘               │  • Tier 2: WMS, CRM, SHIP (prod)        │
                                    │  • Tier 3: RPT, ARCH (uat)              │
                                    └──────────┬───────────────────┬──────────┘
                         profil: logstash/both │                   │ profil: java/both
                                               ▼                   ▼
                                  ┌────────────────────┐ ┌──────────────────────┐
                                  │  2x Logstash 9.5.7 │ │  Java 21 Poller      │
                                  │  tier1 (:9601)     │ │  Virtual Threads     │
                                  │  tier2 (:9602)     │ │  Segment WAL + CB    │
                                  └─────────┬──────────┘ │  (:8081 /status)     │
                                            │            └─────────┬────────────┘
                                            │  HTTP POST json_batch│ + gzip
                                            └──────────┬───────────┘
                                                       ▼
                                          ┌──────────────────────────┐
                                          │  HAProxy 3.1 (:8080)     │  ◄── failover na
                                          │  Stats & Metrics (:8404) │      fallback vector-1/2/3
                                          └───┬────────┬─────────┬───┘
                                              ▼        ▼         ▼
                                         [vector-1] [vector-2] [vector-3]
                                         (Vector 0.63.0 + Prometheus :9598)
                                                       │
                    Data Streams (prod + uat)          ▼
                            ┌───────────────────────────┐   ┌───────────────────┐
                            │  OpenSearch 3.10.1 (:9200)│   │ Prometheus (:9092)│
                            │  + Dashboards (:5601)     │   │ + Grafana (:3000) │
                            └───────────────────────────┘   └───────────────────┘
```

### 3 profile uruchomienia (`./start.sh --poller both|java|logstash`)

| Profil | Komenda | Podział 8 baz PDB |
|---|---|---|
| **`both`** *(domyślny)* | `./start.sh --poller both` | **4 bazy → Logstash** (`ERP`, `WMS`, `CRM`, `RPT`) + **4 bazy → Java 21 Poller** (`PAY`, `BILL`, `SHIP`, `ARCH`) — porównanie 1:1 bez duplikatów w Grafanie i OpenSearch! |
| **`java`** | `./start.sh --poller java` | Wszystkie **8 baz PDB → 1 instancja Java 21 Pollera** (~150–250 MB RAM). |
| **`logstash`** | `./start.sh --poller logstash` | Wszystkie **8 baz PDB → `logstash-tier1` (3 bazy) + `logstash-tier2` (5 baz)**. |

### Kontenery w labie
| Usługa | Obraz / Technologia | Porty hosta | Rola |
|---|---|---|---|
| `oracle` | `gvenzl/oracle-free:23-slim-faststart` | `1521` | 1 kontener CDB hostujący **8 niezależnych baz PDB** (każda z własnym `TLOG`, `SQ_STLOG` od `1`, `PLOG`, `LOGSTASH_RO`). |
| `log-generator` | `python:3.12-slim` + `oracledb` | — | 8-wątkowy generator ciągłego ruchu o zróżnicowanym EPS (z `inventory/databases.json`). |
| `java-poller` | **Java 21 + Virtual Threads + `ojdbc11`** | `8081` | Lekki poller z trwałym buforem **Append-Only Segment WAL** (hybrydowy RAM/dysk + kwarantanna uszkodzonych segmentów) i atomowym `checkpoints.json` (`fetched_id` / `acked_id` / `epoch`), failoverem HAProxy → `vector-1/2/3`, split `413`, DLQ + replay, `ORA-01017` auth-pause, `/status`, `/metrics`, `/admin/reload`, `/admin/dlq`. |
| `logstash-tier1/2` | `logstash:9.5.7` + `ojdbc11` | `9601` / `9602` | Dwie instancje Logstasha (dedykowane pipeline'y Tier 1 + wspólny pipeline Tier 2/3) do porównania z Java Pollerem. |
| `haproxy` | `haproxy:3.1-alpine` | `8080`, `8404` | Load balancer HTTP (`roundrobin`, aktywne healthchecki `/health` na `:8686`), statystyki UI `/stats` i natywne metryki Prometheus `/metrics`. |
| `vector-1 / 2 / 3` | `timberio/vector:0.63.0-alpine` | `8686` / `8687` / `8688` | Klaster **3 agregatorów parsujących** (VRL, `pipeline.aggregator_node`, dynamiczny routing Data Streamów `prod`/`uat`, `prometheus_exporter` na `:9598`). |
| `opensearch` + `init` + `dashboards` | `opensearch:3.10.1` + `dashboards:3.10.0` | `9200`, `5601` | 2 Data Streamy (`logs-oracle.log4plsql-prod`, `logs-oracle.log4plsql-uat`) + UI Discover. |
| `prometheus` + `metrics-bridge` + `grafana` | `prometheus:v3.2.1` + `grafana:11.5.2` | `9092`, `3000` | Pełny monitoring z gotowymi dashboardami: **Lab Overview** (porównanie Java Poller vs Logstash, podział ruchu HAProxy na 3 Vectory, OpenSearch) oraz **Java Poller Deep Dive** (WAL, Circuit Breakers, per-PDB EPS i błędy). |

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
* Ok. **5.5–6.5 GB wolnej pamięci RAM** (Oracle z 6 PDB ~2 GB, OpenSearch + Dashboards ~1.3 GB, 2x Logstash ~1.8 GB, Vector + generator ~0.1 GB) oraz ok. **4–5 GB wolnego miejsca na dysku** na pliki danych 6 PDB.
* Dostęp do internetu przy pierwszym uruchomieniu (pobranie obrazów Docker, sterownika `ojdbc11` i pakietu Python `oracledb` wewnątrz builda)

---

## Szybki start

### 1. Uruchomienie całego labu
```bash
# Domyślnie: tryb 'both' (4 bazy przez Logstash + 4 bazy przez Java 21 Poller jednocześnie)
./start.sh

# Tylko Java 21 Poller (wszystkie 8 baz PDB na 1 kontenerze Java!)
./start.sh --poller java

# Tylko Logstash (wszystkie 8 baz PDB na logstash-tier1 + logstash-tier2)
./start.sh --poller logstash
```
Otwórz w przeglądarce:
* **Grafana (gotowe dashboardy bez logowania)**: http://localhost:3000
* **HAProxy Stats (podział ruchu na 3 Vectory)**: http://localhost:8404/stats
* **OpenSearch Dashboards**: http://localhost:5601/app/discover
* **Java 21 Poller status JSON**: http://localhost:8081/status
* **Prometheus**: http://localhost:9092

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
2. Wybierz wzorzec indeksu `logs-oracle.log4plsql-*` (utworzony automatycznie przez `./start.sh`).
3. Przykładowe filtry DQL w pasku wyszukiwania:
   * Konkretna baza PDB: `oracle.source_db: "PDB_ERP_PROD"`
   * Tylko ruch z wybranej instancji Logstasha: `pipeline.collector_instance: "logstash-tier1"`
   * Tylko środowisko UAT (osobny Data Stream): `oracle.env: "uat"`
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
* Wszystkie sparsowane logi (osobny plik per węzeł Vectora): `output/parsed-vector-1.ndjson` .. `output/parsed-vector-3.ndjson`
* Wyłącznie błędy (`ERROR` / `FATAL`): `output/errors-vector-1.ndjson` .. `output/errors-vector-3.ndjson`

```bash
tail -f output/parsed-vector-*.ndjson
tail -f output/errors-vector-*.ndjson
```

### Sterowanie ciągłym generatorem logów
Generator uruchamia **8 niezależnych wątków** (po jednym na każdą bazę PDB z `inventory/databases.json` o zróżnicowanym EPS). Globalny mnożnik tempa ustawisz w `.env` (`GENERATOR_PACE_MULTIPLIER`).

```bash
# Podgląd logów generatora
docker compose logs -f log-generator

# Wstrzymanie / wznowienie ciągłego zasilania
docker compose stop log-generator
docker compose start log-generator

# Jednorazowy burst na konkretną bazę (np. 2000 rekordów do PDB_ERP_PROD)
docker compose exec log-generator python /app/generator.py --burst 2000 --db PDB_ERP_PROD

# Jednorazowy burst rozłożony po równo na wszystkie 8 baz
docker compose exec log-generator python /app/generator.py --burst 1600
```

### Ręczne wstawienie własnego rekordu do wybranej PDB przez `PLOG`
```bash
docker compose exec -T oracle sqlplus -s LOG4PLSQL/Log4PlsqlPass123@//localhost:1521/PDB_ERP_PROD <<'EOF'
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
6. **Zapis do OpenSearch Data Streams (`mode: data_stream`)**: Vector wysyła zdarzenia akcją `create` (append-only) z dynamicznym routingiem `namespace: "{{ oracle.env }}"` do **`logs-oracle.log4plsql-prod`** i **`logs-oracle.log4plsql-uat`**. Szablon [opensearch/index-template.json](opensearch/index-template.json) wymusza jawne typy pól (`@timestamp`, `keyword`, `long`, `boolean`), a pole `doc_id` (`<SOURCE_DB>-tlog-<ID>`) gwarantuje jednoznaczną identyfikację bez kolizji między bazami.
7. **Routing**: strumień błędów (`ERROR` / `FATAL`) kierowany osobno do `output/errors.ndjson` i na konsolę kontenera `vector`.

### Testy jednostkowe reguł VRL
Po każdej zmianie w `vector/vector.yaml` przetestuj reguły bez restartowania Oracle/Logstasha:
```bash
./scripts/test_vrl.sh
```
Następnie przeładuj węzły Vectora:
```bash
docker compose restart vector-1 vector-2 vector-3
```

---

## Java 21 Poller (`java-poller/`) — szczegółowy opis architektury, buforów i zabezpieczeń

Lekka, bezframeworkowa implementacja pollera w **Java 21 LTS** (Virtual Threads + oficjalny sterownik thin `ojdbc11` + `HikariCP` + `Jackson` + `Micrometer`), zaprojektowana jako bezpośredni, zasobooszczędny zamiennik Logstasha pod duże floty baz Oracle (100+ PDB). Pełna lista uwag z audytu kodu oraz status wdrożonych poprawek (Etapy 1–3) znajduje się w [`docs/java-poller-review.md`](docs/java-poller-review.md).

### 1. Architektura wewnętrzna i przepływ danych

```text
  Oracle PDB #1 .. #N (każda baza odizolowana: 1 Virtual Thread + własna pula HikariCP)
         │  SELECT ... WHERE t.id > ? ORDER BY t.id ASC FETCH FIRST 50000 ROWS ONLY
         ▼
  ┌───────────────────────────────────────────────────────────────────────────┐
  │ DbPollerWorker (per PDB)                                                  │
  │  • zatrzymanie na 1. zbyt młodym wierszu (commitLagSeconds)               │
  │  • jawna konwersja LDATE → UTC (dbTimezone) + metryka lag_seconds         │
  │  • BatchBuilder: streaming JSON → CountingOutputStream (limit) → GZIP     │
  └─────────────────────────────────────┬─────────────────────────────────────┘
                                        │ enqueue() [ReentrantLock + fsync]
                                        ▼
  ┌───────────────────────────────────────────────────────────────────────────┐
  │ SegmentWalBufferStore (trwały bufor at-least-once na /var/lib/poller)     │
  │  • wal/seg-XXXXXXXX.wal   — ramki binarne (MAGIC + batchId + CRC32 + gz)  │
  │  • wal/acked.log          — trwały dziennik potwierdzonych batchId        │
  │  • checkpoints.json       — atomowy stan: nextBatchId + (epoch,fetched,   │
  │                             acked) per PDB (.tmp → fsync → ATOMIC_MOVE)   │
  │  • hybrydowa kolejka RAM  — payloadGz w RAM do ramQueueCapacity (512),    │
  │                             powyżej: tylko (segId, offset, len) → odczyt  │
  │                             z dysku WAL przy wysyłce (ochrona przed OOM)  │
  │  • dlq/                   — poison pills (CREATE_NEW + fsync) + replay    │
  │  • quarantine/            — kopia uszkodzonych segmentów przed truncate   │
  └─────────────────────────────────────┬─────────────────────────────────────┘
                                        │ poll() + loadPayload()
                                        ▼
  ┌───────────────────────────────────────────────────────────────────────────┐
  │ VectorHttpSender (8 Virtual Threads + JDK 21 HttpClient HTTP/1.1 + gzip)  │
  │  • EndpointCircuitBreaker (CLOSED → OPEN → HALF_OPEN) per endpoint        │
  │  • primary: HAProxy (:8080)  ──failover──►  fallback: vector-1/2/3 (:8080)│
  │  • HTTP 200 OK → ack() | 413 → split na 2 połowy | 429 → Retry-After      │
  │  • HTTP 400/422 (×3) → moveToDlq()                                        │
  └───────────────────────────────────────────────────────────────────────────┘
```

### 2. Funkcjonalność i mechanizm odpytywania Oracle (`DbPollerWorker`)

* **Pełna izolacja per baza**: każda skonfigurowana baza PDB uruchamia własny lekki **Virtual Thread** (Project Loom) oraz dedykowaną pulę **`HikariCP`** (`poolMaxSize=1`, `readOnly=true`, `keepaliveTime=60 s`, `idleTimeout=10 s` dla `poolMinIdle=0`, natywna walidacja JDBC4 `Connection.isValid()` zamiast `SELECT 1 FROM DUAL`). Wszystkie pule współdzielą jeden 2-wątkowy `ScheduledExecutorService` housekeepera, dzięki czemu nawet przy **170 bazach** w 1 kontenerze JVM zajmuje zaledwie **49 wątków OS** i **222 MiB RAM**. Awaria, powolne zapytanie lub okno serwisowe jednej bazy w żaden sposób nie blokuje pozostałych.
* **Identyfikacja w `V$SESSION`**: każde połączenie ustawia właściwości JDBC `v$session.program=java-poller` oraz `v$session.module=log4plsql-poller`, dzięki czemu DBA natychmiast rozpoznaje sesje pollera w bazie.
* **Szybki kursor bez `OFFSET` i bez pomijania wierszy**:
  * Zapytanie używa wyłącznie klucza głównego `PK_TLOG` (`WHERE t.id > ? ORDER BY t.id ASC FETCH FIRST ? ROWS ONLY`, `fetchSize=1000`, `maxRowsPerPoll=50000`).
  * Warunek dojrzałości (`CASE WHEN t.ldate < SYSDATE - NUMTODSINTERVAL(?, 'SECOND') THEN 1 ELSE 0 END AS is_mature`) nie filtruje wierszy w `WHERE` — worker **przerywa pętlę `ResultSet` na pierwszym wierszu młodszym niż `commitLagSeconds`** (domyślnie `2 s`) i nie przesuwa `fetchedId` dalej. Chroni to zarówno przed wyścigiem niezacommitowanych transakcji, jak i przed przeskoczeniem wiersza przy inwersji `LDATE` (np. na klastrze RAC z `CACHE NOORDER`).
  * `NUMTODSINTERVAL(?, 'SECOND')` obsługuje dowolne wartości opóźnienia (także ≥ 100 s bez błędu `ORA-01873`).
* **Jawna konwersja strefy czasowej do UTC**: kolumna `TLOG.LDATE` (typ `DATE` bez strefy) jest konwertowana w SQL przez `SYS_EXTRACT_UTC(FROM_TZ(CAST(t.ldate AS TIMESTAMP), COALESCE(?, TO_CHAR(SYSTIMESTAMP, 'TZH:TZM'))))`. Parametr `dbTimezone` w `poller.yaml` obsługuje wartość `AUTO` (offset z `SYSTIMESTAMP` serwera bazy) albo jawną strefę IANA (np. `Europe/Warsaw`).
* **Adaptacyjny tryb *catch-up* i deterministyczny jitter**:
  * Domyślne przesunięcie startu (jitter) wyliczane jest deterministycznie z hasha nazwy bazy (`Math.floorMod(name.hashCode(), pollIntervalSec)`), więc zmiana kolejności baz w pliku YAML nie powoduje ich przeładowania.
  * Jeśli cykl pobrał pełny limit `maxRowsPerPoll` (50 000 wierszy), poller automatycznie skraca pauzę do **`250 ms`** i opróżnia zaległości pełną mocą (w teście Blackhole: **25 000 śr. EPS / 35 000 peak EPS** z 4 PDB).
* **Budowanie paczek i pomiar rozmiaru przed kompresją**: `BatchBuilder` strumieniuje JSON bezpośrednio przez `CountingOutputStream` → `GZIPOutputStream`. Paczka jest zamykana po osiągnięciu `maxBatchEvents` (domyślnie `500`) lub `maxBatchBytes` (domyślnie `2 MB` **nieskompresowanego** JSON-a), co minimalizuje ryzyko `HTTP 413` po stronie Vectora.

### 3. Bufory dyskowe, pamięć i gwarancje dostarczania (*at-least-once*)

Wszystkie dane pobrane z Oracle są **najpierw utrwalane na dysku**, a dopiero potem przesuwany jest kursor `fetchedId` i dopiero po `HTTP 200 OK` z Vectora paczka jest zwalniana (`ackedId`):

1. **Append-Only Segment WAL (`wal/seg-XXXXXXXX.wal`)**:
   * Każda paczka zapisywana jest jako ramka binarna: `MAGIC (4 B "LPW1") | batchId (8 B) | CRC32 (4 B) | metaLen (4 B) | payloadLen (4 B) | FrameMeta JSON | payloadGz`, natychmiast utrwalana przez `FileChannel.force(false)` (`fsync`).
   * Synchronizacja oparta jest na **`ReentrantLock`** (zamiast `synchronized`), co eliminuje *pinning* Virtual Threads na JDK 21 podczas operacji I/O.
   * Gdy zapis ramki przerwie błąd dysku (np. `ENOSPC`), kanał jest natychmiast przycinany (`truncate`) do offsetu sprzed zapisu — kolejna ramka nigdy nie zostanie dopisana za uszkodzonymi bajtami.
   * Po przekroczeniu `segmentMaxBytes` (domyślnie `16 MB`) segment jest zamykany i otwierany jest nowy; po potwierdzeniu ostatniej paczki z zamkniętego segmentu plik jest **natychmiast usuwany z dysku** (zero narzutu `VACUUM` / kompaktowania bazowego).
2. **Dziennik potwierdzeń (`wal/acked.log`) i bezpieczne kompaktowanie**:
   * Po otrzymaniu `HTTP 200 OK` sender najpierw trwale dopisuje `batchId` do `acked.log` (`fsync`), a dopiero potem oznacza go w zbiorze w RAM (`ackedBatchIds`) i aktualizuje `ackedId`.
   * Gdy kolejka jest pusta (`queuedBatches == 0`), a `acked.log` przekroczy 256 KB, bufor **zawsze najpierw obraca i usuwa aktywny segment WAL**, a dopiero potem czyści `acked.log` — eliminuje to duplikaty po ewentualnym crashu.
3. **Atomowe checkpointy i epoki (`checkpoints.json`)**:
   * Plik zapisywany atomowo wzorcem `.tmp` → `FileChannel.force(true)` → `Files.move(..., ATOMIC_MOVE, REPLACE_EXISTING)`.
   * W gorącej ścieżce aktualizowany jest w pamięci RAM i zrzucany na dysk okresowo (**co `1 s`**), a **obowiązkowo synchronicznie** przed usunięciem każdego zamkniętego segmentu WAL (`maybeDeleteClosedSegmentLocked`), przed kompaktowaniem `acked.log`, przy `resetCheckpoint()` oraz przy `close()`. Podczas `recover()` stan `fetchedId`/`ackedId`/`nextBatchId` jest dodatkowo odbudowywany ze wszystkich ramek pozostałych na dysku segmentów WAL — daje to **0% ryzyka braków i 0% dodatkowych duplikatów po `SIGKILL`** przy jednoczesnym przyspieszeniu pollera o **+55%** (do >53k śr. EPS / >107k peak EPS).
   * Przechowuje globalny, monotoniczny licznik `nextBatchId` (przy recovery wyliczany jako `max(persisted, maxSegBatchId, maxAcked) + 1`, więc `batchId` nigdy nie powtórzy się po restarcie i nie zderzy ze starym `acked.log`) oraz stan każdej bazy: `{ epoch, fetchedId, ackedId }`.
   * Pole `epoch` rośnie przy resecie checkpointu — spóźnione `ack` paczek ze starej epoki nie cofną kursora na stare maksimum.
4. **Hybrydowa kolejka RAM + dysk (`ramQueueCapacity`)**:
   * Aby uniknąć OOM przy długotrwałej awarii downstreamu (np. 1 GB danych w WAL), w pamięci RAM trzymane są tablice `payloadGz` wyłącznie dla pierwszych **`ramQueueCapacity`** (domyślnie `512`) paczek.
   * Dla kolejnych paczek w kolejce leży wyłącznie lekki deskryptor `(segmentId, payloadOffset, payloadLength)`, a skompresowany payload jest doczytywany bezpośrednio z pliku segmentu WAL w momencie wysyłki (`loadPayload`).
5. **Recovery po `SIGKILL` i kwarantanna uszkodzeń (`quarantine/`)**:
   * Przy starcie poller skanuje wszystkie segmenty WAL, weryfikując `MAGIC`, granice ramki oraz sumę kontrolną **CRC32**.
   * Jeśli wykryje uszkodzoną/urwaną ramkę, **kopiuje oryginalny plik do `quarantine/seg-XXXXXXXX-corrupt-<timestamp>.wal`** (logując `lastValidBatchId` i `validOffset`), przycina segment do ostatniej poprawnej ramki, usuwa w pełni potwierdzone segmenty i wstawia wszystkie niepotwierdzone paczki z powrotem do kolejki wysyłkowej.
6. **Backpressure z histerezą (WAL + DLQ)**:
   * Budżet dyskowy (`diskMaxMb`, domyślnie `1024 MB`) zlicza łącznie rozmiar segmentów WAL oraz plików DLQ (`totalDiskBytes + dlqBytes`).
   * Po przekroczeniu **`85%`** (`backpressureHighWatermark`) wstrzymywany jest polling wszystkich baz (`state=BACKPRESSURED`, `/health/ready` zwraca `HTTP 503`), a wznawiany dopiero po spadku poniżej **`70%`** (`backpressureLowWatermark`).
7. **Dead Letter Queue (`dlq/`) i operacyjny replay**:
   * Paczki odrzucone trwale zapisywane są pod unikalną nazwą `dlq-<epochMs>-<batchId>-<uuid8>-<db>.json.gz` + `.meta.json` w trybie **`CREATE_NEW`** + `fsync` **zanim** paczka zostanie potwierdzona w `acked.log` (brak ryzyka nadpisania po restarcie ani pustego pliku po crashu).
   * Operator może podejrzeć zawartość przez `GET /admin/dlq` i po naprawie przyczyny (np. poprawce VRL w Vectorze) jednym żądaniem `POST /admin/dlq/replay` (lub `POST /admin/dlq/replay?db=PDB_PAY_PROD`) przywrócić paczki z powrotem do aktywnej kolejki WAL.

### 4. Zabezpieczenia przed awariami i błędami (macierz reakcji)

| Scenariusz awarii / błędu | Mechanizm ochrony w `java-poller` | Efekt dla pozostałych baz i danych |
|---|---|---|
| **Awaria / zamknięcie 1 bazy Oracle** (`ORA-01109` PDB closed, `ORA-12514`, reset sieci, timeout) | Klasyfikacja `TRANSIENT` → twarde timeouty (`CONNECT_TIMEOUT=5 s`, `ReadTimeout=15 s`, `queryTimeout=15 s`) + exponential backoff (`5 s → 60 s` z jitterem ±20%). | Pozostałe bazy pracują bez przerw; baza wraca automatycznie po otwarciu PDB. |
| **Błędne hasło / wygasłe konto Oracle** (`ORA-01017`, `ORA-28000`, `ORA-28001`, `ORA-01045`) | Klasyfikacja `AUTH` → **natychmiastowe zamknięcie i wyzerowanie puli `HikariDataSource`** (zatrzymuje również wątek housekeeping Hikari w tle!) + długa pauza **`900 s`** (`state=AUTH_PAUSED`). | **Chroni konto `LOGSTASH_RO` przed blokadą** przez politykę `FAILED_LOGIN_ATTEMPTS`; po podmianie hasła wystarczy `POST /admin/reload`. |
| **Błąd uprawnień / brak tabeli** (`ORA-00942`, `ORA-00904`, `ORA-01031`) | Klasyfikacja `SCHEMA` → powolny backoff **`300 s`** + metryka `poller_db_errors_total{category="schema"}`. | Nie zalewa bazy nieudanymi zapytaniami co kilka sekund. |
| **Pełny dysk / błąd I/O lokalnego WAL** | Dedykowana kategoria błędu **`BUFFER`** (`state=BUFFER_ERROR`, `truncate` urwanej ramki). | Nie jest mylony z awarią Oracle i nie otwiera Circuit Breakera zdrowych endpointów Vectora. |
| **`TRUNCATE` + reset sekwencji `SQ_STLOG`** | Wykrycie `MAX(ID) < fetchedId` + licznik `poller_sequence_resets_total`. Dla `warn_and_halt`: prawdziwy stan **`HALTED`** (`poller_db_up=0`, zamknięcie puli). Dla `warn_and_reset`: zerowanie checkpointu + inkrementacja **`epoch`**. | Brak cichego gubienia nowych logów i brak cofania kursora przez spóźnione `ack`. |
| **Awaria HAProxy (load balancera)** | Niezależny **Circuit Breaker** (`CLOSED → OPEN → HALF_OPEN`) per endpoint (`circuitFailureThreshold=3`, `circuitOpenDurationMs=10 s`). Po otwarciu CB na `primary` ruch przełącza się automatycznie w round-robin na `fallback` (`vector-1/2/3`), a co `10 s` pojedyncza sonda `HALF_OPEN` sprawdza powrót HAProxy. DNS TTL w JVM = `10 s`. | Ciągłość dostarczania bez utraty paczek i automatyczny powrót na HAProxy po jego uruchomieniu. |
| **Całkowita awaria HAProxy + wszystkich Vectorów** | Sender przechodzi na exponential backoff (`1 s → 30 s` z jitterem), paczki akumulują się bezpiecznie w Segment WAL na dysku (do `85%` limitu `diskMaxMb`, potem backpressure). | Zero utraty danych i stabilny RAM dzięki `ramQueueCapacity`. |
| **Za duża paczka (`HTTP 413 Payload Too Large`)** | Zamyka `HALF_OPEN` (endpoint żyje), rozpakowuje i dzieli paczkę JSON na **2 równe połowy** z wyliczeniem dokładnych `minId`/`maxId`, wrzuca obie do WAL i zwalnia oryginał przez `ackSplitParent` (bez przedwczesnego przesuwania `ackedId`). Pojedyncze nierozbijalne zdarzenie > limit trafia do DLQ. | Brak zablokowania kolejki przez pojedynczy gigantyczny batch; poprawne checkpointy. |
| **Przeciążenie downstreamu (`HTTP 429`)** | Respektuje nagłówek `Retry-After` (z bezpiecznym limitem max `300 s`) lub exponential backoff. | Łagodnie zwalnia wysyłkę bez zrywania gwarancji *at-least-once*. |
| ***Poison pill* (`HTTP 400` / `422`)** | Zamyka `HALF_OPEN` (nie blokuje endpointu!), po `poisonPillMaxAttempts` (domyślnie `3`) przenosi paczkę do **`dlq/`** z obciętym body błędu (max 1 KB). | Jedna błędna paczka nie blokuje strumienia ani nie zawiesza Circuit Breakera. |
| **Błąd w konfiguracji YAML / brak sekretu** | Ścisła walidacja (`FAIL_ON_UNKNOWN_PROPERTIES=true`, fail-fast dla brakujących `${VAR}` bez domyślnej, regex nazwy bazy `^[A-Z0-9_]+$` przeciw path traversal, maskowanie hasła w `toString()`). Walidacja przed startem HTTP. | Brak ryzyka startu z pustym hasłem (`ORA-01017`) ani „zombie JVM”. |
| **Hot-reload bez restartu (`POST /admin/reload`)** | Czeka na czyste zakończenie starego workera (`Future.get(10 s)`), usuwa jego metryki z Micrometer, startuje nowy; raportuje `restart_required_for` dla zmian w `vector`/`buffer`/`httpPort`. | Brak równoległych duplikatów dla tej samej bazy i brak martwych serii w Prometheusie. |
| **Crash JVM / OOM / `SIGTERM`** | `-XX:+ExitOnOutOfMemoryError` w `Dockerfile`, `catch (Throwable)` w wątkach roboczych, `stop_grace_period: 30s`. Graceful shutdown: stop Oracle → dokończenie aktywnych wysyłek HTTP (bez busy-spinu, reszta czeka w WAL) → `fsync` & close WAL → stop HTTP. | Szybkie, czyste zamykanie (~1,5 s) i bezstratne odtworzenie stanu po restarcie. |

### 5. Endpointy HTTP (`:8081`), kluczowe metryki Prometheus i logowanie

| Endpoint | Metoda | Opis |
|---|---|---|
| `/health/live` | `GET` | Liveness probe (`200 OK`, `{"status":"UP"}`). |
| `/health/ready` | `GET` | Readiness probe (`200 OK` lub `503 Service Unavailable` gdy aktywny backpressure WAL). |
| `/status` | `GET` | Pełny snapshot JSON: stan bufora WAL (`queued_batches`, `ram_cached_payloads`, `oldest_batch_age_sec`, `disk_bytes`, `disk_free_bytes`, `dlq_batches`, `dlq_bytes`), stan Circuit Breakerów i statystyki per baza PDB (`state`, `up`, `lag_seconds`, `epoch`, `fetched_id`, `acked_id`, `last_error`). |
| `/metrics` | `GET` | Metryki Prometheus (Micrometer): `poller_events_fetched_total`, `poller_events_sent_total`, `poller_db_up`, `poller_db_lag_seconds`, `poller_db_poll_duration_seconds`, `poller_db_errors_total{category}`, `poller_sequence_resets_total`, `poller_buffer_disk_bytes`, `poller_buffer_disk_free_bytes`, `poller_buffer_queued_batches`, `poller_buffer_queued_events`, `poller_buffer_ram_cached_payloads`, `poller_buffer_oldest_batch_age_seconds`, `poller_buffer_backpressure_active`, `poller_buffer_dlq_batches`, `poller_buffer_dlq_bytes`, `poller_vector_requests_total`, `poller_vector_circuit_open`, `poller_vector_http_duration_seconds` + metryki JVM/GC/CPU. |
| `/admin/reload` | `POST` | Przeładowanie `poller.yaml` bez restartu procesu (dodaje, aktualizuje lub usuwa workery PDB). |
| `/admin/checkpoints/reset` | `POST` | Reset checkpointu w locie bez restartu (opcjonalnie `?db=PDB_...&id=0`, domyślnie wszystkie bazy do `0`, podbija `epoch` i wznawia bazy ze stanu `HALTED`). |
| `/admin/dlq` | `GET` | Lista plików i metadanych paczek znajdujących się w katalogu `dlq/`. |
| `/admin/dlq/replay` | `POST` | Ponowne wrzucenie paczek z `dlq/` do kolejki WAL (opcjonalny filtr `?db=PDB_PAY_PROD`). |

* **Logowanie**: domyślnie czytelny format tekstowy UTC (`STDOUT_TEXT`); ustawienie zmiennej środowiskowej `POLLER_LOG_APPENDER=STDOUT_JSON` przełącza logi na strukturalny JSON (`logstash-logback-encoder`).
* **Zmierzone zużycie zasobów w labie**: **`~205–245 MiB RAM`** dla `java-poller` vs **`~1 390–1 940 MiB RAM`** dla `logstash-tier1 + logstash-tier2` (**5,7×–8,2× mniej RAM** i **3,5×–5,7× mniej CPU** przy szybszym starcie ~1,5 s vs 21–40 s).

### 6. Budowanie w środowisku airgapped (100% offline)

`java-poller` nie wymaga Oracle Instant Client ani żadnych bibliotek natywnych systemu (korzysta z czystego sterownika thin `ojdbc11` i składa pojedynczy fat-JAR `poller.jar`). Do budowania ze źródeł bez dostępu do internetu przygotowano dedykowany [`java-poller/Dockerfile.offline`](java-poller/Dockerfile.offline) oraz skrypt [`scripts/prepare_airgap_bundle.sh`](scripts/prepare_airgap_bundle.sh).

#### Co trzeba pobrać i przenieść do airgapu
* **Wariant Docker**:
  * Obrazy bazowe (w architekturze docelowej, np. `linux/amd64`): `maven:3.9.9-eclipse-temurin-21-alpine` oraz `eclipse-temurin:21-jre-alpine`.
  * Kompletne lokalne repozytorium Mavena (`m2-offline`) — wszystkie zależności z [`java-poller/pom.xml`](java-poller/pom.xml) (`ojdbc11`, `HikariCP`, `jackson-*`, `micrometer`, `slf4j`, `logback`, `logstash-logback-encoder`, `junit-jupiter`), ich zależności przechodnie oraz pluginy (`maven-surefire-plugin`, `maven-shade-plugin` i domyślne pluginy cyklu `clean package`).
  * Źródła `java-poller/` (`pom.xml`, `src/`, `Dockerfile.offline`, `config/poller.yaml`).
* **Wariant natywny (bez Dockera → sam `poller.jar`)**:
  * **JDK 21** (do uruchomienia na produkcji wystarczy **JRE 21**) + **Apache Maven 3.9.9** *(ta sama wersja Mavena co przy generowaniu cache'a, aby zgadzały się domyślne wersje pluginów z Super POM)* + archiwum `java-poller-m2-offline.tar.gz` i źródła.

#### Krok 1 — Przygotowanie i weryfikacja paczki na maszynie z internetem
```bash
# Pełna paczka (obrazy bazowe + kompletny cache Mavena + źródła + SHA256SUMS)
./scripts/prepare_airgap_bundle.sh --platform linux/amd64

# Tylko cache Mavena + źródła (np. pod build natywny JDK/Maven lub wewnętrzny registry obrazów)
./scripts/prepare_airgap_bundle.sh --skip-images

# Opcjonalnie z gotowym fat-JAR (poller.jar) i zbudowanym obrazem Docker
./scripts/prepare_airgap_bundle.sh --with-prebuilt
```
Skrypt wykonuje pełny `mvn clean package` (wraz z testami JUnit 5), usuwa pliki `_remote.repositories` / `*.lastUpdated`, **weryfikuje build w 100% bez sieci** (`docker run --network none ... mvn -B -o` oraz `docker build --network none -f Dockerfile.offline`) i zapisuje paczkę wraz z `SHA256SUMS` w `dist/airgap-java-poller/`.

> **Dlaczego osobny `Dockerfile.offline`?** Standardowy [`java-poller/Dockerfile`](java-poller/Dockerfile) wykonuje `mvn dependency:go-offline` oraz `apk add --no-cache wget` (co wymaga internetu). [`java-poller/Dockerfile.offline`](java-poller/Dockerfile.offline) kopiuje `m2-offline` do `/root/.m2/repository`, buduje z flagą `mvn -B -o` i pomija `apk add` (obraz `eclipse-temurin:21-jre-alpine` posiada już wbudowany `wget` z BusyBoxa wystarczający do healthchecka).

#### Krok 2 — Budowanie w środowisku airgapped
```bash
# Weryfikacja sum kontrolnych
cd airgap-java-poller
sha256sum -c SHA256SUMS

# --- Wariant Docker ---
docker load -i java-poller-base-images.tar.gz
tar -xzf java-poller-src.tar.gz
tar -xzf java-poller-m2-offline.tar.gz -C java-poller

docker build --network none \
  -f java-poller/Dockerfile.offline \
  -t oracle-log4plsql-java-poller:latest \
  ./java-poller

# Opcjonalnie: jeśli obrazy bazowe pochodzą z wewnętrznego registry (Harbor/Artifactory):
# docker build --network none \
#   --build-arg BUILDER_IMAGE=registry.internal/maven:3.9.9-eclipse-temurin-21-alpine \
#   --build-arg RUNTIME_IMAGE=registry.internal/eclipse-temurin:21-jre-alpine \
#   -f java-poller/Dockerfile.offline -t oracle-log4plsql-java-poller:latest ./java-poller

# --- Wariant natywny (bez Dockera: JDK 21 + Maven 3.9.9) ---
tar -xzf java-poller-src.tar.gz
tar -xzf java-poller-m2-offline.tar.gz -C java-poller
cd java-poller
mvn -B -o -Dmaven.repo.local=./m2-offline clean package

POLLER_CONFIG=/etc/poller/poller.yaml \
ORACLE_RO_PASSWORD='...' \
java -XX:MaxRAMPercentage=75.0 -XX:+ExitOnOutOfMemoryError \
     -Dsun.net.inetaddr.ttl=10 -jar target/poller.jar
```
*(Jeśli w airgapie działa wewnętrzny Nexus/Artifactory z lustrem Maven Central, zamiast `m2-offline` i flagi `-o` wystarczy przekazać własny `settings.xml`.)*

---

## Monitoring (Prometheus + Grafana + HAProxy Stats)

Wszystkie komponenty są automatycznie podpięte do **Prometheusa** (`http://localhost:9092`) i zwizualizowane w **Grafanie** (`http://localhost:3000`, bez logowania):

1. **Lab Overview (`01-lab-overview.json`)** *(domyślny ekran startowy Grafany)*:
   * Porównanie **EPS** i zużycia **JVM Heap**: `java-poller` vs `logstash-tier1` vs `logstash-tier2` vs `opensearch`.
   * Rozkład ruchu **HAProxy** na 3 węzły `vector-1`, `vector-2`, `vector-3` (równomierne ~33%/33%/33% dzięki `option http-server-close` i `balance roundrobin`).
   * Liczba dokumentów w OpenSearch Data Streams w podziale na bazę PDB, kolektor i węzeł Vectora.
2. **Java 21 Poller — Deep Dive (`02-java-poller-deep-dive.json`)**:
   * Stan bufora Segment WAL (bajty na dysku, wolne miejsce na partycji, kolejka paczek/zdarzeń, wiek najstarszej niepotwierdzonej paczki, backpressure, DLQ).
   * Stan Circuit Breakerów i wykres `poller_vector_requests_total` w podziale na `primary` (HAProxy) vs `fallback` (bezpośrednie Vectory) — idealny do obserwacji testu `./scripts/simulate_haproxy_outage.sh`.
   * Per-PDB status (`poller_db_up`), lag w sekundach (`poller_db_lag_seconds`), EPS, średnia latencja zapytań Oracle oraz błędy wg kategorii (`transient` / `auth` / `schema` / `buffer`).
3. **HAProxy — Load Balancer & Vector Cluster (`03-haproxy-cluster.json`)**:
   * Status frontendu `vector_ingest` i aktywnych serwerów `vector-1/2/3`, podział requestów round-robin, kody odpowiedzi `2xx/4xx/5xx`, średni czas odpowiedzi per backend, ruch sieciowy (Bytes In/Out), błędy/retry i głębokość kolejki.
4. **Vector Cluster (3× Nodes) — Parsing, Buffers & OpenSearch Sink (`04-vector-cluster.json`)**:
   * EPS na wejściu (`logstash_http`), w transformacjach VRL (`parse_log4plsql`, `route_by_severity`) i na wyjściu do OpenSearch (`opensearch_all`) per węzeł `vector-1/2/3`, latencje HTTP server i RTT klienta OpenSearch, przepustowość w bajtach, wewnętrzne bufory oraz utylizacja komponentów.
5. **Benchmark: Logstash vs Java 21 Poller (`05-logstash-vs-java-benchmark.json`)**:
   * Bezpośrednie zestawienie EPS, łącznego RAM (Heap + Non-Heap), CPU (% rdzenia), efektywności pamięciowej (`EPS / 100 MiB`), czasu GC, liczby wątków OS oraz indeksowania per PDB.
6. **HAProxy Stats UI**: http://localhost:8404/stats (live podgląd healthchecków `vector-1/2/3` i kolejek).

---

## Wyniki benchmarków wydajnościowych (Java 21 Poller vs Logstash)

Przeprowadzono **3 scenariusze benchmarkowe** na 8 bazach Oracle PDB (**4 PDB → Java 21 Poller**, **4 PDB → Logstash Tier 1 + Tier 2**), oba kolektory z oficjalnym `ojdbc11`, kursorem bez `OFFSET`, `FETCH FIRST 50000`, buforem 2 s na `COMMIT` i kompresją HTTP `gzip` (Java Poller dodatkowo z trwałym zapisem `fsync` w Segment WAL). Pełny raport HTML znajduje się w [`reports/benchmark-logstash-vs-java-poller.html`](reports/benchmark-logstash-vs-java-poller.html).

![Grafana Benchmark: Logstash vs Java 21 Poller](reports/assets/benchmark-grafana-5m.jpg)

### Test 1: Ciągłe obciążenie 5 min (`./scripts/run_benchmark_5m.sh 300` — 1,25 mln dok., limit zapisu Oracle)

| Metryka | **Java 21 Poller** *(1 kontener, 4 PDB)* | **Logstash** *(Tier 1 + Tier 2, 4 PDB)* | Przewaga Java 21 Pollera |
|---|---:|---:|---|
| **Dostarczone do OpenSearch** | **629 566** (100%) | **620 561** (100%) | łącznie **1 250 127 dok.** bez strat |
| **Średni throughput (EPS)** | **2 098,6 EPS** | **2 068,5 EPS** | łącznie **4 167,1 EPS** (limit zapisu Oracle) |
| **Średni RAM kontenera** | **238,0 MiB** *(max 244,8 MiB)* | **1 937,6 MiB** *(max 1 950,9 MiB)* | **8,1× mniej RAM** |
| **Średnie CPU (100% = 1 rdzeń)** | **3,2%** *(max 14,2%)* | **18,6%** *(tier2 max 89,7%)* | **5,7× mniej CPU** |
| **Efektywność RAM (EPS / 100 MiB)** | **881,6 EPS** | **106,8 EPS** | **8,3× wyższa** |
| **Efektywność CPU (EPS / 1 rdzeń)** | **~64 837 EPS/rdzeń** | **~11 133 EPS/rdzeń** | **5,8× wyższa** |

### Test 2: Pre-Fill + Full-Throttle E2E Drain (`./scripts/run_benchmark_prefill.sh 250000` — 2,0 mln dok., limit OpenSearch)

Tabele wszystkich 8 PDB zostały najpierw wypełnione po **250 000 dojrzałych wierszy** (**1 000 000 dla Javy** vs **1 000 000 dla Logstasha**), po czym oba kolektory wystartowały równocześnie z pełną prędkością przez HAProxy → 3× Vector (VRL) → OpenSearch Data Streams:

| Metryka | **Java 21 Poller** *(1 kontener, 4 PDB)* | **Logstash** *(Tier 1 + Tier 2, 4 PDB)* | Relacja |
|---|---:|---:|---|
| **Dostarczone do OpenSearch** | **1 000 002** (100%) | **1 000 011** (100%) | łącznie **2 000 013 dok.** (zero strat) |
| **Czas startu do 1. wpisu** | **~1,5 s** | **~40 s** *(boot JVM + JRuby)* | Java startuje ~25× szybciej |
| **Drenaż E2E (wall-clock / aktywne okno)** | **90 s (11 111 EPS)** / **~89 s (11 236 EPS)** | **122 s (8 197 EPS)** / **~87 s (11 494 EPS)** | Java kończy **32 s wcześniej** |
| **Odczyt Oracle → WAL (Java)** | **68 s → 14 706 śr. EPS** *(peak 25 600 EPS)* | — | max WAL: **5,8 MB** (`queued=290`, zero backpressure) |
| **Średni RAM (aktywne okno)** | **243,9 MiB** *(max 276,2 MiB)* | **1 391,5 MiB** *(max 1 634,5 MiB)* | **5,7× mniej RAM** |
| **Średnie CPU (aktywne okno)** | **41,2%** *(max 150,6%)* | **217,4%** *(max 437,8% łącznie)* | **5,3× mniej CPU** |
| **Efektywność RAM / CPU** | **4 607 EPS/100 MiB** • **~27 270 EPS/rdzeń** | **826 EPS/100 MiB** • **~5 287 EPS/rdzeń** | **5,6× RAM / 5,2× CPU** |

*Wąskim gardłem E2E powyżej 20 000 EPS stał się `loglab-opensearch` (śr. **261% CPU**, max **370%**) oraz 3× Vector VRL (po ~95% CPU każdy, rozdział HAProxy: **33,35% / 33,33% / 33,33%**; sam HAProxy zużył zaledwie **1,9% CPU** i **12,2 MiB RAM**).*

### Test 3: Pre-Fill + Vector BLACKHOLE — czysty sufit pollerów (`./scripts/run_benchmark_blackhole.sh 200000` — 1,6 mln zdarzeń)

Węzły `vector-1/2/3` zostały tymczasowo przełączone przez [`vector/docker-compose.blackhole.yml`](vector/docker-compose.blackhole.yml) na sink `blackhole` (bez VRL, dysku NDJSON i OpenSearch), zdejmując jakiekolwiek ograniczenie downstreamu (Vector zużył jedynie ~9% CPU/węzeł, HAProxy 2,1% CPU przy ~88 000 EPS łącznego piku):

| Metryka | **Java 21 Poller** *(1 kontener, 4 PDB, WAL `fsync`)* | **Logstash** *(Tier 1 + Tier 2, 4 PDB)* | Przewaga Java 21 Pollera |
|---|---:|---:|---|
| **Zdarzenia potwierdzone HTTP 200 OK** | **800 008** (100%) | **800 000** (100%) | łącznie **1 600 008** (33,31 / 33,34 / 33,34% na Vectorach) |
| **Czas drenażu od startu (wall-clock)** | **36 s** *(22 222 śr. EPS)* | **57 s** *(14 035 śr. EPS, boot 21 s)* | **1,58× szybciej** (koniec 21 s wcześniej) |
| **Aktywne okno drenażu (po boocie)** | **~32 s → 25 000 śr. EPS** *(peak 35 000 EPS)* | **~38 s → 21 053 śr. EPS** *(peak 59 250 EPS\*)* | **1,19× szybciej (ciągły drenaż bez przerw crona)** |
| **Średni RAM (aktywne okno)** | **204,8 MiB** *(max 229,4 MiB)* | **1 669,3 MiB** *(max 1 686,5 MiB)* | **8,2× mniej RAM** |
| **Średnie CPU (aktywne okno)** | **72,0%** *(max 165,4%)* | **250,2%** *(max 822,4% łącznie)* | **3,5× mniej CPU** (5× niższe piki) |
| **Efektywność RAM (`EPS / 100 MiB`)** | **12 206 EPS / 100 MiB** | **1 261 EPS / 100 MiB** | **9,7× wyższa** |
| **Efektywność CPU (`EPS / 1 rdzeń`)** | **34 714 EPS / rdzeń** | **8 415 EPS / rdzeń** | **4,1× wyższa** |

*\*Logstash osiąga chwilowe piki do 59k EPS gdy 4 inputy JDBC odpalają się jednocześnie, po czym spada do 0 EPS czekając na kolejny 10-sekundowy tick harmonogramu Tier 2 — Java Poller automatycznie przechodzi w tryb catch-up (`waitMs = 250 ms`).*

### Test 4: 10-minutowy Soak Test stabilności — Vector BLACKHOLE + `--fast-schedule` (`./scripts/run_soak_blackhole.sh 600 --fast-schedule` — 62,4 mln zdarzeń, >103 000 EPS łącznie!)

Wykorzystując istniejące ~7 mln wierszy w 8 bazach PDB i zapętlając odczyt w locie przez pełne **10 minut** (Java: 34 resety `POST /admin/checkpoints/reset` z 0 ms przestoju; Logstash: 18 hot-reloadów `config.reload.automatic` + `clean_run => true` + `--fast-schedule */2s`), zweryfikowano długookresową stabilność oraz zysk z optymalizacji zapisu `checkpoints.json` (Wariant 1: flush co 1 s + obowiązkowo przed kasowaniem segmentów WAL + odbudowa z WAL w recovery):

| Metryka (600 s, `--fast-schedule */2s`, Vector BLACKHOLE) | **Java 21 Poller** *(przed Wariantem 1, 603 s)* | **Java 21 Poller** *(Wariant 1, 602 s)* | **Logstash** *(Tier 1+2, `*/2s`, 602 s)* | Przewaga Java (Wariant 1) vs Logstash |
|---|---:|---:|---:|---|
| **Zdarzenia potwierdzone HTTP 200 OK** | 20 602 601 | **32 673 612** | **29 806 684** | **+2,87 mln więcej przez Javę** (62,42M łącznie!) |
| **Średnie EPS (aktywne okno)** | 34 568 EPS *(peak 66 333)* | **54 914 EPS (+59%!)** | **51 480 EPS** | **1,07× szybciej Java** (peak **99 000** vs 82 333) |
| **Stabilność EPS (1. połowa → 2. połowa)** | 34 336 → 34 800 EPS | **54 962 → 54 867 EPS** | 51 304 → 51 642 EPS | **odchylenie -0,17%** przez 10 min (zero degradacji) |
| **Średni RAM (trend 1H → 2H)** | 266,0 MiB *(269 → 262)* | **259,1 MiB** *(263 → 255, max 297)* | **1 957,1 MiB** *(1 859 → 2 053, max 2 069)* | **7,6× mniej RAM** (brak wycieków; w Logstashu +194 MiB) |
| **Średnie CPU (100% = 1 rdzeń)** | 55,1% *(0,55 rdzenia)* | **67,7%** *(0,68 rdzenia, max 135%)* | **494,8%** *(4,95 rdzenia, max 873%)* | **7,3× mniej CPU** przy wyższym EPS! |
| **Efektywność RAM (`EPS / 100 MiB`)** | 12 997 EPS | **21 194 EPS / 100 MiB** | 2 630 EPS / 100 MiB | **8,1× wyższa** |
| **Efektywność CPU (`EPS / 1 rdzeń`)** | 62 760 EPS | **81 164 EPS / rdzeń** | 10 404 EPS / rdzeń | **7,8× wyższa** |

*Przy ciągłym ruchu **~103 700 EPS** (`62 416 796` zdarzeń w 602 s) pojedynczy `loglab-haproxy` zużył zaledwie **5,9% CPU** i płaskie **14,5 MiB RAM** (`14 → 14 MiB`), dzieląc ruch na 3 węzły Vectora w proporcji **33,34% / 33,33% / 33,32%**. W logach `java-poller` zanotowano **0 ostrzeżeń i 0 błędów**, `max WAL = 9,4 MB`, `max queued = 6`, a po zakończeniu skrypt czysto przywrócił oryginalne checkpointy i tryb E2E.*

---

## OpenSearch Data Stream — jak działa w tym labie

Lab zapisuje zdarzenia do natywnego **Data Streamu** OpenSearch zamiast do zwykłych indeksów dziennych:

* **Konwencja nazewnictwa i dynamiczny routing**: `<type>-<dataset>-<namespace>` z `namespace: "{{ oracle.env }}"` → automatyczny podział na **`logs-oracle.log4plsql-prod`** (6 baz `prod`) oraz **`logs-oracle.log4plsql-uat`** (2 bazy `uat`) w `vector/vector.yaml` (`mode: data_stream`).
* **Index Template (`opensearch/index-template.json`)**: dopasowany wzorcem `logs-oracle.log4plsql-*`, z blokiem `"data_stream": { "timestamp_field": { "name": "@timestamp" } }` oraz jawnym mapowaniem pól (`@timestamp` jako `date`, `oracle.source_db`/`oracle.env`/`pipeline.collector_instance`/`log.level`/`parse_format` jako `keyword`, `oracle.tlog_id` jako `long`).
* **Kolejność inicjalizacji (`opensearch-init`)**: jednorazowy kontener `opensearch-init` wgrywa szablon i tworzy oba Data Streamy **zanim** wystartuje Vector (`condition: service_completed_successfully`). Gwarantuje to, że OpenSearch nie utworzy zwykłego indeksu przez auto-creation.
* **Indeksy bazowe i rollover**: dokumenty trafiają do ukrytych indeksów bazowych `.ds-logs-oracle.log4plsql-prod-000001` oraz `.ds-logs-oracle.log4plsql-uat-000001`. Na produkcji rollover i retencję kontroluje polityka **ISM (Index State Management)**.
* **Semantyka append-only (`create`) i brak kolizji `doc_id`**: wszystkie 8 baz PDB ma własne sekwencje `SQ_STLOG` od `1`, więc Vector buduje unikalne `doc_id = <SOURCE_DB>-tlog-<ID>` (np. `PDB_ERP_PROD-tlog-42`, `PDB_PAY_PROD-tlog-42`), a o brak duplikatów dbają osobne checkpointy (`last_run_<db>.yml` w Logstashu / `checkpoints.json` w Java Pollerze).

---

## Scheduling pipeline'ów w Logstashu

Scheduling jest realizowany **wewnątrz pluginu `logstash-input-jdbc`** za pomocą wbudowanego **Rufus-schedulera** (6-polowy cron z sekundami na pierwszej pozycji: `sekunda minuta godzina dzień miesiąc dzień_tygodnia`), bez użycia zewnętrznego crona w systemie:

* **Źródło prawdy i generowanie**: harmonogramy każdej bazy zdefiniowano w [`inventory/databases.json`](inventory/databases.json), a [`scripts/render_configs.py`](scripts/render_configs.py) generuje na ich podstawie konfiguracje `logstash/generated/tier1` i `logstash/generated/tier2`.
* **`logstash-tier1` (dedykowane pipeline'y)**: dwie niezależne konfiguracje w `pipelines.yml` (`pdb_erp_prod` i `pdb_pay_prod`), każda z własnym wątkiem inputu, kolejką i pulą workerów — polling co 3 s z przesunięciem `+0s` / `+1s`.
* **`logstash-tier2` (wspólny pipeline)**: jeden pipeline `tier2_shared` zawierający 4 bloki `input { jdbc { ... } }`. Każdy blok `jdbc` uruchamia własną instancję `Rufus::Scheduler` we własnym wątku wejściowym — dzięki temu awaria lub timeout jednej bazy nie blokuje harmonogramu pozostałych baz w tym samym pipeline'ie.
* **Brak nakładania się cykli (`overlap: false`)**: jeśli zapytanie dla danej bazy trwa dłużej niż interwał crona, Rufus-scheduler nie odpali drugiego równoległego cyklu — kolejny start nastąpi w najbliższym oknie po zakończeniu bieżącego.
* **Jitter (przesunięcia sekundowe)**: jawne listy sekund (`0,8,16...`, `2,10,18...`, `4,12,20...`, `6,14,22...`) rozkładają zapytania w czasie, eliminując efekt *thundering herd*.
* **Zapis stanu**: na końcu każdego udanego cyklu dany input zapisuje ostatnie `ID` w osobnym pliku `/usr/share/logstash/state/last_run_<db>.yml`.

> **Wskazówka produkcyjna**: dla idealnie równych odstępów również na granicy minuty wybieraj interwały będące dzielnikami `60` (np. **5 s, 10 s, 15 s, 20 s lub 30 s**), a przy dużej flocie wyliczaj przesunięcie automatycznie w szablonie jako `offset = indeks_bazy % interwał`.

---

## Scenariusze testowe warte sprawdzenia

### 1. Symulacja awarii HAProxy (failover Java Pollera na węzły Vectora + powrót na primary)
```bash
./scripts/simulate_haproxy_outage.sh
```
Zatrzymuje kontener `haproxy`, pokazuje natychmiastowe otwarcie Circuit Breakera na `primary` i przełączenie Java Pollera na `fallback` (`vector-1/2/3`), a po ponownym starcie `haproxy` automatyczny powrót ruchu na primary (widoczny na żywo na wykresie *Vector HTTP Requests by Role* w Grafanie).

### 2. Symulacja awarii / okna serwisowego 1 bazy (izolacja i auto-odzyskiwanie)
```bash
./scripts/simulate_db_outage.sh
```

### 3. Testy jednostkowe i integracyjne (Java JUnit 5 + Vector VRL)
```bash
./scripts/test_java_poller.sh   # 17 testów JUnit 5: WAL recovery, SIGKILL ze starym checkpoints.json, kwarantanna CRC, monotoniczny batchId, epoki, spill RAM, DLQ replay, 503 failover, HALF_OPEN 400, 413 split, ORA-01017, YAML
./scripts/test_vrl.sh           # 4 testy VRL Vectora
```

### 4. Automatyczny pakiet 6 testów chaosu i skali 170 baz (`./scripts/run_chaos_suite.sh`)
```bash
./scripts/run_chaos_suite.sh            # wszystkie 6 testów (automatyczny backup i restore stanu)
./scripts/run_chaos_suite.sh 1 2 3 5 6  # tylko wybrane numery testów
```
Zweryfikowane wyniki wszystkich 6 testów na żywym labie (**6/6 PASS**):

| # | Scenariusz chaosu / skali | Zmierzony wynik (live E2E) | Status |
|---|---|---|---|
| **1** | **Twardy `SIGKILL`** w połowie drenażu 60 000 wierszy E2E | `WAL recovery` odzyskał 2 paczki z dysku; audyt OpenSearch: **60 000 / 60 000 unikalnych ID (0 braków)**, dokładnie 1 000 duplikatów *at-least-once* z 2 paczek w locie w chwili `SIGKILL`. | ✅ PASS |
| **2** | **Całkowita awaria downstreamu** (HAProxy + 3× Vector OFF) | **RAM spill** (`ram_cached=10/10` przy `queued=28` — 18 paczek doczytanych z dysku WAL), **Backpressure** (`disk=1874 KB > 85%`, `/health/ready → HTTP 503`), a po powrocie Vectorów pełny drenaż **12 000 / 12 000** (0 braków, 0 duplikatów) i powrót na `HTTP 200`. | ✅ PASS |
| **3** | **Ochrona konta Oracle (`ORA-01017`)** przez 35 s (> cykl Hikari) | `PDB_ARCH_UAT` natychmiast `AUTH_PAUSED` (`errs=1` po 35 s — zero prób w tle!), w Oracle `ACCOUNT_STATUS = OPEN`, **`LCOUNT delta = +0`**, pozostałe 3 PDB `HEALTHY`; po przywróceniu hasła + `/admin/reload` natychmiastowy powrót do `HEALTHY`. | ✅ PASS |
| **4** | **Skala docelowa — 170 baz Oracle** (15 T1 + 45 T2 + 110 T3) w 1 kontenerze | **170 / 170 `HEALTHY`**, RAM kontenera zaledwie **222,4 MiB** (Heap `67 MiB` — ~110×–180× mniej niż ~25–40 GiB dla ~15 Logstashy!), tylko **49 wątków OS**, `/metrics` (`1 097` serii) w **5,4 ms**, hot-reload `(+5/~5/-5)` w **3,79 s**. | ✅ PASS |
| **5** | **Live `TRUNCATE` + reset `SQ_STLOG`** (`warn_and_halt`) | Wykryto `MAX(ID)=50 < fetchedId`, baza przeszła w **`HALTED`** (`up=false`, `poller_sequence_resets_total=1.0`), po `POST /admin/checkpoints/reset?db=PDB_ARCH_UAT&id=0` natychmiast wznowiła do `HEALTHY` i dostarczyła `50/50`. | ✅ PASS |
| **6** | **Live DLQ + Replay + `STDOUT_JSON` + `Europe/Warsaw`** | Mock `HTTP 400` zrzucony do `dlq/` (`GET /admin/dlq`), `POLLER_LOG_APPENDER=STDOUT_JSON` zweryfikowany (10 poprawnych linii JSON), `POST /admin/dlq/replay` wyczyścił DLQ i dostarczył **25 / 25** do OpenSearch z dokładną konwersją `18:00:00 CET → 2026-12-09T17:00:00Z`. | ✅ PASS |

### 5. Restart jednej instancji Logstasha bez wpływu na drugą i bez duplikatów
```bash
./scripts/verify_pipeline.sh
docker compose restart logstash-tier1
# logstash-tier2 nadal pracuje bez przerwy, a tier1 wznawia od zapisanych last_run_*.yml
./scripts/verify_pipeline.sh
```

### 6. Test dużego obciążenia (burst na Tier 1 + `vector top`)
W jednym terminalu uruchom:
```bash
docker compose exec vector-1 vector top
```
W drugim wrzuć 2000 rekordów do `PDB_ERP_PROD`:
```bash
docker compose exec log-generator python /app/generator.py --burst 2000 --db PDB_ERP_PROD
```

### 7. Test rollover Data Streamu w OpenSearch
```bash
# Sprawdź bieżące indeksy bazowe obu Data Streamów
docker compose exec -T opensearch curl -sf "http://localhost:9200/_data_stream/logs-oracle.log4plsql-*?pretty"

# Wykonaj ręczny rollover dla prod (powstanie nowy indeks zapisu .ds-logs-oracle.log4plsql-prod-000002)
docker compose exec -T opensearch curl -sf -X POST "http://localhost:9200/logs-oracle.log4plsql-prod/_rollover?pretty"
```

---

## Wydajność i strojenie produkcyjne (Logstash vs `log4plsql`)

### Szacowana przepustowość jednej instancji Logstasha

Gdy Logstash pełni wyłącznie rolę lekkiego ekstraktora JDBC (a całe parsowanie i normalizację wykonuje Vector), realna wydajność jednej instancji wynosi:

| Konfiguracja | Przewidywane EPS (wpisów/s) | Komentarz |
|---|---|---|
| **Domyślna z labu** (512 MB heap, `jdbc_paging_enabled => true`, `jdbc_page_size => 1000`, `batch.size => 250`, polling co 5 s) | **~1 500 – 4 000 EPS** | W zupełności wystarcza do testów i typowych systemów PL/SQL; stronicowanie `OFFSET` staje się hamulcem przy dużych spiętrzeniach. |
| **Dostrojona produkcyjnie** (2–4 GB heap, 2–4 vCPU, kursor bez `OFFSET`, `fetch_size => 5000`, `batch.size => 1000–2000`, `http_compression => true`) | **~8 000 – 20 000+ EPS** | Ograniczeniem przestaje być Logstash, a staje się I/O w Oracle, serializacja JSON i wydajność downstreamu. |

### Główne wąskie gardła i ryzyka

1. **Zapis do tabeli `TLOG` w Oracle (`log file sync`)**: oryginalny `log4plsql` przy każdym wpisie `PLOG.*` wykonuje `PRAGMA AUTONOMOUS_TRANSACTION` + `COMMIT`. W praktyce na klasycznej bazie Oracle to sama tabela `TLOG` zwykle wysyca się wcześniej (kilkaset – kilka tys. EPS), zanim nasyci się jedna dobrze skonfigurowana instancja Logstasha.
2. **Jednowątkowość `logstash-input-jdbc`**: pojedynczy input JDBC wykonuje zapytania sekwencyjnie (kolejny cykl rusza dopiero po zakończeniu poprzedniego). Skalowanie ponad ~15–20k EPS wymaga podziału na kilka równoległych pipeline'ów (np. po `MOD(ID, N)` lub partycjach `TLOG`).
3. **Opóźnione `COMMIT`-y w Oracle przy wysokim EPS**: przy wielu równoległych sesjach sesja B może zatwierdzić `ID = 1002` minimalnie wcześniej niż sesja A zatwierdzi `ID = 1001`. Jeśli Logstash trafi dokładnie w to okno, przesunie `:sql_last_value` na `1002` i pominie `1001`. Mitigacja produkcyjna (szczególnie zalecana przy append-only Data Streamach): warunek bufora czasowego `AND t.ldate < SYSDATE - INTERVAL '2' SECOND`, który eliminuje wyścig z trwającymi transakcjami bez konieczności ponownego wysyłania rekordów.

### Kluczowe parametry strojenia pod wysoki wolumen

#### 1. Kursor bez `OFFSET` (`jdbc_paging_enabled => false` + `jdbc_fetch_size`)
* Przy `jdbc_paging_enabled => true` (`jdbc_page_size => 1000`) i nagłym przyroście np. 20 000 wierszy Logstash wysyła **20 osobnych zapytań** z rosnącym `OFFSET`/`ROWNUM` (zapytanie 20. skanuje i odrzuca 19 000 wpisów indeksu — koszt `O(N²)`).
* Ustawienie `jdbc_paging_enabled => false` oraz `jdbc_fetch_size => 5000` powoduje wysłanie **jednego** zapytania: Oracle otwiera pojedynczy kursor (`INDEX RANGE SCAN` po `PK_TLOG`) i strumieniuje wyniki w paczkach sieciowych po 5 000 wierszy — każdy rekord jest czytany **raz** (`O(N)`).

#### 2. `FETCH FIRST N ROWS ONLY` (keyset pagination / bezpieczny limit cyklu)
* Wyłączenie stronicowania JDBC bez żadnego limitu grozi tym, że po dłuższej przerwie (np. 2 mln zaległych wierszy) jeden cykl ciągnąłby całość w jednym zapytaniu i zaktualizował `:sql_last_value` dopiero na samym końcu.
* Dodanie klauzuli Oracle **`FETCH FIRST 50000 ROWS ONLY`** (od Oracle 12c+) ogranicza cykl do 50 000 wierszy pobieranych jednym kursorem bez `OFFSET`, natychmiast zapisuje nowe `:sql_last_value` i w kolejnym cyklu startuje od nowego `ID` (wzorzec *keyset pagination*).

#### 3. Kompresja HTTP i pula połączeń (`http_compression => true`, `pool_max`)
* Paczki `json_batch` z powtarzalnymi nazwami pól JSON kompresują się gzipem **5×–10×**.
* Włączenie `http_compression => true` w output `http` Logstasha wysyła nagłówek `Content-Encoding: gzip`, który źródło `http_server` w Vectorze rozpakowuje automatycznie bez zmian konfiguracji.
* Przy >5 000 EPS warto również zwiększyć `pipeline.batch.size` (np. `1000`–`2000`) i `pipeline.workers` w `logstash/config/pipelines.yml` oraz `pool_max => 50` w output `http`.

#### Przykładowy wariant wysokowydajny (`logstash/pipeline/oracle_log4plsql.conf`)
```ruby
input {
  jdbc {
    ...
    # Pojedynczy kursor zamiast stronicowania OFFSET
    jdbc_paging_enabled => false
    jdbc_fetch_size => 5000

    statement => "
      SELECT
        t.id,
        TO_CHAR(t.ldate, 'YYYY-MM-DD HH24:MI:SS') AS ldate_iso,
        t.lhsecs,
        t.llevel,
        lv.lcode AS llevel_code,
        t.lsection,
        t.ltexte,
        t.luser
      FROM LOG4PLSQL.TLOG t
      LEFT JOIN LOG4PLSQL.TLOGLEVEL lv ON lv.llevel = t.llevel
      WHERE t.id > :sql_last_value
      ORDER BY t.id ASC
      FETCH FIRST 50000 ROWS ONLY
    "
  }
}

output {
  http {
    url => "${VECTOR_URL}"
    http_method => "post"
    format => "json_batch"
    content_type => "application/json"
    http_compression => true
    pool_max => 50
    automatic_retries => 5
    retry_non_idempotent => true
  }
}
```

### Skalowanie dla dużej floty baz Oracle (np. ~170 baz o różnym EPS)

Przy kilkudziesięciu lub kilkuset bazach Oracle należy unikać dwóch skrajności:
* **1 instancja Logstasha na całą flotę** — ogromny narzut wątków i GC w jednej JVM, brak izolacji awarii, a restart konfiguracji jednej bazy przerywa odczyt pozostałych.
* **1 instancja Logstasha per baza (1:1)** — narzut samej JVM (~512 MB–1 GB RAM/instancja) oznacza >100 GB RAM nawet dla baz generujących śladowy ruch.

#### Rekomendowany podział warstwowy (Tiering wg EPS i SLA)

Przykładowa architektura dla ~170 baz Oracle sprowadza się do **~12–20 instancji Logstasha** (~25–40 GB RAM łącznie) kierujących ruch na **2–3 instancje Vectora za load balancerem (HA)**:

| Tier | Profil baz | Baz / instancję Logstasha | Konfiguracja |
|---|---|---|---|
| **Tier 1 — Heavy / Krytyczne** | Top ~5–15 baz (>500 EPS lub krytyczne SLA) | **1–3 bazy** (największe 1:1) | Osobny `pipeline.id` per baza, polling co **2–5 s**, `jdbc_paging_enabled => false` + `FETCH FIRST 50000`, 2–4 GB heap. Pełna izolacja efektu *noisy neighbor*. |
| **Tier 2 — Średni ruch** | ~30–50 baz (20–500 EPS) | **5–10 baz** | 1–2 wspólne pipeline'y (lub osobny `pipeline.id` przy ≤10 bazach), polling co **5–10 s**, 2–4 GB heap. |
| **Tier 3 — Long tail (niski ruch)** | ~110–130 baz (<20 EPS) | **20–30 baz** | **1 wspólny pipeline z wieloma blokami `input { jdbc { ... } }`** (jedna pula `pipeline.workers: 2–4`, niskie zużycie RAM), polling co **15–30 s**, 1–2 GB heap. |

#### Krytyczne zasady wdrożeniowe dla wielu baz

1. **Jednoznaczna identyfikacja bazy i routing Data Streamów**: każda baza ma własną sekwencję `SQ_STLOG` od `1`. Logstash musi dodawać unikalny identyfikator bazy (`source_db`) i środowiska (`env`), a Vector budować unikalne `doc_id = .oracle.source_db + "-tlog-" + to_string(tlog_id)` oraz kierować zdarzenia do odpowiedniego `namespace` Data Streamu (np. `logs-oracle.log4plsql-<env>`).
2. **Osobny plik stanu `last_run_metadata_path` per baza**: np. `/state/last_run_<DB_NAME>.yml` na trwałym wolumenie/PVC — nigdy współdzielony między bazami.
3. **Jitter w harmonogramie (`schedule`)**: rozłożenie startów pollingu w różnych sekundach (np. baza 1: `0,15,30,45 * * * * *`, baza 2: `1,16,31,46 * * * * *`), aby 30 baz nie odpytywało jednocześnie w tej samej sekundzie (*thundering herd*).
4. **Krótkie timeouty JDBC**: przy dużej flocie zawsze część baz ma okna serwisowe — ustaw `oracle.net.CONNECT_TIMEOUT=5000`, `oracle.jdbc.ReadTimeout=15000` oraz `jdbc_validate_connection => true`, aby niedostępna baza nie blokowała wątków.
5. **Konfiguracja jako kod (GitOps)**: centralny inwentarz baz (`databases.yaml`: nazwa, JDBC URL, tier, shard, interwał, referencja do sekretu) + automatyczne generowanie plików `.conf` (Jinja2 / Helm / Ansible), dzięki czemu przeniesienie bazy między Tierami to zmiana jednej linii.
6. **Opcjonalna ewolucja warstwy ekstraktora**: jeśli utrzymanie ~15 JVM-ów Logstasha okaże się zbyt ciężkie zasobowo lub operacyjnie, samą warstwę przed Vectorem można całkowicie zastąpić jednym lekkim pollerem wysyłającym ten sam kontrakt (`HTTP POST json_batch + gzip`) na endpoint Vectora — bez jakichkolwiek zmian w Vectorze i OpenSearch (szczegóły poniżej).

### Alternatywa dla Logstasha przy dużej flocie: własny poller przed Vectorem

Ponieważ całe parsowanie, normalizację i routing Data Streamów realizuje już **Vector**, rola Logstasha sprowadza się wyłącznie do cyklicznego `SELECT`, zapisu checkpointu `last_id` oraz wysyłki `HTTP POST` z gzip. Przy ~170 bazach narzut ~15 instancji JVM+JRuby (~25–40 GB RAM) można zredukować o **~98%**, zastępując warstwę Logstasha jednym lekkim serwisem.

W przypadku Oracle kluczowym kryterium wyboru języka jest **oficjalny sterownik w trybie *thin*** (bez Oracle Instant Client) — Oracle utrzymuje go oficjalnie tylko dla **4 ekosystemów: Java, .NET/C#, Python i Node.js**.

| Technologia | Sterownik Oracle | Instant Client? | RAM (~170 baz) | Przepustowość (1 proces) | Kluczowe zalety i ograniczenia |
|---|---|---|---|---|---|
| **Logstash** *(~15 instancji)* | **`ojdbc11`** *(oficjalny thin)* | Nie | **~25 – 40 GB** | ~8 – 20k EPS / instancję | Gotowy produkt (*off-the-shelf*), brak własnego kodu do utrzymania; największy narzut RAM/CPU (JVM + JRuby). |
| **Java 21+ (Virtual Threads)** | **`ojdbc11`** *(oficjalny thin)* | Nie | **~200 – 400 MB** *(GraalVM: ~100 MB)* | **50 – 100k+ EPS** | **Najlepszy balans**: oficjalny „złoty standard” sterownika Oracle (Wallet/TCPS/Kerberos/RAC), 171 lekkich wirtualnych wątków (Project Loom), brak narzutu JRuby/Logstasha, wielordzeniowość. |
| **C# / .NET 8+** | **`Oracle.ManagedDataAccess.Core`** *(oficjalny thin)* | Nie | **~150 – 350 MB** | **40 – 80k+ EPS** | Prawdziwe `async/await`, brak GIL, szybki `System.Text.Json`, oficjalny thin driver Oracle. |
| **Python (`oracledb` + `asyncio` + `orjson`)** | **`python-oracledb`** *(oficjalny thin)* | Nie | **~200 – 450 MB** | **5 – 15k EPS** *(2–3 repliki: 30k+ EPS)* | Najszybszy rozwój i najprostszy kod; oficjalny thin driver Oracle z natywnym `asyncio`; ograniczenie 1 rdzenia per proces (GIL — łatwo skalowane 2–3 replikami przy <1 GB RAM). |
| **Go (`go-ora` / `godror` + goroutines)** | `go-ora` *(community)* lub `godror` *(ODPI-C)* | Nie (`go-ora`) / **Tak** (`godror`) | **~100 – 250 MB** | **40 – 100k+ EPS** | Najmniejszy obraz (~20 MB z `go-ora`), start <0,1 s, wielordzeniowość, niskie GC; haczyk: `go-ora` jest community (wymaga weryfikacji specyficznego auth Oracle), a `godror` wymaga CGO + Instant Client. |
| **Node.js / TypeScript** | **`node-oracledb`** *(oficjalny thin)* | Nie | **~150 – 350 MB** | **10 – 25k EPS** | Oficjalny thin driver Oracle, szybki JSON (V8); 1 wątek event-loopa per proces. |
| **Rust (`oracle` / `sibyl` + Tokio)** | Community FFI nad ODPI-C | **Tak** (~130 MB) | **~40 – 120 MB** | **100k+ EPS** | Najniższy RAM i brak GC, ale przy Oracle traci atut „czystej statycznej binarki” przez wymóg Instant Clienta + blokujące wywołania C (`spawn_blocking`) i wyższy koszt rozwoju. |

#### Rekomendacja wyboru wg sytuacji zespołu
* **Zero własnego kodu do utrzymania** → zostań przy **Logstashu** (podział 3-Tierowy na ~15 instancji).
* **Zespół Java / środowisko korporacyjne Oracle** → **Java 21 (Virtual Threads) + `ojdbc11`**.
* **Zespół .NET** → **C# / .NET 8+ + `Oracle.ManagedDataAccess.Core`**.
* **Zespół DevOps / Platform, ruch ≤ 15–25k EPS** → **Python (`oracledb` thin + `asyncio` + `orjson`)**.
* **Zespół Go / SRE, ruch 30k+ EPS** → **Go** (`go-ora` po testach zgodności z auth Oracle lub `godror`).

---

## Retencja i czyszczenie tabeli `LOG4PLSQL.TLOG` (na co zwrócić uwagę)

Ani **Logstash**, ani **Java 21 Poller** nie usuwają ani nie modyfikują wierszy w Oracle — oba kolektory pracują wyłącznie w trybie **read-only** (`LOGSTASH_RO` ma nadany tylko `SELECT` na `TLOG`/`TLOGLEVEL`, a Java Poller dodatkowo otwiera połączenia z `readOnly=true`). Postęp odczytu śledzony jest wyłącznie po stronie kolektora za pomocą monotonicznego kursora `ID` (`last_run_<db>.yml` w Logstashu / `checkpoints.json` w Java Pollerze).

### Zalecane (bezpieczne) sposoby czyszczenia na produkcji
* **Partycjonowanie `TLOG` po `LDATE`** (partycje dzienne lub tygodniowe) + usuwanie starych partycji zadaniem `DBMS_SCHEDULER`:
  * Zawsze używaj **`ALTER TABLE LOG4PLSQL.TLOG DROP PARTITION ... UPDATE GLOBAL INDEXES`** (lub indeksu lokalnego) — bez `UPDATE GLOBAL INDEXES` globalny indeks `PK_TLOG` przejdzie w stan **`UNUSABLE` (`ORA-01502`)**, blokując zarówno wpisy aplikacji `PLOG.*`, jak i odczyt pollera.
  * Sekwencja `SQ_STLOG` rośnie nadal monotonicznie, więc checkpointy kolektorów działają bez żadnych przerw.
* **Okresowy `DELETE` w paczkach** (`DELETE FROM LOG4PLSQL.TLOG WHERE LDATE < SYSDATE - N`): również nie cofa sekwencji `SQ_STLOG` i nie zakłóca kursora po `ID`.

### Krytyczne kwestie, na które trzeba uważać przy i po czyszczeniu
1. **Margines retencji vs opóźnienie / awaria kolektora**: nie usuwaj danych młodszych niż maksymalne okno przestoju kolektora (na produkcji zachowuj co najmniej **24–72 h** zapasu). Przed ręcznym czyszczeniem sprawdź, czy kolektor nadąża (`poller_db_lag_seconds`, `fetched_id == acked_id`, `queued_events == 0` w `/status`).
2. **`TRUNCATE TABLE LOG4PLSQL.TLOG` bez resetu sekwencji `SQ_STLOG`**:
   * Jest bezpieczny dla kursora po `ID` (nowe rekordy dostaną wyższe `ID` niż zapisany checkpoint), ale bez uprzedniego opróżnienia kolejki usuwa niepobrane wiersze z ostatnich sekund (`commitLagSeconds` + bieżący interwał pollingu).
3. **`TRUNCATE` + cofnięcie sekwencji `SQ_STLOG` (lub odtworzenie bazy z backupu / klon PROD → UAT)**:
   * Po cofnięciu `SQ_STLOG` nowe wiersze mają `ID` mniejsze niż zapisany checkpoint (`MAX(ID) < fetchedId`):
   * **Java 21 Poller** wykrywa ten przypadek automatycznie (`checkSequenceReset` + metryka `poller_sequence_resets_total`):
     * przy `onSequenceReset: warn_and_halt` *(zalecane na PROD)* zatrzymuje polling tej bazy w stanie **`HALTED`** (`poller_db_up=0`), wymagając świadomej decyzji operatora;
     * przy `onSequenceReset: warn_and_reset` *(wygodne na UAT/DEV)* zeruje checkpoint i podbija numer epoki (`epoch`), dzięki czemu spóźnione `ack` starych paczek nie cofną kursora.
   * **Logstash** nie wykrywa cofnięcia sekwencji — będzie cicho pomijał wszystkie nowe logi dopóki `SQ_STLOG` nie przekroczy zapisanego `:sql_last_value`. Po takim resecie trzeba **ręcznie usunąć lub wyzerować plik `/usr/share/logstash/state/last_run_<db>.yml`** i zrestartować daną instancję Logstasha.
4. **Reset sekwencji `SQ_STLOG` bez usunięcia starych wierszy o wysokich `ID`**:
   * Jeśli w tabeli pozostaną stare wiersze z wysokim `ID`, `MAX(ID)` nadal będzie równe lub większe niż checkpoint — żaden kursor `WHERE t.id > checkpoint` (ani detekcja `MAX(ID) < fetchedId`) nie wykryje nowych wierszy z niskimi `ID`. **Nigdy nie cofaj `SQ_STLOG` bez pełnego wyczyszczenia tabeli i świadomego zresetowania checkpointu.**
5. **Kolizja analitycznego `doc_id` po resecie sekwencji**:
   * OpenSearch Data Streams są *append-only* (`create`), więc ponowne pojawienie się tych samych numerów `ID` nie wywoła błędu zapisu, ale pole `doc_id = <SOURCE_DB>-tlog-<ID>` przestanie być unikalne w historii Data Streamu.
6. **Reset w tym labie**: szybkie wyczyszczenie tabel `TLOG`, stanów Logstasha, WAL/checkpointów Java Pollera oraz indeksów OpenSearch wykonuje `./stop.sh --clean`.

---

## Rozwiązywanie problemów (Troubleshooting)

* **Logstash nie może połączyć się z Oracle**: sprawdź `docker compose logs logstash-tier1 logstash-tier2` oraz status Oracle `docker compose ps`. Jeśli zmieniłeś hasła w `.env` po utworzeniu wolumenu `oracle-data`, wykonaj `./stop.sh --clean && ./start.sh`.
* **Brak danych w OpenSearch Dashboards**: upewnij się, że w prawym górnym rogu Discover wybrany jest zakres czasu (np. *Last 15 minutes*) oraz uruchom `./scripts/verify_pipeline.sh`.
* **Strefa czasowa w Oracle vs przeglądarka**: Oracle w kontenerze domyślnie pracuje w UTC, a Dashboards przelicza `@timestamp` na strefę czasową przeglądarki.
* **Sprawdzenie logów dowolnego komponentu**:
  ```bash
  docker compose logs -f logstash-tier1 logstash-tier2
  docker compose logs -f vector
  docker compose logs -f oracle
  ```

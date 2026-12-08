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
                                      │  Logstash 9.5.7       │
                                      │  (ekstraktor JDBC)    │
                                      └──────────┬────────────┘
                                                 │ HTTP POST (json_batch)
                                                 │ :8080/oracle/log4plsql
                                                 ▼
                                      ┌───────────────────────┐
                                      │  Vector 0.63.0        │
                                      │  (agregator parsujący)│
                                      │  - VRL: @timestamp    │
                                      │  - VRL: ORA-* / JSON  │
                                      │  - VRL: key=value/PII │
                                      │  - Route: errors      │
                                      └──┬──────────────────┬─┘
                                         │                  │
                         Data Stream     ▼                  ▼  NDJSON
                              ┌───────────────────┐  ┌─────────────────────┐
                              │  OpenSearch 3.10.1│  │ ./output/*.ndjson   │
                              │  logs-oracle...   │  └─────────────────────┘
                              └─────────┬─────────┘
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
| `logstash` | `logstash:9.5.7` + `ojdbc11` | Przyrostowe pobieranie rekordów przez `logstash-input-jdbc` (z trwałym plikiem stanu na wolumenie) i wysyłka do Vectora. |
| `vector` | `timberio/vector:0.63.0-alpine` | Agregator parsujący: normalizacja, parsowanie błędów `ORA-*`/JSON/`key=value`, maskowanie PII, routing i wysyłka do OpenSearch oraz plików NDJSON. |
| `opensearch` | `opensearchproject/opensearch:3.10.1` | Magazyn i wyszukiwarka sparsowanych logów zapisywanych w Data Stream `logs-oracle.log4plsql-lab` (backing indices `.ds-logs-oracle.log4plsql-lab-*`). |
| `opensearch-init` | `opensearchproject/opensearch:3.10.1` | Jednorazowy kontener inicjalizujący Index Template (`opensearch/index-template.json`) oraz Data Stream `logs-oracle.log4plsql-lab` przed startem Vectora. |
| `opensearch-dashboards` | `opensearchproject/opensearch-dashboards:3.10.0` | Interfejs WWW (`http://localhost:5601`) do eksploracji, filtrowania i wizualizacji logów. |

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
4. Utworzy w OpenSearch Index Template + Data Stream `logs-oracle.log4plsql-lab` (poprzez `opensearch-init`) oraz gotowy **Index Pattern** `logs-oracle.log4plsql-*` w OpenSearch Dashboards z polem czasu `@timestamp`.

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
6. **Zapis do OpenSearch Data Stream (`mode: data_stream`)**: Vector wysyła zdarzenia akcją `create` (append-only) do Data Stream **`logs-oracle.log4plsql-lab`** (`type: logs`, `dataset: oracle.log4plsql`, `namespace: lab`). Szablon [opensearch/index-template.json](opensearch/index-template.json) wymusza jawne typy pól (`@timestamp`, `keyword`, `long`, `boolean`) i tworzy indeksy bazowe `.ds-logs-oracle.log4plsql-lab-000001`. Pole `doc_id` (`tlog-<ID>`) jest zachowywane w dokumencie do śledzenia i wykrywania ewentualnych duplikatów.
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

## OpenSearch Data Stream — jak działa w tym labie

Lab zapisuje zdarzenia do natywnego **Data Streamu** OpenSearch zamiast do zwykłych indeksów dziennych:

* **Konwencja nazewnictwa**: `<type>-<dataset>-<namespace>` → **`logs-oracle.log4plsql-lab`** (konfigurowana w `vector/vector.yaml` w bloku `sinks.opensearch_all` z `mode: data_stream`).
* **Index Template (`opensearch/index-template.json`)**: dopasowany wzorcem `logs-oracle.log4plsql-*`, z blokiem `"data_stream": { "timestamp_field": { "name": "@timestamp" } }` oraz jawnym mapowaniem pól (`@timestamp` jako `date`, `log.level`/`parse_format`/`oracle.error_code`/`app.*` jako `keyword`, `oracle.tlog_id` jako `long`).
* **Kolejność inicjalizacji (`opensearch-init`)**: jednorazowy kontener `opensearch-init` wgrywa szablon i tworzy Data Stream **zanim** wystartuje Vector (`condition: service_completed_successfully`). Gwarantuje to, że OpenSearch nie utworzy zwykłego indeksu przez auto-creation.
* **Indeksy bazowe i rollover**: dokumenty trafiają do ukrytych indeksów bazowych `.ds-logs-oracle.log4plsql-lab-000001`, `.ds-logs-oracle.log4plsql-lab-000002` itd. Na produkcji rollover i retencję kontroluje polityka **ISM (Index State Management)**.
* **Dynamiczny routing przy wielu środowiskach/bazach**: w `vector/vector.yaml` można włączyć `auto_routing: true` lub użyć szablonu np. `namespace: "{{ oracle.env }}"`, aby rozdzielać strumienie na `logs-oracle.log4plsql-prod`, `logs-oracle.log4plsql-uat` itp. przy jednym wspólnym szablonie `logs-oracle.log4plsql-*`.
* **Semantyka append-only (`create`)**: Data Streamy przyjmują wyłącznie operacje `create` (nie nadpisują istniejących dokumentów po `_id`). Dlatego o brak duplikatów dba trwały stan Logstasha (`last_run_metadata_path`), a pole `doc_id` (`tlog-<ID>`) zapisywane w dokumencie ułatwia audyt i ewentualną deduplikację analityczną.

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

### 3. Test rollover Data Streamu w OpenSearch
Data Streamy w OpenSearch wspierają natywny rollover (automatycznie przez polityki ISM lub ręcznie przez API):
```bash
# Sprawdź bieżące indeksy bazowe Data Streamu (np. .ds-logs-oracle.log4plsql-lab-000001)
docker compose exec -T opensearch curl -sf "http://localhost:9200/_data_stream/logs-oracle.log4plsql-lab?pretty"

# Wykonaj ręczny rollover (powstanie nowy indeks zapisu ...-000002)
docker compose exec -T opensearch curl -sf -X POST "http://localhost:9200/logs-oracle.log4plsql-lab/_rollover?pretty"
```
> **Uwaga o semantyce Data Stream (append-only):** Data Streamy akceptują wyłącznie operacje `create` (nie nadpisują dokumentów po `_id` jak zwykłe indeksy), dlatego przy ponownym zaczytaniu tych samych rekordów z `TLOG` warto polegać na trwałym stanie Logstasha (`last_run_metadata_path`) oraz zachowanym polu `doc_id` (`tlog-<ID>`) do ewentualnej deduplikacji analitycznej.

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
6. **Opcjonalna ewolucja warstwy ekstraktora**: jeśli utrzymanie ~15 JVM-ów Logstasha okaże się zbyt ciężkie zasobowo, samą warstwę przed Vectorem można zastąpić jednym lekkim pollerem (np. Go z goroutines lub Python `oracledb` async, ~200–300 MB RAM dla wszystkich ~170 baz) wysyłającym ten sam format `json_batch` na endpoint HTTP Vectora — bez zmian w Vectorze i OpenSearch.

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

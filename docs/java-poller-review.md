# Code Review: `java-poller` — analiza uwag i plan napraw

Dokument zawiera pełną listę uwag z niezależnego code review komponentu `java-poller`, ich weryfikację w kodzie oraz status wdrożenia z podziałem na etapy.

---

## Etap 1 — Krytyczne poprawki bezpieczeństwa danych i konta Oracle

| # | Kategoria | Problem | Ocena i decyzja | Status |
|---|---|---|---|---|
| 1 | 🔴 Krytyczne | Powtórne użycie `batchId` po restarcie (kolizja z `acked.log` → cicha utrata danych) | **Potwierdzone.** Zapisywać trwały `nextBatchId` w `checkpoints.json` i przy recovery brać `max(stored, maxSegBatchId, maxAcked) + 1`. | ✅ Wdrożone (Etap 1) |
| 2 | 🔴 Krytyczne | Kompaktowanie `acked.log` przy niepustym aktywnym segmencie `< 1 MB` → duplikaty po crashu | **Potwierdzone.** Przed kompaktowaniem `acked.log` zawsze obrócić i usunąć pusty aktywny segment. | ✅ Wdrożone (Etap 1) |
| 3 | 🔴 Krytyczne | `warn_and_reset` cofany z powrotem przez `updateAckedId` dla starych paczek w obiegu | **Potwierdzone.** Dodać numer epoki (`epoch`) w `DbCheckpoint` i `QueuedBatch`, ignorować `ack` ze starej epoki, nie podnosić `fetchedId` w `updateAckedId`. | ✅ Wdrożone (Etap 1) |
| 4 | 🔴 Krytyczne | HikariCP sam ponawia logowanie przy `ORA-01017` (`minimumIdle=1`) → ryzyko blokady konta `ORA-28000` | **Potwierdzone.** Przy `Category.AUTH` natychmiast zamykać i zerować `dataSource` (odtwarzać dopiero po pauzie). | ✅ Wdrożone (Etap 1) |
| 5 | 🔴 Krytyczne | Filtr `id > ? AND ldate < SYSDATE - lag` może pomijać wiersze przy inwersji `ldate` (RAC `CACHE NOORDER`) | **Potwierdzone (z niuansem).** Usunąć filtr `ldate` z `WHERE`, zwracać flagę dojrzałości (`NUMTODSINTERVAL`) i przerywać pętlę `ResultSet` na pierwszym zbyt młodym wierszu. Długie transakcje nie-autonomiczne w `READ COMMITTED` pozostają znanym ograniczeniem pollingu po `ID` (wymagałyby `ORA_ROWSCN`/CDC). | ✅ Wdrożone (Etap 1) |
| 6 | 🔴 Krytyczne | Pliki DLQ nadpisywane po restarcie (kolizja nazw) + brak `fsync` przed ack | **Potwierdzone.** Nazwy z timestampem + UUID, otwarcie `CREATE_NEW` + `FileChannel.force(true)` przed `appendAckLocked`. | ✅ Wdrożone (Etap 1) |
| 9 | 🟠 Poważne | Circuit Breaker utyka w `HALF_OPEN` na zawsze przy `400`/`422` lub nierozbijalnym `413` | **Potwierdzone.** Odpowiedź `400`/`422`/`413` oznacza zdrowy endpoint HTTP — wywołać `endpoint.recordSuccess()`. W `hasAnyAvailableEndpoint()` nie traktować `HALF_OPEN` jako otwartego dla innych wątków. | ✅ Wdrożone (Etap 1) |
| 11 | 🟠 Poważne | `ackedBatchIds.add()` wywoływane przed trwałym zapisem `appendAckLocked` / DLQ | **Potwierdzone.** Dodawać do `ackedBatchIds` dopiero po udanym zapisie na dysk; nie karać endpointu HTTP za lokalny `IOException` dysku. | ✅ Wdrożone (Etap 1) |
| 12 | 🟠 Poważne | Częściowo zapisana ramka (np. `ENOSPC`) psuje cały segment dla kolejnych ramek | **Potwierdzone.** Przy `IOException` podczas `write` zrobić `truncate` kanału do pozycji sprzed zapisu ramki. | ✅ Wdrożone (Etap 1) |
| — | 🟡 Średnie | Pinning Virtual Threads przez `synchronized` wokół `fsync` na JDK 21 | **Potwierdzone.** Zamiana `synchronized` na `ReentrantLock` w `SegmentWalBufferStore` i `CheckpointStore`. | ✅ Wdrożone (Etap 1) |

---

## Etap 2 — Stabilność produkcyjna, pamięć, walidacja i niezawodność

| # | Kategoria | Problem | Ocena i decyzja | Status |
|---|---|---|---|---|
| 7 | 🟠 Poważne | Hot-reload uruchamia nowy worker zanim stary zakończy `pollOnce()` | **Potwierdzone.** Trzymać `Future<?>` per baza i czekać (`get` z timeoutem) na zamknięcie starego workera przed startem nowego. | ✅ Wdrożone (Etap 2) |
| 8 | 🟠 Poważne | Gauge `poller_db_up` po reloadzie pokazuje stan starego workera; usunięte bazy zostają w `/metrics` | **Potwierdzone.** Usuwać metryki workera (`metrics.remove(...)`) przy zatrzymaniu/usunięciu bazy. | ✅ Wdrożone (Etap 2) |
| 10 | 🟠 Poważne | Busy-spin w `VectorHttpSender` przy `SIGTERM` gdy kolejka niepusta i Vector nie działa | **Potwierdzone.** Pętla `while (running.get())` bez opróżniania całego 1 GB bufora — paczki są już bezpiecznie w WAL na dysku. | ✅ Wdrożone (Etap 2) |
| 13 | 🟠 Poważne | `ramQueueCapacity` ignorowane — wszystkie payloady z WAL leżą w RAM (ryzyko OOM) | **Potwierdzone.** Model hybrydowy: w kolejce RAM trzymać `payloadGz` tylko do limitu `ramQueueCapacity`; powyżej limitu trzymać sam deskryptor `(segmentId, fileOffset, payloadLen)` i czytać payload z pliku WAL przy wysyłce. | ✅ Wdrożone (Etap 2) |
| 14 | 🟠 Poważne | `INTERVAL 'n' SECOND` rzuca `ORA-01873` dla `n >= 100` | **Potwierdzone.** Użyć bindowania `NUMTODSINTERVAL(?, 'SECOND')`. | ✅ Wdrożone (Etap 2) |
| 15 | 🟠 Poważne | `warn_and_halt` nie zatrzymuje workera i nie wystawia stanu `HALTED` | **Potwierdzone.** Zatrzymać polling dla bazy w stanie `HALTED` (`up=0`), dodać metrykę `poller_sequence_resets_total`, logować błędy w `checkSequenceReset`. | ✅ Wdrożone (Etap 2) |
| 16 | 🟠 Poważne | Proces „żywy trup” (`HttpServer` non-daemon, nieobsłużone `Throwable` w workerze, brak `ExitOnOutOfMemoryError`) | **Potwierdzone.** `try/catch Throwable` w wątkach roboczych, start serwera HTTP po walidacji, `-XX:+ExitOnOutOfMemoryError` w `Dockerfile`, `stop_grace_period: 30s` w `docker-compose.yml`. | ✅ Wdrożone (Etap 2) |
| — | 🟡 Średnie | `approxBytes()` mierzy bajty po kompresji przed flushem; `fetchSize: 5000`; `currentTimeMillis` w sleep; błędy bufora jako błędy Oracle; limit body w DLQ (1 KB); czyszczenie map przy 413 split i nieprzesuwanie `ackedId` przed wysyłką połówek | **Potwierdzone.** `CountingOutputStream` przed `GZIPOutputStream`, domyślny `fetchSize: 1000`, `System.nanoTime()`, osobna kategoria błędu `BUFFER`, cap 1 KB na body i cap 300 s na `Retry-After`. | ✅ Wdrożone (Etap 2) |
| — | 🔧 Konfiguracja / 🔒 Bezp. | Brakujący `${VAR}` dawał puste hasło; nieznany tier/klucz YAML był ignorowany; brak walidacji nazwy bazy (path traversal), zakresów liczb i `onSequenceReset`; jawne hasło w `toString()`; jitter zależny od kolejności; brak info przy reload o zmianach `vector`/`buffer` | **Potwierdzone.** Fail-fast dla brakujących `${VAR}` bez domyślnej, `FAIL_ON_UNKNOWN_PROPERTIES=true`, walidacja regex `^[A-Z0-9_]+$`, maskowanie `password` w `toString()`, deterministyczny jitter z hash nazwy, ostrzeżenie w `/admin/reload`. | ✅ Wdrożone (Etap 2) |

---

## Etap 3 — Hardening i ulepszenia operacyjne

| Kategoria | Pozycja | Decyzja / szczegóły | Status |
|---|---|---|---|
| 💡 Oracle / HikariCP | Identyfikacja sesji w `V$SESSION` (`v$session.program=java-poller`, `v$session.module=log4plsql-poller`) | Dodano właściwości JDBC w `DbPollerWorker.ensureDataSource()`. | ✅ Wdrożone (Etap 3) |
| 💡 Oracle / HikariCP | Natywny `Connection.isValid()`, `readOnly=true`, `keepaliveTime=60s` | Usunięto `connectionTestQuery("SELECT 1 FROM DUAL")`, ustawiono `readOnly(true)` i `keepaliveTime(60_000L)`. | ✅ Wdrożone (Etap 3) |
| 💡 Oracle / HikariCP | Jawna konwersja `LDATE` do UTC | Dodano `dbTimezone` (`AUTO` -> `TO_CHAR(SYSTIMESTAMP, 'TZH:TZM')` lub jawna strefa np. `Europe/Warsaw`) + `SYS_EXTRACT_UTC(FROM_TZ(...))`. | ✅ Wdrożone (Etap 3) |
| 💡 Observability | Metryki lag per baza, wiek najstarszej paczki, wolne miejsce na dysku, rozmiar DLQ | Dodano `poller_db_lag_seconds`, `poller_buffer_oldest_batch_age_seconds`, `poller_buffer_disk_free_bytes`, `poller_buffer_dlq_bytes`, wliczono `dlqBytes` w backpressure oraz dodano panele w Grafanie (`02-java-poller-deep-dive.json`). | ✅ Wdrożone (Etap 3) |
| 💡 DLQ & WAL | Inspekcja/replay DLQ oraz kwarantanna uszkodzonego segmentu WAL | Dodano `GET /admin/dlq`, `POST /admin/dlq/replay[?db=...]` oraz kopiowanie uszkodzonego segmentu do `dataDir/quarantine/` przed `truncate`. | ✅ Wdrożone (Etap 3) |
| 💡 Logowanie | Strukturalne logi JSON (`logstash-logback-encoder`) + skracanie `last_error` w `/status` | Dodano `STDOUT_JSON` (aktywowany przez `POLLER_LOG_APPENDER=STDOUT_JSON`, domyślnie czytelny `STDOUT_TEXT`) oraz limit 200 znaków w `conciseMessage`. | ✅ Wdrożone (Etap 3) |
| 🔒 Bezpieczeństwo | Token autoryzacji dla `/admin/*`, TLS/TCPS dla Oracle i Vectora | Celowo pominięte w środowisku testowym/labowym (zgodnie z decyzją użytkownika). | ⏭️ Pominięte (lab) |
| 💡 Wydajność WAL | Optymalizacja zapisu `checkpoints.json` (Wariant 1) | Zapis `checkpoints.json` co `1 s` + obowiązkowo synchronicznie przed usunięciem segmentu WAL, kompaktowaniem `acked.log`, przy `resetCheckpoint()` i `close()`, z pełną odbudową `fetchedId`/`ackedId` ze wszystkich ramek WAL podczas `recover()` (0% ryzyka braków i 0% dodatkowych duplikatów po `SIGKILL`, +55% EPS: z 34,6k do 53,5k śr. EPS / 107,8k peak EPS). | ✅ Wdrożone (Etap 3+) |
| 💡 Testy | Testy integracyjne z Testcontainers / group commit `WAL.force` | Opcjonalnie na przyszłość — w labie 17 testów JUnit 5 (w tym symulacja `SIGKILL` ze starym `checkpoints.json`) + weryfikacja E2E/soak na żywym Oracle 23ai (>53k śr. EPS przy 0,69 rdzenia CPU i 228 MiB RAM). | ⏭️ Opcjonalne |

---

## Punkt odrzucony (niezgodny z OpenSearch Data Streams)

* **❌ Usprawnienie #1 („Deterministyczne `_id` dokumentu i `id_key` w Vectorze, by OpenSearch usuwał duplikaty”)**:
  * W docelowej architekturze używamy **OpenSearch Data Streams** (`mode: data_stream`), które są *append-only* i akceptują wyłącznie bulk `create` (nie `index`/overwrite).
  * Podanie zduplikowanego `_id` w tym samym backing indexie powoduje błąd **`409 Conflict` (`version_conflict_engine_exception`)**, a nie cichą deduplikację.
  * Pole `doc_id = <SOURCE_DB>-tlog-<ID>` pozostaje w `_source` jako `keyword` do audytu i wykrywania ewentualnych duplikatów analitycznych.

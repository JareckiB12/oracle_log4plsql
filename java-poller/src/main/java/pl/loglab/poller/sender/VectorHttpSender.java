package pl.loglab.poller.sender;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pl.loglab.poller.buffer.BufferStore;
import pl.loglab.poller.buffer.QueuedBatch;
import pl.loglab.poller.config.PollerConfig;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Wielowątkowy sender HTTP (Virtual Threads + JDK 21 HttpClient).
 *
 * Wdrożone poprawki z review (Etap 1 + Etap 2):
 * - Circuit Breaker ZAWSZE zamykany (recordSuccess) przy 400/422 i 413->DLQ (nigdy nie utyka w HALF_OPEN — pkt 9),
 * - hasAnyClosedEndpoint() nie traktuje HALF_OPEN jako wolnego dla innych wątków (pkt 9),
 * - brak busy-spinu przy SIGTERM: pętla while (running.get()), niewysłane paczki czekają bezpiecznie w WAL (pkt 10),
 * - błędy lokalnego dysku (loadPayload/ack/moveToDlq) oddzielone od błędów sieciowych (nie karzą endpointu — pkt 11),
 * - loadPayload(batch) obsługuje hybrydową kolejkę dyskową (pkt 13),
 * - 413 split: poprawne minId/maxId dla obu połówek, ackSplitParent bez przedwczesnego przesuwania ackedId, czyszczenie map prób,
 * - limit 1 KB na body odpowiedzi w DLQ, cap 300s na Retry-After, System.nanoTime() w sleepInterruptible.
 */
public class VectorHttpSender implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(VectorHttpSender.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int MAX_ERROR_BODY_CHARS = 1024;
    private static final long MAX_RETRY_AFTER_MS = 300_000L;

    private final PollerConfig.VectorConfig cfg;
    private final BufferStore bufferStore;
    private final MeterRegistry metrics;
    private final HttpClient httpClient;
    private final List<EndpointCircuitBreaker> primaryEndpoints = new ArrayList<>();
    private final List<EndpointCircuitBreaker> fallbackEndpoints = new ArrayList<>();

    private final AtomicInteger rrPrimary = new AtomicInteger(0);
    private final AtomicInteger rrFallback = new AtomicInteger(0);
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong totalSentEvents = new AtomicLong(0);
    private final AtomicLong totalSentBatches = new AtomicLong(0);
    private final ConcurrentHashMap<Long, Integer> batchBadRequestAttempts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Integer> batchRetryAttempts = new ConcurrentHashMap<>();

    private final Timer httpDurationTimer;
    private ExecutorService senderExecutor;

    public VectorHttpSender(PollerConfig.VectorConfig cfg, BufferStore bufferStore, MeterRegistry metrics) {
        this.cfg = cfg;
        this.bufferStore = bufferStore;
        this.metrics = metrics;
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(cfg.connectTimeoutMs))
                .build();

        for (String url : cfg.primaryEndpoints) {
            EndpointCircuitBreaker cb = new EndpointCircuitBreaker(
                    url, true, cfg.circuitFailureThreshold, cfg.circuitOpenDurationMs);
            primaryEndpoints.add(cb);
            Gauge.builder("poller_vector_circuit_open", cb, e -> e.isOpen() ? 1.0 : 0.0)
                    .tag("endpoint", url)
                    .tag("role", "primary")
                    .register(metrics);
        }
        for (String url : cfg.fallbackEndpoints) {
            EndpointCircuitBreaker cb = new EndpointCircuitBreaker(
                    url, false, cfg.circuitFailureThreshold, cfg.circuitOpenDurationMs);
            fallbackEndpoints.add(cb);
            Gauge.builder("poller_vector_circuit_open", cb, e -> e.isOpen() ? 1.0 : 0.0)
                    .tag("endpoint", url)
                    .tag("role", "fallback")
                    .register(metrics);
        }

        this.httpDurationTimer = Timer.builder("poller_vector_http_duration_seconds")
                .register(metrics);
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        int concurrency = Math.max(1, cfg.senderConcurrency);
        senderExecutor = Executors.newVirtualThreadPerTaskExecutor();
        for (int i = 0; i < concurrency; i++) {
            final int workerId = i;
            senderExecutor.submit(() -> senderLoop(workerId));
        }
        log.info("VectorHttpSender uruchomiony: {} workerów, primary={}, fallback={}",
                concurrency, primaryEndpoints.size(), fallbackEndpoints.size());
    }

    private void senderLoop(int workerId) {
        try {
            // Pkt 10: podczas zamykania nie próbuj opróżniać całego WAL (brak busy-spinu — dane są trwałe na dysku!)
            while (running.get()) {
                QueuedBatch batch;
                try {
                    batch = bufferStore.poll(500, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                if (batch == null) {
                    continue;
                }
                deliverBatch(batch);
            }
        } catch (Throwable fatal) {
            log.error("Krytyczny błąd w sender workerze #{}", workerId, fatal);
        }
    }

    private void deliverBatch(QueuedBatch batch) {
        EndpointCircuitBreaker endpoint = selectEndpoint();
        if (endpoint == null) {
            int retries = batchRetryAttempts.merge(batch.batchId(), 1, Integer::sum);
            long waitMs = computeBackoffMs(retries);
            bufferStore.requeue(batch);
            sleepInterruptible(waitMs);
            return;
        }

        // Krok 1: odczyt payloadu z RAM lub z dysku WAL (błąd dysku nie może karać endpointu HTTP!)
        byte[] payloadGz;
        try {
            payloadGz = bufferStore.loadPayload(batch);
        } catch (IOException ioEx) {
            log.error("Błąd odczytu payloadu z WAL dla batchId={} (db={}): {}",
                    batch.batchId(), batch.dbName(), ioEx.getMessage());
            bufferStore.requeue(batch);
            sleepInterruptible(1000L);
            return;
        }

        // Krok 2: wysyłka HTTP (tylko błędy tej fazy dotyczą Circuit Breakera endpointu!)
        SendResult result;
        try {
            result = sendPayload(endpoint, payloadGz);
        } catch (Exception ex) {
            endpoint.recordFailure(ex.getClass().getSimpleName() + ": " + ex.getMessage());
            int retries = batchRetryAttempts.merge(batch.batchId(), 1, Integer::sum);
            bufferStore.requeue(batch);
            if (hasAnyClosedEndpoint()) {
                sleepInterruptible(100L);
            } else {
                sleepInterruptible(computeBackoffMs(retries));
            }
            return;
        }

        // Krok 3: obsługa odpowiedzi HTTP + zapis ack/DLQ w lokalnym buforze
        try {
            if (result.statusCode >= 200 && result.statusCode < 300) {
                endpoint.recordSuccess();
                bufferStore.ack(batch);
                batchBadRequestAttempts.remove(batch.batchId());
                batchRetryAttempts.remove(batch.batchId());
                totalSentEvents.addAndGet(batch.eventCount());
                totalSentBatches.incrementAndGet();
                metrics.counter("poller_events_sent_total",
                        "db", batch.dbName(),
                        "env", batch.env(),
                        "tier", batch.tier(),
                        "role", endpoint.isPrimary() ? "primary" : "fallback"
                ).increment(batch.eventCount());
                return;
            }

            if (result.statusCode == 413) {
                // Pkt 9: serwer odpowiedział HTTP 413 -> endpoint działa, więc zamknij HALF_OPEN!
                endpoint.recordSuccess();
                log.warn("HTTP 413 dla batchId={} ({} zdarzeń) — dzielę paczkę na pół",
                        batch.batchId(), batch.eventCount());
                if (handlePayloadTooLarge(batch, payloadGz)) {
                    batchBadRequestAttempts.remove(batch.batchId());
                    batchRetryAttempts.remove(batch.batchId());
                    return;
                }
                batchBadRequestAttempts.remove(batch.batchId());
                batchRetryAttempts.remove(batch.batchId());
                bufferStore.moveToDlq(batch, "HTTP 413 — pojedyncze zdarzenie przekracza limit rozmiaru");
                metrics.counter("poller_dlq_batches_total", "db", batch.dbName()).increment();
                return;
            }

            if (result.statusCode == 400 || result.statusCode == 422) {
                // Pkt 9: 400/422 to błąd payloadu, nie awaria endpointu — ZAWSZE wywołaj recordSuccess()!
                endpoint.recordSuccess();
                int badAttempts = batchBadRequestAttempts.merge(batch.batchId(), 1, Integer::sum);
                if (badAttempts >= cfg.poisonPillMaxAttempts) {
                    batchBadRequestAttempts.remove(batch.batchId());
                    batchRetryAttempts.remove(batch.batchId());
                    bufferStore.moveToDlq(batch, "HTTP " + result.statusCode + ": " + truncate(result.body, MAX_ERROR_BODY_CHARS));
                    metrics.counter("poller_dlq_batches_total", "db", batch.dbName()).increment();
                    return;
                }
                bufferStore.requeue(batch);
                sleepInterruptible(1000L);
                return;
            }

            if (result.statusCode == 429) {
                endpoint.recordFailure("HTTP 429 Too Many Requests");
                long waitMs = result.retryAfterMs > 0
                        ? Math.min(result.retryAfterMs, MAX_RETRY_AFTER_MS)
                        : computeBackoffMs(batchRetryAttempts.merge(batch.batchId(), 1, Integer::sum));
                bufferStore.requeue(batch);
                sleepInterruptible(waitMs);
                return;
            }

            // 5xx lub inny błąd przejściowy
            endpoint.recordFailure("HTTP " + result.statusCode);
            int retries = batchRetryAttempts.merge(batch.batchId(), 1, Integer::sum);
            bufferStore.requeue(batch);
            if (hasAnyClosedEndpoint()) {
                sleepInterruptible(100L);
            } else {
                sleepInterruptible(computeBackoffMs(retries));
            }
        } catch (IOException localDiskEx) {
            // Pkt 11: lokalny błąd zapisu ack/DLQ nie karze endpointu HTTP
            log.error("Lokalny błąd bufora przy finalizacji batchId={}: {}", batch.batchId(), localDiskEx.getMessage());
            bufferStore.requeue(batch);
            sleepInterruptible(1000L);
        }
    }

    private boolean handlePayloadTooLarge(QueuedBatch batch, byte[] payloadGz) throws IOException {
        byte[] rawJson = gunzip(payloadGz);
        JsonNode root = MAPPER.readTree(rawJson);
        if (!root.isArray() || root.size() <= 1) {
            return false;
        }
        int mid = root.size() / 2;
        List<JsonNode> left = new ArrayList<>(mid);
        List<JsonNode> right = new ArrayList<>(root.size() - mid);
        long leftMin = Long.MAX_VALUE, leftMax = 0;
        long rightMin = Long.MAX_VALUE, rightMax = 0;

        for (int i = 0; i < root.size(); i++) {
            JsonNode item = root.get(i);
            long id = item.has("id") ? item.get("id").asLong(batch.minId()) : batch.minId();
            if (i < mid) {
                left.add(item);
                leftMin = Math.min(leftMin, id);
                leftMax = Math.max(leftMax, id);
            } else {
                right.add(item);
                rightMin = Math.min(rightMin, id);
                rightMax = Math.max(rightMax, id);
            }
        }

        byte[] leftGz = gzip(MAPPER.writeValueAsBytes(left));
        byte[] rightGz = gzip(MAPPER.writeValueAsBytes(right));

        bufferStore.enqueue(batch.dbName(), batch.env(), batch.tier(), batch.epoch(),
                leftMin == Long.MAX_VALUE ? batch.minId() : leftMin,
                leftMax == 0 ? batch.maxId() : leftMax, left.size(), leftGz);
        bufferStore.enqueue(batch.dbName(), batch.env(), batch.tier(), batch.epoch(),
                rightMin == Long.MAX_VALUE ? batch.minId() : rightMin,
                rightMax == 0 ? batch.maxId() : rightMax, right.size(), rightGz);

        // Ack paczki nadrzędnej BEZ przesuwania ackedId (ackedId przesuną dopiero połówki po 200 OK!)
        bufferStore.ackSplitParent(batch);
        return true;
    }

    private record SendResult(int statusCode, String body, long retryAfterMs) {}

    private SendResult sendPayload(EndpointCircuitBreaker endpoint, byte[] payloadGz) throws IOException, InterruptedException {
        Timer.Sample sample = Timer.start(metrics);
        try {
            byte[] bodyBytes = cfg.compression ? payloadGz : gunzip(payloadGz);
            HttpRequest.Builder reqBuilder = HttpRequest.newBuilder()
                    .uri(URI.create(endpoint.url()))
                    .timeout(Duration.ofMillis(cfg.requestTimeoutMs))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(bodyBytes));
            if (cfg.compression) {
                reqBuilder.header("Content-Encoding", "gzip");
            }
            HttpResponse<String> resp = httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofString());
            int status = resp.statusCode();
            String statusClass = (status / 100) + "xx";
            metrics.counter("poller_vector_requests_total",
                    "status_class", statusClass,
                    "role", endpoint.isPrimary() ? "primary" : "fallback"
            ).increment();

            long retryAfterMs = 0;
            if (status == 429) {
                retryAfterMs = resp.headers().firstValue("Retry-After")
                        .map(s -> {
                            try { return Math.max(0L, Long.parseLong(s.trim()) * 1000L); }
                            catch (NumberFormatException e) { return 0L; }
                        }).orElse(0L);
            }
            return new SendResult(status, resp.body(), retryAfterMs);
        } catch (IOException | InterruptedException ex) {
            metrics.counter("poller_vector_requests_total",
                    "status_class", "network_error",
                    "role", endpoint.isPrimary() ? "primary" : "fallback"
            ).increment();
            throw ex;
        } finally {
            sample.stop(httpDurationTimer);
        }
    }

    private EndpointCircuitBreaker selectEndpoint() {
        EndpointCircuitBreaker primary = pickFromList(primaryEndpoints, rrPrimary);
        if (primary != null) {
            return primary;
        }
        return pickFromList(fallbackEndpoints, rrFallback);
    }

    private EndpointCircuitBreaker pickFromList(List<EndpointCircuitBreaker> list, AtomicInteger counter) {
        if (list.isEmpty()) {
            return null;
        }
        int start = Math.floorMod(counter.getAndIncrement(), list.size());
        for (int i = 0; i < list.size(); i++) {
            EndpointCircuitBreaker candidate = list.get((start + i) % list.size());
            if (candidate.allowRequest()) {
                return candidate;
            }
        }
        return null;
    }

    private boolean hasAnyClosedEndpoint() {
        for (EndpointCircuitBreaker cb : primaryEndpoints) {
            if (cb.state() == EndpointCircuitBreaker.State.CLOSED) return true;
        }
        for (EndpointCircuitBreaker cb : fallbackEndpoints) {
            if (cb.state() == EndpointCircuitBreaker.State.CLOSED) return true;
        }
        return false;
    }

    private long computeBackoffMs(int attempts) {
        double exp = cfg.retryInitialBackoffMs * Math.pow(2.0, Math.min(attempts - 1, 6));
        long capped = Math.min((long) exp, cfg.retryMaxBackoffMs);
        double jitter = 0.8 + ThreadLocalRandom.current().nextDouble(0.4);
        return Math.max(250L, (long) (capped * jitter));
    }

    private void sleepInterruptible(long ms) {
        long deadlineNanos = System.nanoTime() + ms * 1_000_000L;
        while (running.get()) {
            long remMs = (deadlineNanos - System.nanoTime()) / 1_000_000L;
            if (remMs <= 0) return;
            try {
                Thread.sleep(Math.min(remMs, 250L));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private static String truncate(String s, int maxLen) {
        if (s == null) return "";
        return s.length() <= maxLen ? s : s.substring(0, maxLen) + "...(truncated)";
    }

    public static byte[] gzip(byte[] raw) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(Math.max(64, raw.length / 2));
        try (GZIPOutputStream gzos = new GZIPOutputStream(baos)) {
            gzos.write(raw);
        }
        return baos.toByteArray();
    }

    public static byte[] gunzip(byte[] gz) throws IOException {
        try (GZIPInputStream gzis = new GZIPInputStream(new ByteArrayInputStream(gz))) {
            return gzis.readAllBytes();
        }
    }

    public Map<String, Object> statusSnapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("total_sent_events", totalSentEvents.get());
        m.put("total_sent_batches", totalSentBatches.get());
        List<Map<String, Object>> eps = new ArrayList<>();
        primaryEndpoints.forEach(e -> eps.add(e.statusSnapshot()));
        fallbackEndpoints.forEach(e -> eps.add(e.statusSnapshot()));
        m.put("endpoints", eps);
        return m;
    }

    @Override
    public void close() {
        running.set(false);
        if (senderExecutor != null) {
            senderExecutor.shutdown();
            try {
                if (!senderExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                    senderExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                senderExecutor.shutdownNow();
            }
        }
    }
}

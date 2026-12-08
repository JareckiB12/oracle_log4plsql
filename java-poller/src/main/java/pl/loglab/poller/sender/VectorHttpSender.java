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
 * Wielowątkowy sender HTTP (Virtual Threads + JDK 21 HttpClient) z:
 * - grupą primary (HAProxy) + opcjonalną grupą fallback (bezpośrednie węzły Vectora),
 * - niezależnym Circuit Breakerem per endpoint (i automatycznym powrotem na primary po recovery),
 * - obsługą 429 (Retry-After + backoff), 413 (automatyczny split paczki na pół), 400/422 -> DLQ,
 * - gwarancją at-least-once (ack w WAL dopiero po HTTP 2xx).
 */
public class VectorHttpSender implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(VectorHttpSender.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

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
        while (running.get() || bufferStore.getQueuedBatchCount() > 0) {
            QueuedBatch batch;
            try {
                batch = bufferStore.poll(500, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            if (batch == null) {
                if (!running.get()) {
                    break;
                }
                continue;
            }
            deliverBatch(batch);
        }
    }

    private void deliverBatch(QueuedBatch batch) {
        EndpointCircuitBreaker endpoint = selectEndpoint();
        if (endpoint == null) {
            // Wszystkie endpointy (primary + fallback) mają otwarty Circuit Breaker — odłóż paczkę i odczekaj backoff
            int retries = batchRetryAttempts.merge(batch.batchId(), 1, Integer::sum);
            long waitMs = computeBackoffMs(retries);
            bufferStore.requeue(batch);
            sleepInterruptible(waitMs);
            return;
        }

        try {
            SendResult result = sendPayload(endpoint, batch.payloadGz());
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
                // Payload Too Large -> spróbuj podzielić paczkę na pół i wysłać obie części
                log.warn("HTTP 413 dla batchId={} ({} zdarzeń) — dzielę paczkę na pół",
                        batch.batchId(), batch.eventCount());
                if (handlePayloadTooLarge(batch)) {
                    endpoint.recordSuccess();
                    return;
                }
                bufferStore.moveToDlq(batch, "HTTP 413 — pojedyncze zdarzenie przekracza limit rozmiaru");
                metrics.counter("poller_dlq_batches_total", "db", batch.dbName()).increment();
                return;
            }

            if (result.statusCode == 400 || result.statusCode == 422) {
                int badAttempts = batchBadRequestAttempts.merge(batch.batchId(), 1, Integer::sum);
                if (badAttempts >= cfg.poisonPillMaxAttempts) {
                    batchBadRequestAttempts.remove(batch.batchId());
                    bufferStore.moveToDlq(batch, "HTTP " + result.statusCode + ": " + result.body);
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
                        ? result.retryAfterMs
                        : computeBackoffMs(batchRetryAttempts.merge(batch.batchId(), 1, Integer::sum));
                bufferStore.requeue(batch);
                sleepInterruptible(waitMs);
                return;
            }

            // 5xx lub inny błąd przejściowy -> otwórz circuit breaker dla tego endpointu i ponów (może trafić na fallback!)
            endpoint.recordFailure("HTTP " + result.statusCode);
            int retries = batchRetryAttempts.merge(batch.batchId(), 1, Integer::sum);
            bufferStore.requeue(batch);
            // Jeśli istnieje inny dostępny endpoint (np. fallback po awarii HAProxy), nie czekaj długo!
            if (hasAnyAvailableEndpoint()) {
                sleepInterruptible(100L);
            } else {
                sleepInterruptible(computeBackoffMs(retries));
            }
        } catch (Exception ex) {
            endpoint.recordFailure(ex.getClass().getSimpleName() + ": " + ex.getMessage());
            int retries = batchRetryAttempts.merge(batch.batchId(), 1, Integer::sum);
            bufferStore.requeue(batch);
            if (hasAnyAvailableEndpoint()) {
                sleepInterruptible(100L);
            } else {
                sleepInterruptible(computeBackoffMs(retries));
            }
        }
    }

    private boolean handlePayloadTooLarge(QueuedBatch batch) throws IOException {
        byte[] rawJson = gunzip(batch.payloadGz());
        JsonNode root = MAPPER.readTree(rawJson);
        if (!root.isArray() || root.size() <= 1) {
            return false;
        }
        int mid = root.size() / 2;
        List<JsonNode> left = new ArrayList<>(mid);
        List<JsonNode> right = new ArrayList<>(root.size() - mid);
        for (int i = 0; i < root.size(); i++) {
            if (i < mid) left.add(root.get(i));
            else right.add(root.get(i));
        }

        byte[] leftGz = gzip(MAPPER.writeValueAsBytes(left));
        byte[] rightGz = gzip(MAPPER.writeValueAsBytes(right));

        bufferStore.enqueue(batch.dbName(), batch.env(), batch.tier(), batch.minId(), batch.maxId(), left.size(), leftGz);
        bufferStore.enqueue(batch.dbName(), batch.env(), batch.tier(), batch.minId(), batch.maxId(), right.size(), rightGz);
        bufferStore.ack(batch);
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
                            try { return Long.parseLong(s.trim()) * 1000L; } catch (NumberFormatException e) { return 0L; }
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
        // 1. Preferuj grupę primary (HAProxy)
        EndpointCircuitBreaker primary = pickFromList(primaryEndpoints, rrPrimary);
        if (primary != null) {
            return primary;
        }
        // 2. Jeśli WSZYSTKIE primary mają otwarty Circuit Breaker -> failover na grupę fallback (bezpośrednio do Vectorów)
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

    private boolean hasAnyAvailableEndpoint() {
        for (EndpointCircuitBreaker cb : primaryEndpoints) {
            if (!cb.isOpen()) return true;
        }
        for (EndpointCircuitBreaker cb : fallbackEndpoints) {
            if (!cb.isOpen()) return true;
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
        long deadline = System.currentTimeMillis() + ms;
        while (running.get()) {
            long rem = deadline - System.currentTimeMillis();
            if (rem <= 0) return;
            try {
                Thread.sleep(Math.min(rem, 250L));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    public static byte[] gzip(byte[] raw) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(raw.length / 2);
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
                if (!senderExecutor.awaitTermination(15, TimeUnit.SECONDS)) {
                    senderExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                senderExecutor.shutdownNow();
            }
        }
    }
}

package pl.loglab.poller.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pl.loglab.poller.PollerManager;
import pl.loglab.poller.buffer.BufferStore;
import pl.loglab.poller.sender.VectorHttpSender;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

public class ObservabilityServer implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(ObservabilityServer.class);
    private static final ObjectMapper MAPPER = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    private final HttpServer server;

    public ObservabilityServer(
            int port,
            PrometheusMeterRegistry prometheusRegistry,
            BufferStore bufferStore,
            PollerManager pollerManager,
            VectorHttpSender sender
    ) throws IOException {
        this.server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 0);
        this.server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        server.createContext("/health/live", ex -> sendJson(ex, 200, Map.of("status", "UP")));

        server.createContext("/health/ready", ex -> {
            boolean ready = !bufferStore.isBackpressured();
            sendJson(ex, ready ? 200 : 503, Map.of(
                    "status", ready ? "READY" : "BACKPRESSURED",
                    "backpressured", bufferStore.isBackpressured(),
                    "disk_bytes", bufferStore.getDiskBytes()
            ));
        });

        server.createContext("/status", ex -> {
            Map<String, Object> buf = new LinkedHashMap<>();
            buf.put("queued_batches", bufferStore.getQueuedBatchCount());
            buf.put("queued_events", bufferStore.getQueuedEventCount());
            buf.put("ram_cached_payloads", bufferStore.getRamCachedPayloadCount());
            buf.put("oldest_batch_age_sec", bufferStore.getOldestBatchAgeSeconds());
            buf.put("disk_bytes", bufferStore.getDiskBytes());
            buf.put("disk_free_bytes", bufferStore.getDiskFreeBytes());
            buf.put("backpressured", bufferStore.isBackpressured());
            buf.put("dlq_batches", bufferStore.getDlqBatchCount());
            buf.put("dlq_bytes", bufferStore.getDlqBytes());

            Map<String, Object> body = new LinkedHashMap<>();
            body.put("buffer", buf);
            body.put("sender", sender.statusSnapshot());
            body.put("databases", pollerManager.statusSnapshots());
            sendJson(ex, 200, body);
        });

        server.createContext("/metrics", ex -> {
            String scrape = prometheusRegistry.scrape();
            byte[] bytes = scrape.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            ex.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(bytes);
            }
        });

        server.createContext("/admin/reload", ex -> {
            if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
                sendJson(ex, 405, Map.of("error", "Use POST /admin/reload"));
                return;
            }
            try {
                Map<String, Object> result = pollerManager.reload();
                sendJson(ex, 200, result);
            } catch (Exception e) {
                log.error("Hot-reload nieudany", e);
                sendJson(ex, 400, Map.of("status", "error", "message", String.valueOf(e.getMessage())));
            }
        });

        server.createContext("/admin/checkpoints/reset", ex -> {
            if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
                sendJson(ex, 405, Map.of("error", "Use POST /admin/checkpoints/reset[?db=PDB_...&id=0]"));
                return;
            }
            try {
                String query = ex.getRequestURI().getQuery();
                String dbParam = extractQueryParam(query, "db");
                String idParam = extractQueryParam(query, "id");
                long targetId = 0L;
                if (idParam != null && !idParam.isBlank()) {
                    targetId = Long.parseLong(idParam);
                    if (targetId < 0) {
                        sendJson(ex, 400, Map.of("status", "error", "message", "id must be >= 0"));
                        return;
                    }
                }

                List<String> targets;
                if (dbParam != null && !dbParam.isBlank()) {
                    String norm = dbParam.trim().toUpperCase();
                    if (!pollerManager.activeDatabaseNames().contains(norm)) {
                        sendJson(ex, 404, Map.of("status", "error", "message", "Unknown active database: " + norm));
                        return;
                    }
                    targets = List.of(norm);
                } else {
                    targets = pollerManager.activeDatabaseNames();
                }

                Map<String, Object> resetInfo = new LinkedHashMap<>();
                for (String dbName : targets) {
                    bufferStore.resetCheckpoint(dbName, targetId);
                    pollerManager.clearHalt(dbName);
                    resetInfo.put(dbName, Map.of(
                            "epoch", bufferStore.getEpoch(dbName),
                            "fetched_id", bufferStore.getFetchedId(dbName),
                            "acked_id", bufferStore.getAckedId(dbName)
                    ));
                    log.info("Ręczny reset checkpointu przez API: db={}, newId={}, epoch={}",
                            dbName, targetId, bufferStore.getEpoch(dbName));
                }

                Map<String, Object> resp = new LinkedHashMap<>();
                resp.put("status", "ok");
                resp.put("reset_to_id", targetId);
                resp.put("databases", resetInfo);
                sendJson(ex, 200, resp);
            } catch (NumberFormatException nfe) {
                sendJson(ex, 400, Map.of("status", "error", "message", "Invalid numeric id parameter"));
            } catch (Exception e) {
                log.error("Błąd resetu checkpointów", e);
                sendJson(ex, 500, Map.of("status", "error", "message", String.valueOf(e.getMessage())));
            }
        });

        server.createContext("/admin/dlq/replay", ex -> {
            if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
                sendJson(ex, 405, Map.of("error", "Use POST /admin/dlq/replay"));
                return;
            }
            try {
                String dbFilter = extractQueryParam(ex.getRequestURI().getQuery(), "db");
                Map<String, Object> result = bufferStore.replayDlq(dbFilter);
                sendJson(ex, 200, result);
            } catch (Exception e) {
                log.error("DLQ replay nieudany", e);
                sendJson(ex, 500, Map.of("status", "error", "message", String.valueOf(e.getMessage())));
            }
        });

        server.createContext("/admin/dlq", ex -> {
            if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
                sendJson(ex, 405, Map.of("error", "Use GET /admin/dlq"));
                return;
            }
            try {
                Map<String, Object> resp = new LinkedHashMap<>();
                resp.put("dlq_batches", bufferStore.getDlqBatchCount());
                resp.put("dlq_bytes", bufferStore.getDlqBytes());
                resp.put("items", bufferStore.listDlq());
                sendJson(ex, 200, resp);
            } catch (Exception e) {
                log.error("Błąd odczytu DLQ", e);
                sendJson(ex, 500, Map.of("status", "error", "message", String.valueOf(e.getMessage())));
            }
        });
    }

    private static String extractQueryParam(String query, String key) {
        if (query == null || query.isBlank()) {
            return null;
        }
        for (String pair : query.split("&")) {
            int idx = pair.indexOf('=');
            if (idx > 0 && pair.substring(0, idx).equalsIgnoreCase(key)) {
                return pair.substring(idx + 1).trim();
            }
        }
        return null;
    }

    public void start() {
        server.start();
        log.info("ObservabilityServer nasłuchuje na porcie {} (/health/live, /health/ready, /status, /metrics, /admin/reload, /admin/checkpoints/reset, /admin/dlq, /admin/dlq/replay)",
                server.getAddress().getPort());
    }

    private static void sendJson(HttpExchange ex, int status, Object payload) throws IOException {
        byte[] bytes = MAPPER.writeValueAsBytes(payload);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    @Override
    public void close() {
        server.stop(2);
    }
}

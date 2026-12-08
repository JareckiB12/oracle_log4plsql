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
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("buffer", Map.of(
                    "queued_batches", bufferStore.getQueuedBatchCount(),
                    "queued_events", bufferStore.getQueuedEventCount(),
                    "ram_cached_payloads", bufferStore.getRamCachedPayloadCount(),
                    "disk_bytes", bufferStore.getDiskBytes(),
                    "backpressured", bufferStore.isBackpressured(),
                    "dlq_batches", bufferStore.getDlqBatchCount()
            ));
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
    }

    public void start() {
        server.start();
        log.info("ObservabilityServer nasłuchuje na porcie {} (/health/live, /health/ready, /status, /metrics, /admin/reload)",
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

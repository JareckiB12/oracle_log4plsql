package pl.loglab.poller;

import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pl.loglab.poller.buffer.SegmentWalBufferStore;
import pl.loglab.poller.config.PollerConfig;
import pl.loglab.poller.sender.VectorHttpSender;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class VectorHttpSenderTest {

    @Test
    void failsOverFromPrimaryToFallbackAndHandles413SplitAnd400Dlq(@TempDir Path tempDir) throws Exception {
        AtomicInteger primaryHits = new AtomicInteger(0);
        AtomicInteger fallbackHits = new AtomicInteger(0);
        AtomicInteger splitHits = new AtomicInteger(0);

        HttpServer primaryServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        primaryServer.createContext("/ingest", ex -> {
            primaryHits.incrementAndGet();
            ex.sendResponseHeaders(503, -1);
            ex.close();
        });
        primaryServer.start();

        HttpServer fallbackServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        fallbackServer.createContext("/ingest", ex -> {
            byte[] body = ex.getRequestBody().readAllBytes();
            String json = new String(VectorHttpSender.gunzip(body), StandardCharsets.UTF_8);
            if (json.contains("poison")) {
                ex.sendResponseHeaders(400, -1);
            } else if (json.length() > 45 && json.contains(",")) {
                splitHits.incrementAndGet();
                ex.sendResponseHeaders(413, -1);
            } else {
                fallbackHits.incrementAndGet();
                ex.sendResponseHeaders(200, -1);
            }
            ex.close();
        });
        fallbackServer.start();

        try {
            PollerConfig.BufferConfig bCfg = new PollerConfig.BufferConfig();
            bCfg.dataDir = tempDir.toString();

            PollerConfig.VectorConfig vCfg = new PollerConfig.VectorConfig();
            vCfg.primaryEndpoints = List.of("http://127.0.0.1:" + primaryServer.getAddress().getPort() + "/ingest");
            vCfg.fallbackEndpoints = List.of("http://127.0.0.1:" + fallbackServer.getAddress().getPort() + "/ingest");
            vCfg.circuitFailureThreshold = 1;
            vCfg.circuitOpenDurationMs = 60000;
            vCfg.senderConcurrency = 2;
            vCfg.poisonPillMaxAttempts = 2;
            vCfg.retryInitialBackoffMs = 100;

            try (SegmentWalBufferStore store = new SegmentWalBufferStore(bCfg);
                 VectorHttpSender sender = new VectorHttpSender(vCfg, store, new SimpleMeterRegistry())) {
                sender.start();

                byte[] bigArr = VectorHttpSender.gzip(
                        "[{\"id\":1,\"msg\":\"aaaaaaaaaaaaaaaaaaaa\"},{\"id\":2,\"msg\":\"bbbbbbbbbbbbbbbbbbbb\"}]"
                                .getBytes(StandardCharsets.UTF_8));
                store.enqueue("PDB_ERP_PROD", "prod", "tier1", 0, 1, 2, 2, bigArr);

                byte[] poison = VectorHttpSender.gzip("[{\"id\":3,\"msg\":\"poison\"}]".getBytes(StandardCharsets.UTF_8));
                store.enqueue("PDB_ERP_PROD", "prod", "tier1", 0, 3, 3, 1, poison);

                long deadline = System.currentTimeMillis() + 8000;
                while (System.currentTimeMillis() < deadline
                        && (store.getQueuedBatchCount() > 0 || store.getDlqBatchCount() < 1)) {
                    Thread.sleep(100);
                }

                assertTrue(primaryHits.get() >= 1);
                assertTrue(splitHits.get() >= 1);
                assertEquals(2, fallbackHits.get());
                assertEquals(1, store.getDlqBatchCount());
                assertEquals(0, store.getQueuedBatchCount());
            }
        } finally {
            primaryServer.stop(0);
            fallbackServer.stop(0);
        }
    }

    @Test
    void halfOpenCircuitBreakerDoesNotGetStuckOnHttp400(@TempDir Path tempDir) throws Exception {
        // Pkt 9 z review: 1. żądanie daje 503 (otwiera CB), po openDurationMs sonda HALF_OPEN dostaje 400
        // i MUSI zamknąć Circuit Breaker (CLOSED), żeby kolejne poprawne paczki przeszły normalnie!
        AtomicInteger callNum = new AtomicInteger(0);
        AtomicInteger okCount = new AtomicInteger(0);

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/ingest", ex -> {
            byte[] body = ex.getRequestBody().readAllBytes();
            String json = new String(VectorHttpSender.gunzip(body), StandardCharsets.UTF_8);
            int n = callNum.incrementAndGet();
            if (n == 1) {
                ex.sendResponseHeaders(503, -1); // Otwiera CB
            } else if (json.contains("bad")) {
                ex.sendResponseHeaders(400, -1); // Sonda HALF_OPEN dostaje 400 -> musi zamknąć CB!
            } else {
                okCount.incrementAndGet();
                ex.sendResponseHeaders(200, -1);
            }
            ex.close();
        });
        server.start();

        try {
            PollerConfig.BufferConfig bCfg = new PollerConfig.BufferConfig();
            bCfg.dataDir = tempDir.toString();

            PollerConfig.VectorConfig vCfg = new PollerConfig.VectorConfig();
            vCfg.primaryEndpoints = List.of("http://127.0.0.1:" + server.getAddress().getPort() + "/ingest");
            vCfg.circuitFailureThreshold = 1;
            vCfg.circuitOpenDurationMs = 1000;
            vCfg.senderConcurrency = 1;
            vCfg.poisonPillMaxAttempts = 1;
            vCfg.retryInitialBackoffMs = 250;

            try (SegmentWalBufferStore store = new SegmentWalBufferStore(bCfg);
                 VectorHttpSender sender = new VectorHttpSender(vCfg, store, new SimpleMeterRegistry())) {
                sender.start();

                byte[] bad = VectorHttpSender.gzip("[{\"id\":1,\"msg\":\"bad\"}]".getBytes(StandardCharsets.UTF_8));
                byte[] good = VectorHttpSender.gzip("[{\"id\":2,\"msg\":\"good\"}]".getBytes(StandardCharsets.UTF_8));
                store.enqueue("PDB_ERP_PROD", "prod", "tier1", 0, 1, 1, 1, bad);
                store.enqueue("PDB_ERP_PROD", "prod", "tier1", 0, 2, 2, 1, good);

                long deadline = System.currentTimeMillis() + 8000;
                while (System.currentTimeMillis() < deadline && okCount.get() < 1) {
                    Thread.sleep(100);
                }

                assertEquals(1, okCount.get(), "Circuit breaker nie może utknąć w HALF_OPEN po odpowiedzi HTTP 400");
                assertEquals(1, store.getDlqBatchCount());

                @SuppressWarnings("unchecked")
                List<Map<String, Object>> eps = (List<Map<String, Object>>) sender.statusSnapshot().get("endpoints");
                assertEquals("CLOSED", eps.get(0).get("state"));
            }
        } finally {
            server.stop(0);
        }
    }
}

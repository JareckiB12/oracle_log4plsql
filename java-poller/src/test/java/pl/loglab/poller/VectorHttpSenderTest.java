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
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class VectorHttpSenderTest {

    @Test
    void failsOverFromPrimaryToFallbackAndHandles413SplitAnd400Dlq(@TempDir Path tempDir) throws Exception {
        AtomicInteger primaryHits = new AtomicInteger(0);
        AtomicInteger fallbackHits = new AtomicInteger(0);
        AtomicInteger splitHits = new AtomicInteger(0);

        // Mock primary (HAProxy zwraca 503 — symulacja awarii HAProxy)
        HttpServer primaryServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        primaryServer.createContext("/ingest", ex -> {
            primaryHits.incrementAndGet();
            ex.sendResponseHeaders(503, -1);
            ex.close();
        });
        primaryServer.start();

        // Mock fallback (Vector działający: 413 dla paczek > 40B, 400 dla poison, 200 dla reszty)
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

                // 1. Paczka 2-elementowa (>45B) -> primary 503 -> failover -> 413 split -> 2x 200 OK
                byte[] bigArr = VectorHttpSender.gzip(
                        "[{\"id\":1,\"msg\":\"aaaaaaaaaaaaaaaaaaaa\"},{\"id\":2,\"msg\":\"bbbbbbbbbbbbbbbbbbbb\"}]"
                                .getBytes(StandardCharsets.UTF_8));
                store.enqueue("PDB_ERP_PROD", "prod", "tier1", 1, 2, 2, bigArr);

                // 2. Poison pill -> 400 -> po 2 próbach trafia do DLQ
                byte[] poison = VectorHttpSender.gzip("[{\"id\":3,\"msg\":\"poison\"}]".getBytes(StandardCharsets.UTF_8));
                store.enqueue("PDB_ERP_PROD", "prod", "tier1", 3, 3, 1, poison);

                long deadline = System.currentTimeMillis() + 8000;
                while (System.currentTimeMillis() < deadline
                        && (store.getQueuedBatchCount() > 0 || store.getDlqBatchCount() < 1)) {
                    Thread.sleep(100);
                }

                assertTrue(primaryHits.get() >= 1, "Primary powinien zostać przetestowany przed otwarciem CB");
                assertTrue(splitHits.get() >= 1, "Fallback powinien zwrócić 413 i wymusić split paczki");
                assertEquals(2, fallbackHits.get(), "Po podziale obie mniejsze paczki powinny otrzymać 200 OK");
                assertEquals(1, store.getDlqBatchCount(), "Poison pill powinien trafić do DLQ");
                assertEquals(0, store.getQueuedBatchCount(), "Kolejka powinna być pusta");
            }
        } finally {
            primaryServer.stop(0);
            fallbackServer.stop(0);
        }
    }
}

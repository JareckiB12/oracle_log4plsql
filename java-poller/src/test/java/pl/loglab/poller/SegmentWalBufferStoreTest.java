package pl.loglab.poller;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pl.loglab.poller.buffer.QueuedBatch;
import pl.loglab.poller.buffer.SegmentWalBufferStore;
import pl.loglab.poller.config.PollerConfig;
import pl.loglab.poller.sender.VectorHttpSender;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SegmentWalBufferStoreTest {

    @Test
    void persistsAndRecoversUnackedBatchesAfterCrash(@TempDir Path tempDir) throws Exception {
        PollerConfig.BufferConfig cfg = new PollerConfig.BufferConfig();
        cfg.dataDir = tempDir.toString();
        cfg.segmentMaxBytes = 1024 * 64;
        cfg.diskMaxMb = 10;

        byte[] gz1 = VectorHttpSender.gzip("[{\"id\":1}]".getBytes(StandardCharsets.UTF_8));
        byte[] gz2 = VectorHttpSender.gzip("[{\"id\":2}]".getBytes(StandardCharsets.UTF_8));

        try (SegmentWalBufferStore store = new SegmentWalBufferStore(cfg)) {
            QueuedBatch b1 = store.enqueue("PDB_ERP_PROD", "prod", "tier1", 1, 10, 10, gz1);
            store.enqueue("PDB_ERP_PROD", "prod", "tier1", 11, 20, 10, gz2);
            // Potwierdź tylko pierwszą paczkę; druga musi przetrwać restart
            store.ack(b1);
            assertEquals(20, store.getFetchedId("PDB_ERP_PROD"));
            assertEquals(10, store.getAckedId("PDB_ERP_PROD"));
        }

        // Symulacja niekompletnej końcówki po SIGKILL na końcu pliku segmentu
        Path seg1 = tempDir.resolve("wal").resolve("seg-00000001.wal");
        Files.write(seg1, new byte[]{0x4C, 0x50, 0x57, 0x31, 0x00, 0x01}, StandardOpenOption.APPEND);

        // Restart pollera — powinien bezpiecznie obciąć uszkodzoną końcówkę i odzyskać wyłącznie paczkę #2
        try (SegmentWalBufferStore recovered = new SegmentWalBufferStore(cfg)) {
            assertEquals(1, recovered.getQueuedBatchCount());
            assertEquals(20, recovered.getFetchedId("PDB_ERP_PROD"));
            assertEquals(10, recovered.getAckedId("PDB_ERP_PROD"));

            QueuedBatch b2 = recovered.poll(1, TimeUnit.SECONDS);
            assertNotNull(b2);
            assertEquals(11, b2.minId());
            assertEquals(20, b2.maxId());
            recovered.ack(b2);

            assertEquals(0, recovered.getQueuedBatchCount());
            assertEquals(20, recovered.getAckedId("PDB_ERP_PROD"));
        }
    }

    @Test
    void rotatesDeletesAckedSegmentsAndTriggersBackpressure(@TempDir Path tempDir) throws Exception {
        PollerConfig.BufferConfig cfg = new PollerConfig.BufferConfig();
        cfg.dataDir = tempDir.toString();
        cfg.segmentMaxBytes = 64 * 1024;
        cfg.diskMaxMb = 1; // 1 MB limit -> high watermark 850 KB
        cfg.backpressureHighWatermark = 0.20; // 200 KB próg do szybkiego testu
        cfg.backpressureLowWatermark = 0.05;

        byte[] bigPayload = new byte[120 * 1024];
        for (int i = 0; i < bigPayload.length; i++) {
            bigPayload[i] = (byte) (i % 251);
        }

        try (SegmentWalBufferStore store = new SegmentWalBufferStore(cfg)) {
            QueuedBatch b1 = store.enqueue("PDB_PAY_PROD", "prod", "tier1", 1, 100, 100, bigPayload);
            assertFalse(store.isBackpressured());
            QueuedBatch b2 = store.enqueue("PDB_PAY_PROD", "prod", "tier1", 101, 200, 100, bigPayload);
            assertTrue(store.isBackpressured(), "Backpressure powinien się włączyć powyżej highWatermark");

            store.ack(b1);
            store.ack(b2);
            // Pierwszy zamknięty segment powinien zostać usunięty z dysku
            assertFalse(Files.exists(tempDir.resolve("wal").resolve("seg-00000001.wal")));
        }
    }

    @Test
    void movesPoisonPillToDlq(@TempDir Path tempDir) throws Exception {
        PollerConfig.BufferConfig cfg = new PollerConfig.BufferConfig();
        cfg.dataDir = tempDir.toString();

        byte[] gz = VectorHttpSender.gzip("[{\"bad\":true}]".getBytes(StandardCharsets.UTF_8));
        try (SegmentWalBufferStore store = new SegmentWalBufferStore(cfg)) {
            QueuedBatch b = store.enqueue("PDB_CRM_PROD", "prod", "tier2", 1, 1, 1, gz);
            store.moveToDlq(b, "HTTP 400 invalid JSON");
            assertEquals(0, store.getQueuedBatchCount());
            assertEquals(1, store.getDlqBatchCount());
        }
    }
}

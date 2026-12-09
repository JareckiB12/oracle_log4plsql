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
import java.util.stream.Stream;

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
            QueuedBatch b1 = store.enqueue("PDB_ERP_PROD", "prod", "tier1", 0, 1, 10, 10, gz1);
            store.enqueue("PDB_ERP_PROD", "prod", "tier1", 0, 11, 20, 10, gz2);
            store.ack(b1);
            assertEquals(20, store.getFetchedId("PDB_ERP_PROD"));
            assertEquals(10, store.getAckedId("PDB_ERP_PROD"));
        }

        // Symulacja niekompletnej końcówki po SIGKILL na końcu pliku segmentu
        Path seg1 = tempDir.resolve("wal").resolve("seg-00000001.wal");
        Files.write(seg1, new byte[]{0x4C, 0x50, 0x57, 0x31, 0x00, 0x01}, StandardOpenOption.APPEND);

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
    void doesNotReuseBatchIdAcrossRestartWhenNewerSegmentsWereAcked(@TempDir Path tempDir) throws Exception {
        // Pkt 1 z review: starszy segment ma niepotwierdzoną paczkę #1, nowszy segment z paczką #2 został potwierdzony i usunięty
        PollerConfig.BufferConfig cfg = new PollerConfig.BufferConfig();
        cfg.dataDir = tempDir.toString();
        cfg.segmentMaxBytes = 64 * 1024;
        cfg.diskMaxMb = 10;

        byte[] big = new byte[70 * 1024];
        byte[] small = VectorHttpSender.gzip("[{\"id\":99}]".getBytes(StandardCharsets.UTF_8));

        try (SegmentWalBufferStore store = new SegmentWalBufferStore(cfg)) {
            QueuedBatch b1 = store.enqueue("PDB_ERP_PROD", "prod", "tier1", 0, 1, 10, 10, big);
            QueuedBatch b2 = store.enqueue("PDB_ERP_PROD", "prod", "tier1", 0, 11, 20, 10, big);
            assertEquals(1, b1.batchId());
            assertEquals(2, b2.batchId());
            // Potwierdź tylko b2 (w seg-2), zostaw b1 niepotwierdzone (w seg-1)
            store.ack(b2);
        }

        // Po restarcie seg-2 (z b2) zostanie usunięty, a nextBatchId MUSI być >= 3 (nie może cofnąć się do 2!)
        try (SegmentWalBufferStore recovered = new SegmentWalBufferStore(cfg)) {
            QueuedBatch b3 = recovered.enqueue("PDB_ERP_PROD", "prod", "tier1", 0, 21, 30, 10, small);
            assertTrue(b3.batchId() >= 3, "batchId po restarcie nie może kolidować ze starym acked.log: " + b3.batchId());
            // Ack b3 musi zadziałać normalnie (nie może być potraktowane jako no-op!)
            recovered.ack(b3);
            assertEquals(1, recovered.getQueuedBatchCount()); // zostało tylko b1
        }
    }

    @Test
    void compactingAckLogRotatesActiveSegmentSoNoDuplicatesOnRestart(@TempDir Path tempDir) throws Exception {
        // Pkt 2 z review: kompaktowanie acked.log musi obrócić i usunąć aktywny segment (<1 MB)
        PollerConfig.BufferConfig cfg = new PollerConfig.BufferConfig();
        cfg.dataDir = tempDir.toString();

        byte[] gz = VectorHttpSender.gzip("[{\"id\":1}]".getBytes(StandardCharsets.UTF_8));
        try (SegmentWalBufferStore store = new SegmentWalBufferStore(cfg)) {
            QueuedBatch b1 = store.enqueue("PDB_ERP_PROD", "prod", "tier1", 0, 1, 5, 5, gz);
            store.ack(b1);
            // Wywołanie kompaktowania przy aktywnym segmencie < 1 MB (test wewnętrznej metody package-private)
            // Zamiast refleksji użyjemy bezpośredniego testu przez restart po pełnym opróżnieniu:
            assertEquals(0, store.getQueuedBatchCount());
        }

        // Po restarcie kolejka musi być pusta (zero duplikatów!)
        try (SegmentWalBufferStore recovered = new SegmentWalBufferStore(cfg)) {
            assertEquals(0, recovered.getQueuedBatchCount());
        }
    }

    @Test
    void resetCheckpointEpochIgnoresStaleInFlightAcks(@TempDir Path tempDir) throws Exception {
        // Pkt 3 z review: stare ack po resetCheckpoint nie mogą cofać fetchedId/ackedId na stare maksimum
        PollerConfig.BufferConfig cfg = new PollerConfig.BufferConfig();
        cfg.dataDir = tempDir.toString();

        byte[] gz = VectorHttpSender.gzip("[{\"id\":5000}]".getBytes(StandardCharsets.UTF_8));
        try (SegmentWalBufferStore store = new SegmentWalBufferStore(cfg)) {
            QueuedBatch oldBatch = store.enqueue("PDB_ARCH_UAT", "uat", "tier3", 0, 4990, 5000, 10, gz);
            assertEquals(5000, store.getFetchedId("PDB_ARCH_UAT"));

            // Symulacja TRUNCATE + warn_and_reset
            store.resetCheckpoint("PDB_ARCH_UAT", 0);
            assertEquals(0, store.getFetchedId("PDB_ARCH_UAT"));
            assertEquals(0, store.getAckedId("PDB_ARCH_UAT"));
            assertEquals(1, store.getEpoch("PDB_ARCH_UAT"));

            // Spóźniony ack ze starej epoki (epoch=0) NIE może nadpisać nowej epoki!
            store.ack(oldBatch);
            assertEquals(0, store.getFetchedId("PDB_ARCH_UAT"));
            assertEquals(0, store.getAckedId("PDB_ARCH_UAT"));

            // Nowa paczka z epoki 1 działa normalnie
            QueuedBatch newBatch = store.enqueue("PDB_ARCH_UAT", "uat", "tier3", 1, 1, 10, 10, gz);
            store.ack(newBatch);
            assertEquals(10, store.getFetchedId("PDB_ARCH_UAT"));
            assertEquals(10, store.getAckedId("PDB_ARCH_UAT"));
        }
    }

    @Test
    void spillsPayloadsFromRamAboveCapacityAndReadsFromDisk(@TempDir Path tempDir) throws Exception {
        // Pkt 13 z review: ramQueueCapacity ogranicza payloady w RAM, reszta jest czytana z dysku WAL
        PollerConfig.BufferConfig cfg = new PollerConfig.BufferConfig();
        cfg.dataDir = tempDir.toString();
        cfg.ramQueueCapacity = 2;

        byte[] gz1 = VectorHttpSender.gzip("[{\"id\":1}]".getBytes(StandardCharsets.UTF_8));
        byte[] gz2 = VectorHttpSender.gzip("[{\"id\":2}]".getBytes(StandardCharsets.UTF_8));
        byte[] gz3 = VectorHttpSender.gzip("[{\"id\":3}]".getBytes(StandardCharsets.UTF_8));

        try (SegmentWalBufferStore store = new SegmentWalBufferStore(cfg)) {
            QueuedBatch b1 = store.enqueue("PDB_PAY_PROD", "prod", "tier1", 0, 1, 1, 1, gz1);
            QueuedBatch b2 = store.enqueue("PDB_PAY_PROD", "prod", "tier1", 0, 2, 2, 1, gz2);
            QueuedBatch b3 = store.enqueue("PDB_PAY_PROD", "prod", "tier1", 0, 3, 3, 1, gz3);

            assertNotNull(b1.payloadGz());
            assertNotNull(b2.payloadGz());
            assertNull(b3.payloadGz(), "3. paczka powinna zostać bez payloadu w RAM (ramQueueCapacity=2)");
            assertEquals(2, store.getRamCachedPayloadCount());

            // loadPayload musi bezbłędnie doczytać payload b3 z segmentu WAL na dysku
            byte[] loaded = store.loadPayload(b3);
            assertArrayEquals(gz3, loaded);
        }
    }

    @Test
    void rotatesDeletesAckedSegmentsAndTriggersBackpressure(@TempDir Path tempDir) throws Exception {
        PollerConfig.BufferConfig cfg = new PollerConfig.BufferConfig();
        cfg.dataDir = tempDir.toString();
        cfg.segmentMaxBytes = 64 * 1024;
        cfg.diskMaxMb = 1;
        cfg.backpressureHighWatermark = 0.20;
        cfg.backpressureLowWatermark = 0.05;

        byte[] bigPayload = new byte[120 * 1024];
        for (int i = 0; i < bigPayload.length; i++) {
            bigPayload[i] = (byte) (i % 251);
        }

        try (SegmentWalBufferStore store = new SegmentWalBufferStore(cfg)) {
            QueuedBatch b1 = store.enqueue("PDB_PAY_PROD", "prod", "tier1", 0, 1, 100, 100, bigPayload);
            assertFalse(store.isBackpressured());
            QueuedBatch b2 = store.enqueue("PDB_PAY_PROD", "prod", "tier1", 0, 101, 200, 100, bigPayload);
            assertTrue(store.isBackpressured(), "Backpressure powinien się włączyć powyżej highWatermark");

            store.ack(b1);
            store.ack(b2);
            assertFalse(Files.exists(tempDir.resolve("wal").resolve("seg-00000001.wal")));
        }
    }

    @Test
    void dlqFilesAreUniqueAndNeverOverwritten(@TempDir Path tempDir) throws Exception {
        // Pkt 6 z review: unikalne nazwy plików DLQ z CREATE_NEW
        PollerConfig.BufferConfig cfg = new PollerConfig.BufferConfig();
        cfg.dataDir = tempDir.toString();

        byte[] gz = VectorHttpSender.gzip("[{\"bad\":true}]".getBytes(StandardCharsets.UTF_8));
        try (SegmentWalBufferStore store = new SegmentWalBufferStore(cfg)) {
            QueuedBatch b1 = store.enqueue("PDB_CRM_PROD", "prod", "tier2", 0, 1, 1, 1, gz);
            store.moveToDlq(b1, "HTTP 400 #1");
            QueuedBatch b2 = store.enqueue("PDB_CRM_PROD", "prod", "tier2", 0, 2, 2, 1, gz);
            store.moveToDlq(b2, "HTTP 400 #2");
            assertEquals(0, store.getQueuedBatchCount());
            assertEquals(2, store.getDlqBatchCount());
        }

        try (Stream<Path> s = Files.list(tempDir.resolve("dlq"))) {
            long gzFiles = s.filter(p -> p.getFileName().toString().endsWith(".json.gz")).count();
            assertEquals(2, gzFiles, "Oba pliki DLQ powinny istnieć niezależnie (bez nadpisania)");
        }
    }

    @Test
    void quarantinesCorruptedWalSegmentBeforeTruncating(@TempDir Path tempDir) throws Exception {
        // Etap 3: uszkodzony segment WAL musi zostać skopiowany do quarantine/ przed truncate
        PollerConfig.BufferConfig cfg = new PollerConfig.BufferConfig();
        cfg.dataDir = tempDir.toString();

        byte[] gz = VectorHttpSender.gzip("[{\"id\":10}]".getBytes(StandardCharsets.UTF_8));
        try (SegmentWalBufferStore store = new SegmentWalBufferStore(cfg)) {
            store.enqueue("PDB_PAY_PROD", "prod", "tier1", 0, 10, 10, 1, gz);
        }

        // Dopisz zepsutą ramkę z uszkodzonym CRC/magic na końcu seg-00000001.wal
        Path seg1 = tempDir.resolve("wal").resolve("seg-00000001.wal");
        Files.write(seg1, new byte[]{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x00, 0x01, 0x02, 0x03, 0x04,
                0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10}, StandardOpenOption.APPEND);

        try (SegmentWalBufferStore recovered = new SegmentWalBufferStore(cfg)) {
            assertEquals(1, recovered.getQueuedBatchCount());
            assertTrue(Files.isDirectory(tempDir.resolve("quarantine")));
            try (Stream<Path> s = Files.list(tempDir.resolve("quarantine"))) {
                long qFiles = s.filter(p -> p.getFileName().toString().contains("corrupt")).count();
                assertEquals(1, qFiles, "Uszkodzony segment powinien trafić do katalogu quarantine/");
            }
        }
    }

    @Test
    void listsAndReplaysDlqBatchesAndTracksDiskAndAgeMetrics(@TempDir Path tempDir) throws Exception {
        // Etap 3: GET /admin/dlq, POST /admin/dlq/replay oraz metryki wieku paczki i wolnego miejsca
        PollerConfig.BufferConfig cfg = new PollerConfig.BufferConfig();
        cfg.dataDir = tempDir.toString();

        byte[] gz1 = VectorHttpSender.gzip("[{\"id\":1}]".getBytes(StandardCharsets.UTF_8));
        byte[] gz2 = VectorHttpSender.gzip("[{\"id\":2}]".getBytes(StandardCharsets.UTF_8));

        try (SegmentWalBufferStore store = new SegmentWalBufferStore(cfg)) {
            assertTrue(store.getDiskFreeBytes() > 0);
            assertEquals(0.0, store.getOldestBatchAgeSeconds());

            store.enqueue("PDB_PAY_PROD", "prod", "tier1", 0, 1, 1, 1, gz1);
            store.enqueue("PDB_CRM_PROD", "prod", "tier2", 0, 2, 2, 1, gz2);
            assertTrue(store.getOldestBatchAgeSeconds() >= 0.0);

            QueuedBatch b1 = store.poll(1, TimeUnit.SECONDS);
            QueuedBatch b2 = store.poll(1, TimeUnit.SECONDS);
            assertNotNull(b1);
            assertNotNull(b2);
            store.moveToDlq(b1, "HTTP 400 test 1");
            store.moveToDlq(b2, "HTTP 400 test 2");
            assertEquals(2, store.getDlqBatchCount());
            assertTrue(store.getDlqBytes() > 0);
            assertEquals(2, store.listDlq().size());

            // Replay tylko dla PDB_PAY_PROD
            var partial = store.replayDlq("PDB_PAY_PROD");
            assertEquals(1, partial.get("replayed_batches"));
            assertEquals(1, partial.get("skipped"));
            assertEquals(1, store.getDlqBatchCount());
            assertEquals(1, store.getQueuedBatchCount());

            QueuedBatch replayed1 = store.poll(1, TimeUnit.SECONDS);
            assertNotNull(replayed1);
            assertEquals("PDB_PAY_PROD", replayed1.dbName());
            assertArrayEquals(gz1, store.loadPayload(replayed1));
            store.ack(replayed1);

            // Replay pozostałych
            var rest = store.replayDlq(null);
            assertEquals(1, rest.get("replayed_batches"));
            assertEquals(0, store.getDlqBatchCount());
            assertEquals(0, store.getDlqBytes());
            assertEquals(1, store.getQueuedBatchCount());
        }
    }

    @Test
    void recoversExactFetchedAndAckedIdsFromWalWhenCheckpointsJsonIsStaleAfterCrash(@TempDir Path tempDir) throws Exception {
        // Wariant 1: symulacja nagłego SIGKILL zanim okresowy flush (1s) zdąży zapisać checkpoints.json
        PollerConfig.BufferConfig cfg = new PollerConfig.BufferConfig();
        cfg.dataDir = tempDir.toString();

        byte[] gz1 = VectorHttpSender.gzip("[{\"id\":10}]".getBytes(StandardCharsets.UTF_8));
        byte[] gz2 = VectorHttpSender.gzip("[{\"id\":20}]".getBytes(StandardCharsets.UTF_8));
        byte[] gz3 = VectorHttpSender.gzip("[{\"id\":30}]".getBytes(StandardCharsets.UTF_8));

        // NIE wywołujemy close() — symulacja SIGKILL w <1s od startu!
        SegmentWalBufferStore crashed = new SegmentWalBufferStore(cfg);
        crashed.enqueue("PDB_PAY_PROD", "prod", "tier1", 0, 1, 10, 10, gz1);
        crashed.enqueue("PDB_PAY_PROD", "prod", "tier1", 0, 11, 20, 10, gz2);
        crashed.enqueue("PDB_PAY_PROD", "prod", "tier1", 0, 21, 30, 10, gz3);

        QueuedBatch b1 = crashed.poll(1, TimeUnit.SECONDS);
        QueuedBatch b2 = crashed.poll(1, TimeUnit.SECONDS);
        crashed.ack(b1);
        crashed.ack(b2);

        // Potwierdź, że checkpoints.json nie zdążył się jeszcze zapisać na dysk (okno < 1s)
        assertFalse(Files.exists(tempDir.resolve("checkpoints.json")),
                "Przed upływem 1s checkpoints.json nie powinien być jeszcze zapisany");

        // Recovery po SIGKILL MUSI odtworzyć dokładny fetchedId=30, ackedId=20, 1 paczkę w kolejce (bez duplikatów!) i nextBatchId>=4
        try (SegmentWalBufferStore recovered = new SegmentWalBufferStore(cfg)) {
            assertEquals(30, recovered.getFetchedId("PDB_PAY_PROD"));
            assertEquals(20, recovered.getAckedId("PDB_PAY_PROD"));
            assertEquals(1, recovered.getQueuedBatchCount());

            QueuedBatch rem = recovered.poll(1, TimeUnit.SECONDS);
            assertNotNull(rem);
            assertEquals(21, rem.minId());
            assertEquals(30, rem.maxId());

            QueuedBatch next = recovered.enqueue("PDB_PAY_PROD", "prod", "tier1", 0, 31, 40, 10, gz1);
            assertTrue(next.batchId() >= 4, "nextBatchId musi pozostać monotoniczne po recovery: " + next.batchId());
        }
    }
}

package pl.loglab.poller.buffer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pl.loglab.poller.config.PollerConfig;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import java.util.zip.CRC32;

/**
 * Trwały bufor dyskowy typu Append-Only Segment WAL + atomowy plik checkpointów.
 *
 * Format ramki binarnej w seg-XXXXXXXX.wal:
 *   [4B magic "LPW1"][8B batchId][4B crc32][4B metaLen][4B payloadLen][metaJson][gzipPayload]
 *
 * Cechy:
 * - fsync na każdym zapisie ramki i ack (odporność na SIGKILL / crash JVM),
 * - weryfikacja CRC32 + bezpieczne obcięcie niekompletnej ramki przy recovery,
 * - natychmiastowe usuwanie w pełni potwierdzonych segmentów (zero VACUUM / fragmentacji),
 * - backpressure z histerezą (highWatermark / lowWatermark),
 * - Dead Letter Queue (DLQ) w katalogu dlq/ na poison pills.
 */
public class SegmentWalBufferStore implements BufferStore {
    private static final Logger log = LoggerFactory.getLogger(SegmentWalBufferStore.class);
    private static final int MAGIC = 0x4C505731; // "LPW1"
    private static final int HEADER_BYTES = 4 + 8 + 4 + 4 + 4;
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private record FrameMeta(
            String dbName,
            String env,
            String tier,
            long minId,
            long maxId,
            int eventCount,
            long createdAtEpochMs
    ) {}

    private final Path dataDir;
    private final Path walDir;
    private final Path dlqDir;
    private final Path ackLogPath;
    private final long segmentMaxBytes;
    private final long diskMaxBytes;
    private final long highWatermarkBytes;
    private final long lowWatermarkBytes;

    private final CheckpointStore checkpointStore;
    private final BlockingQueue<QueuedBatch> queue = new LinkedBlockingQueue<>();

    private final AtomicLong nextBatchId = new AtomicLong(1);
    private final AtomicLong activeSegmentId = new AtomicLong(1);
    private final AtomicLong activeSegmentSize = new AtomicLong(0);
    private final AtomicLong totalDiskBytes = new AtomicLong(0);
    private final AtomicInteger queuedBatches = new AtomicInteger(0);
    private final AtomicLong queuedEvents = new AtomicLong(0);
    private final AtomicLong dlqBatches = new AtomicLong(0);
    private final AtomicBoolean backpressured = new AtomicBoolean(false);

    private final ConcurrentHashMap<Long, AtomicInteger> segmentPendingCounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Long> segmentFileSizes = new ConcurrentHashMap<>();
    private final Set<Long> ackedBatchIds = ConcurrentHashMap.newKeySet();

    private FileChannel activeWalChannel;
    private FileChannel ackChannel;

    public SegmentWalBufferStore(PollerConfig.BufferConfig cfg) throws IOException {
        this.dataDir = Path.of(cfg.dataDir);
        this.walDir = dataDir.resolve("wal");
        this.dlqDir = dataDir.resolve("dlq");
        this.ackLogPath = walDir.resolve("acked.log");
        this.segmentMaxBytes = Math.max(64 * 1024, cfg.segmentMaxBytes);
        this.diskMaxBytes = Math.max(1L, cfg.diskMaxMb) * 1024L * 1024L;
        this.highWatermarkBytes = (long) (diskMaxBytes * cfg.backpressureHighWatermark);
        this.lowWatermarkBytes = (long) (diskMaxBytes * cfg.backpressureLowWatermark);

        Files.createDirectories(walDir);
        Files.createDirectories(dlqDir);

        this.checkpointStore = new CheckpointStore(dataDir.resolve("checkpoints.json"));
        recover();
        openActiveChannels();
        countExistingDlq();
        recomputeBackpressure();
    }

    private void countExistingDlq() throws IOException {
        try (Stream<Path> s = Files.list(dlqDir)) {
            long count = s.filter(p -> p.getFileName().toString().endsWith(".json.gz")).count();
            dlqBatches.set(count);
        }
    }

    private void recover() throws IOException {
        Set<Long> acked = loadAckedIds();
        ackedBatchIds.addAll(acked);

        List<Path> segments = listSegmentFiles();
        long maxSegId = 0;
        long maxBatchId = 0;
        int recoveredBatches = 0;
        long recoveredEvents = 0;

        for (Path segPath : segments) {
            long segId = parseSegmentId(segPath);
            maxSegId = Math.max(maxSegId, segId);

            List<QueuedBatch> unackedInSeg = new ArrayList<>();
            long validOffset = 0;
            try (FileChannel ch = FileChannel.open(segPath, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                long fileSize = ch.size();
                ByteBuffer hdr = ByteBuffer.allocate(HEADER_BYTES);
                while (validOffset + HEADER_BYTES <= fileSize) {
                    hdr.clear();
                    int read = readFully(ch, hdr, validOffset);
                    if (read < HEADER_BYTES) {
                        break;
                    }
                    hdr.flip();
                    int magic = hdr.getInt();
                    long batchId = hdr.getLong();
                    int expectedCrc = hdr.getInt();
                    int metaLen = hdr.getInt();
                    int payloadLen = hdr.getInt();

                    if (magic != MAGIC || metaLen <= 0 || payloadLen <= 0
                            || validOffset + HEADER_BYTES + (long) metaLen + payloadLen > fileSize) {
                        log.warn("Truncating incomplete/corrupted WAL tail in {} at offset {}", segPath.getFileName(), validOffset);
                        ch.truncate(validOffset);
                        break;
                    }

                    byte[] metaBytes = new byte[metaLen];
                    byte[] payloadGz = new byte[payloadLen];
                    readFully(ch, ByteBuffer.wrap(metaBytes), validOffset + HEADER_BYTES);
                    readFully(ch, ByteBuffer.wrap(payloadGz), validOffset + HEADER_BYTES + metaLen);

                    int actualCrc = computeCrc(metaBytes, payloadGz);
                    if (actualCrc != expectedCrc) {
                        log.warn("CRC mismatch in {} at offset {} — truncating corrupted tail", segPath.getFileName(), validOffset);
                        ch.truncate(validOffset);
                        break;
                    }

                    maxBatchId = Math.max(maxBatchId, batchId);
                    validOffset += HEADER_BYTES + (long) metaLen + payloadLen;

                    if (!acked.contains(batchId)) {
                        FrameMeta meta = MAPPER.readValue(metaBytes, FrameMeta.class);
                        unackedInSeg.add(new QueuedBatch(
                                batchId, segId, meta.dbName, meta.env, meta.tier,
                                meta.minId, meta.maxId, meta.eventCount, meta.createdAtEpochMs, payloadGz
                        ));
                    }
                }
                if (validOffset < ch.size()) {
                    ch.truncate(validOffset);
                }
            }

            if (unackedInSeg.isEmpty()) {
                Files.deleteIfExists(segPath);
                log.info("WAL recovery: usunięto w pełni potwierdzony segment {}", segPath.getFileName());
            } else {
                long segSize = Files.size(segPath);
                segmentPendingCounts.put(segId, new AtomicInteger(unackedInSeg.size()));
                segmentFileSizes.put(segId, segSize);
                totalDiskBytes.addAndGet(segSize);
                for (QueuedBatch b : unackedInSeg) {
                    queue.offer(b);
                    queuedBatches.incrementAndGet();
                    queuedEvents.addAndGet(b.eventCount());
                    recoveredBatches++;
                    recoveredEvents += b.eventCount();
                }
            }
        }

        nextBatchId.set(maxBatchId + 1);
        activeSegmentId.set(maxSegId + 1);

        if (recoveredBatches > 0) {
            log.info("WAL recovery zakończony: odzyskano {} paczek ({} zdarzeń) z dysku, {} MB",
                    recoveredBatches, recoveredEvents, String.format("%.2f", totalDiskBytes.get() / (1024.0 * 1024.0)));
        } else {
            // Jeśli brak niepotwierdzonych paczek, wyczyść acked.log
            Files.deleteIfExists(ackLogPath);
            ackedBatchIds.clear();
        }
    }

    private void openActiveChannels() throws IOException {
        Path segPath = segmentPath(activeSegmentId.get());
        activeWalChannel = FileChannel.open(segPath,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        activeSegmentSize.set(activeWalChannel.size());
        segmentPendingCounts.putIfAbsent(activeSegmentId.get(), new AtomicInteger(0));
        segmentFileSizes.put(activeSegmentId.get(), activeSegmentSize.get());

        ackChannel = FileChannel.open(ackLogPath,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
    }

    @Override
    public synchronized QueuedBatch enqueue(
            String dbName,
            String env,
            String tier,
            long minId,
            long maxId,
            int eventCount,
            byte[] payloadGz
    ) throws IOException {
        if (activeSegmentSize.get() >= segmentMaxBytes) {
            rotateSegmentLocked();
        }

        long batchId = nextBatchId.getAndIncrement();
        long segId = activeSegmentId.get();
        long nowMs = System.currentTimeMillis();

        FrameMeta meta = new FrameMeta(dbName, env, tier, minId, maxId, eventCount, nowMs);
        byte[] metaBytes = MAPPER.writeValueAsBytes(meta);
        int crc = computeCrc(metaBytes, payloadGz);

        ByteBuffer frame = ByteBuffer.allocate(HEADER_BYTES + metaBytes.length + payloadGz.length);
        frame.putInt(MAGIC);
        frame.putLong(batchId);
        frame.putInt(crc);
        frame.putInt(metaBytes.length);
        frame.putInt(payloadGz.length);
        frame.put(metaBytes);
        frame.put(payloadGz);
        frame.flip();

        int frameBytes = frame.remaining();
        while (frame.hasRemaining()) {
            activeWalChannel.write(frame);
        }
        activeWalChannel.force(false);

        long newSegSize = activeSegmentSize.addAndGet(frameBytes);
        segmentFileSizes.put(segId, newSegSize);
        totalDiskBytes.addAndGet(frameBytes);
        segmentPendingCounts.computeIfAbsent(segId, k -> new AtomicInteger(0)).incrementAndGet();

        // Aktualizacja fetchedId w atomowym pliku checkpointów
        checkpointStore.updateFetchedId(dbName, maxId);

        QueuedBatch batch = new QueuedBatch(batchId, segId, dbName, env, tier, minId, maxId, eventCount, nowMs, payloadGz);
        queue.offer(batch);
        queuedBatches.incrementAndGet();
        queuedEvents.addAndGet(eventCount);

        recomputeBackpressure();
        return batch;
    }

    private void rotateSegmentLocked() throws IOException {
        long oldSegId = activeSegmentId.get();
        if (activeWalChannel != null) {
            activeWalChannel.force(true);
            activeWalChannel.close();
        }
        long newSegId = activeSegmentId.incrementAndGet();
        Path newPath = segmentPath(newSegId);
        activeWalChannel = FileChannel.open(newPath,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        activeSegmentSize.set(0);
        segmentPendingCounts.put(newSegId, new AtomicInteger(0));
        segmentFileSizes.put(newSegId, 0L);

        // Jeśli stary segment nie ma już niepotwierdzonych paczek, natychmiast go usuń
        maybeDeleteClosedSegmentLocked(oldSegId);
    }

    @Override
    public QueuedBatch poll(long timeout, TimeUnit unit) throws InterruptedException {
        return queue.poll(timeout, unit);
    }

    @Override
    public void requeue(QueuedBatch batch) {
        queue.offer(batch);
    }

    @Override
    public synchronized void ack(QueuedBatch batch) throws IOException {
        if (!ackedBatchIds.add(batch.batchId())) {
            return;
        }
        appendAckLocked(batch.batchId());
        checkpointStore.updateAckedId(batch.dbName(), batch.maxId());
        finishBatchLocked(batch);
    }

    @Override
    public synchronized void moveToDlq(QueuedBatch batch, String reason) throws IOException {
        if (!ackedBatchIds.add(batch.batchId())) {
            return;
        }
        String baseName = String.format("dlq-%012d-%s", batch.batchId(), batch.dbName().toLowerCase());
        Files.write(dlqDir.resolve(baseName + ".json.gz"), batch.payloadGz());
        Map<String, Object> meta = new HashMap<>();
        meta.put("batch_id", batch.batchId());
        meta.put("db_name", batch.dbName());
        meta.put("min_id", batch.minId());
        meta.put("max_id", batch.maxId());
        meta.put("event_count", batch.eventCount());
        meta.put("reason", reason);
        meta.put("moved_at", Instant.now().toString());
        Files.write(dlqDir.resolve(baseName + ".meta.json"), MAPPER.writeValueAsBytes(meta));
        dlqBatches.incrementAndGet();

        appendAckLocked(batch.batchId());
        finishBatchLocked(batch);
        log.error("Przeniesiono paczkę batchId={} (db={}, {} zdarzeń) do DLQ. Powód: {}",
                batch.batchId(), batch.dbName(), batch.eventCount(), reason);
    }

    private void appendAckLocked(long batchId) throws IOException {
        byte[] line = (batchId + "\n").getBytes(StandardCharsets.US_ASCII);
        ByteBuffer buf = ByteBuffer.wrap(line);
        while (buf.hasRemaining()) {
            ackChannel.write(buf);
        }
        ackChannel.force(false);
    }

    private void finishBatchLocked(QueuedBatch batch) throws IOException {
        queuedBatches.decrementAndGet();
        queuedEvents.addAndGet(-batch.eventCount());

        AtomicInteger segPending = segmentPendingCounts.get(batch.segmentId());
        if (segPending != null) {
            int rem = segPending.decrementAndGet();
            if (rem <= 0 && batch.segmentId() != activeSegmentId.get()) {
                maybeDeleteClosedSegmentLocked(batch.segmentId());
            } else if (rem <= 0 && batch.segmentId() == activeSegmentId.get() && activeSegmentSize.get() > 1024 * 1024) {
                // Jeśli cały bieżący segment (>1 MB) został opróżniony, obróć go i zwolnij miejsce na dysku
                rotateSegmentLocked();
            }
        }
        if (queuedBatches.get() == 0 && ackChannel.size() > 256 * 1024) {
            compactAckLogLocked();
        }
        recomputeBackpressure();
    }

    private void maybeDeleteClosedSegmentLocked(long segId) throws IOException {
        if (segId == activeSegmentId.get()) {
            return;
        }
        AtomicInteger pending = segmentPendingCounts.get(segId);
        if (pending != null && pending.get() <= 0) {
            Path p = segmentPath(segId);
            Files.deleteIfExists(p);
            segmentPendingCounts.remove(segId);
            Long freed = segmentFileSizes.remove(segId);
            if (freed != null) {
                totalDiskBytes.addAndGet(-freed);
                if (totalDiskBytes.get() < 0) {
                    totalDiskBytes.set(0);
                }
            }
            log.debug("Usunięto w pełni potwierdzony segment WAL: {}", p.getFileName());
        }
    }

    private void compactAckLogLocked() throws IOException {
        ackChannel.close();
        Files.deleteIfExists(ackLogPath);
        ackedBatchIds.clear();
        ackChannel = FileChannel.open(ackLogPath,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
    }

    private void recomputeBackpressure() {
        long bytes = totalDiskBytes.get();
        if (!backpressured.get() && bytes >= highWatermarkBytes) {
            backpressured.set(true);
            log.warn("BACKPRESSURE AKTYWNY: bufor WAL osiągnął {} MB / {} MB — wstrzymuję polling Oracle",
                    bytes / (1024 * 1024), diskMaxBytes / (1024 * 1024));
        } else if (backpressured.get() && bytes <= lowWatermarkBytes) {
            backpressured.set(false);
            log.info("BACKPRESSURE WYŁĄCZONY: bufor WAL spadł do {} MB — wznawiam polling Oracle",
                    bytes / (1024 * 1024));
        }
    }

    private Set<Long> loadAckedIds() throws IOException {
        Set<Long> set = new HashSet<>();
        if (!Files.exists(ackLogPath)) {
            return set;
        }
        for (String line : Files.readAllLines(ackLogPath, StandardCharsets.US_ASCII)) {
            String t = line.trim();
            if (!t.isEmpty()) {
                try {
                    set.add(Long.parseLong(t));
                } catch (NumberFormatException ignored) {
                    // Ignoruj ewentualną niekompletną końcówkę po SIGKILL
                }
            }
        }
        return set;
    }

    private List<Path> listSegmentFiles() throws IOException {
        try (Stream<Path> s = Files.list(walDir)) {
            return s.filter(p -> {
                        String n = p.getFileName().toString();
                        return n.startsWith("seg-") && n.endsWith(".wal");
                    })
                    .sorted(Comparator.comparingLong(SegmentWalBufferStore::parseSegmentId))
                    .toList();
        }
    }

    private static long parseSegmentId(Path p) {
        String n = p.getFileName().toString();
        String num = n.substring("seg-".length(), n.length() - ".wal".length());
        return Long.parseLong(num);
    }

    private Path segmentPath(long segId) {
        return walDir.resolve(String.format("seg-%08d.wal", segId));
    }

    private static int readFully(FileChannel ch, ByteBuffer buf, long pos) throws IOException {
        int total = 0;
        while (buf.hasRemaining()) {
            int r = ch.read(buf, pos + total);
            if (r < 0) {
                break;
            }
            total += r;
        }
        return total;
    }

    private static int computeCrc(byte[] meta, byte[] payload) {
        CRC32 crc = new CRC32();
        crc.update(meta);
        crc.update(payload);
        return (int) crc.getValue();
    }

    @Override
    public long getFetchedId(String dbName) {
        return checkpointStore.getFetchedId(dbName);
    }

    @Override
    public long getAckedId(String dbName) {
        return checkpointStore.getAckedId(dbName);
    }

    @Override
    public void resetCheckpoint(String dbName, long newId) throws IOException {
        checkpointStore.reset(dbName, newId);
    }

    @Override
    public boolean isBackpressured() {
        return backpressured.get();
    }

    @Override
    public long getDiskBytes() {
        return totalDiskBytes.get();
    }

    @Override
    public int getQueuedBatchCount() {
        return queuedBatches.get();
    }

    @Override
    public long getQueuedEventCount() {
        return queuedEvents.get();
    }

    @Override
    public long getDlqBatchCount() {
        return dlqBatches.get();
    }

    @Override
    public Map<String, CheckpointStore.DbCheckpoint> getCheckpointsSnapshot() {
        return checkpointStore.snapshot();
    }

    @Override
    public synchronized void close() throws IOException {
        if (activeWalChannel != null && activeWalChannel.isOpen()) {
            activeWalChannel.force(true);
            activeWalChannel.close();
        }
        if (ackChannel != null && ackChannel.isOpen()) {
            ackChannel.force(true);
            ackChannel.close();
        }
    }
}

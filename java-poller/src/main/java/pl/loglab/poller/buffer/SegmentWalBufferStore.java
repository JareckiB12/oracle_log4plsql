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
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;
import java.util.zip.CRC32;

/**
 * Trwały bufor dyskowy typu Append-Only Segment WAL + atomowy plik checkpointów.
 *
 * Wdrożone poprawki z review (Etap 1 + Etap 2):
 * - ReentrantLock zamiast synchronized (brak pinningu Virtual Threads na JDK 21),
 * - trwały monotoniczny nextBatchId = max(checkpoint, segments, acked.log) + 1 (pkt 1),
 * - bezwarunkowa rotacja i usunięcie aktywnego segmentu przed kompaktowaniem acked.log (pkt 2),
 * - epoka (epoch) w ramkach WAL i checkpointach (pkt 3),
 * - unikalne nazwy DLQ z timestamp+UUID + CREATE_NEW + fsync przed ack (pkt 6),
 * - ackedBatchIds.add() dopiero PO trwałym zapisie appendAckLocked (pkt 11),
 * - truncate aktywnego segmentu po błędzie write (pkt 12),
 * - hybrydowa kolejka RAM (ramQueueCapacity): powyżej limitu payloadGz=null, doczytywany z WAL po (segId, offset) (pkt 13).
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
            long epoch,
            long minId,
            long maxId,
            int eventCount,
            long createdAtEpochMs
    ) {}

    private final Path dataDir;
    private final Path walDir;
    private final Path dlqDir;
    private final Path quarantineDir;
    private final Path ackLogPath;
    private final long segmentMaxBytes;
    private final long diskMaxBytes;
    private final long highWatermarkBytes;
    private final long lowWatermarkBytes;
    private final int ramQueueCapacity;

    private final ReentrantLock lock = new ReentrantLock();
    private final CheckpointStore checkpointStore;
    private final BlockingQueue<QueuedBatch> queue = new LinkedBlockingQueue<>();

    private final AtomicLong nextBatchId = new AtomicLong(1);
    private final AtomicLong activeSegmentId = new AtomicLong(1);
    private final AtomicLong activeSegmentSize = new AtomicLong(0);
    private final AtomicLong totalDiskBytes = new AtomicLong(0);
    private final AtomicInteger queuedBatches = new AtomicInteger(0);
    private final AtomicLong queuedEvents = new AtomicLong(0);
    private final AtomicInteger ramCachedPayloads = new AtomicInteger(0);
    private final AtomicLong dlqBatches = new AtomicLong(0);
    private final AtomicLong dlqBytes = new AtomicLong(0);
    private final AtomicBoolean backpressured = new AtomicBoolean(false);

    private final ConcurrentHashMap<Long, AtomicInteger> segmentPendingCounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Long> segmentFileSizes = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Long> pendingBatchCreatedAt = new ConcurrentHashMap<>();
    private final Set<Long> ackedBatchIds = ConcurrentHashMap.newKeySet();

    private FileChannel activeWalChannel;
    private FileChannel ackChannel;

    public SegmentWalBufferStore(PollerConfig.BufferConfig cfg) throws IOException {
        this.dataDir = Path.of(cfg.dataDir);
        this.walDir = dataDir.resolve("wal");
        this.dlqDir = dataDir.resolve("dlq");
        this.quarantineDir = dataDir.resolve("quarantine");
        this.ackLogPath = walDir.resolve("acked.log");
        this.segmentMaxBytes = Math.max(64 * 1024, cfg.segmentMaxBytes);
        this.diskMaxBytes = Math.max(1L, cfg.diskMaxMb) * 1024L * 1024L;
        this.highWatermarkBytes = (long) (diskMaxBytes * cfg.backpressureHighWatermark);
        this.lowWatermarkBytes = (long) (diskMaxBytes * cfg.backpressureLowWatermark);
        this.ramQueueCapacity = Math.max(1, cfg.ramQueueCapacity);

        Files.createDirectories(walDir);
        Files.createDirectories(dlqDir);

        this.checkpointStore = new CheckpointStore(dataDir.resolve("checkpoints.json"));
        recover();
        openActiveChannels();
        countExistingDlq();
        recomputeBackpressure();
    }

    private void countExistingDlq() throws IOException {
        long count = 0;
        long bytes = 0;
        try (Stream<Path> s = Files.list(dlqDir)) {
            for (Path p : s.toList()) {
                if (Files.isRegularFile(p)) {
                    bytes += Files.size(p);
                    if (p.getFileName().toString().endsWith(".json.gz")) {
                        count++;
                    }
                }
            }
        }
        dlqBatches.set(count);
        dlqBytes.set(bytes);
    }

    private void quarantineCorruptSegment(Path segPath, long validOffset, long fileSize, long lastValidBatchId, String reason) {
        try {
            Files.createDirectories(quarantineDir);
            String qName = segPath.getFileName().toString().replace(".wal", "")
                    + "-corrupt-" + System.currentTimeMillis() + ".wal";
            Path target = quarantineDir.resolve(qName);
            Files.copy(segPath, target, StandardCopyOption.REPLACE_EXISTING);
            log.warn("WAL kwarantanna: skopiowano uszkodzony segment {} do {} (powód: {}, validOffset={}, fileSize={}, lastValidBatchId={})",
                    segPath.getFileName(), target, reason, validOffset, fileSize, lastValidBatchId);
        } catch (IOException ex) {
            log.error("Nie udało się skopiować uszkodzonego segmentu {} do kwarantanny: {}", segPath.getFileName(), ex.getMessage());
        }
    }

    private void recover() throws IOException {
        Set<Long> acked = loadAckedIds();
        ackedBatchIds.addAll(acked);
        long maxAckedId = acked.stream().mapToLong(Long::longValue).max().orElse(0L);

        List<Path> segments = listSegmentFiles();
        List<Path> fullyAckedSegments = new ArrayList<>();
        long maxSegId = 0;
        long maxBatchId = 0;
        int recoveredBatches = 0;
        long recoveredEvents = 0;

        for (Path segPath : segments) {
            long segId = parseSegmentId(segPath);
            maxSegId = Math.max(maxSegId, segId);

            List<QueuedBatch> unackedInSeg = new ArrayList<>();
            long validOffset = 0;
            long lastValidBatchInSeg = 0;
            boolean quarantined = false;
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
                        quarantineCorruptSegment(segPath, validOffset, fileSize, lastValidBatchInSeg, "invalid header or truncated frame");
                        quarantined = true;
                        ch.truncate(validOffset);
                        break;
                    }

                    byte[] metaBytes = new byte[metaLen];
                    byte[] payloadGz = new byte[payloadLen];
                    long payloadOffset = validOffset + HEADER_BYTES + metaLen;
                    readFully(ch, ByteBuffer.wrap(metaBytes), validOffset + HEADER_BYTES);
                    readFully(ch, ByteBuffer.wrap(payloadGz), payloadOffset);

                    int actualCrc = computeCrc(metaBytes, payloadGz);
                    if (actualCrc != expectedCrc) {
                        quarantineCorruptSegment(segPath, validOffset, fileSize, lastValidBatchInSeg, "CRC mismatch");
                        quarantined = true;
                        ch.truncate(validOffset);
                        break;
                    }

                    maxBatchId = Math.max(maxBatchId, batchId);
                    lastValidBatchInSeg = batchId;
                    validOffset += HEADER_BYTES + (long) metaLen + payloadLen;

                    FrameMeta meta = MAPPER.readValue(metaBytes, FrameMeta.class);
                    boolean isAcked = acked.contains(batchId);
                    // Wariant 1: zawsze odbuduj fetchedId/ackedId z ramek WAL (ochrona przed nieaktualnym checkpoints.json po SIGKILL)
                    checkpointStore.advanceFromWalRecovery(meta.dbName, meta.epoch, meta.maxId, isAcked, batchId + 1L);

                    if (!isAcked) {
                        byte[] cached = null;
                        if (ramCachedPayloads.get() < ramQueueCapacity) {
                            cached = payloadGz;
                            ramCachedPayloads.incrementAndGet();
                        }
                        unackedInSeg.add(new QueuedBatch(
                                batchId, segId, meta.epoch, payloadOffset, payloadLen,
                                meta.dbName, meta.env, meta.tier,
                                meta.minId, meta.maxId, meta.eventCount, meta.createdAtEpochMs, cached
                        ));
                    }
                }
                if (validOffset < ch.size()) {
                    if (!quarantined) {
                        quarantineCorruptSegment(segPath, validOffset, ch.size(), lastValidBatchInSeg, "trailing partial header");
                    }
                    ch.truncate(validOffset);
                }
            }

            if (unackedInSeg.isEmpty()) {
                fullyAckedSegments.add(segPath);
            } else {
                long segSize = Files.size(segPath);
                segmentPendingCounts.put(segId, new AtomicInteger(unackedInSeg.size()));
                segmentFileSizes.put(segId, segSize);
                totalDiskBytes.addAndGet(segSize);
                for (QueuedBatch b : unackedInSeg) {
                    pendingBatchCreatedAt.put(b.batchId(), b.createdAtEpochMs());
                    queue.offer(b);
                    queuedBatches.incrementAndGet();
                    queuedEvents.addAndGet(b.eventCount());
                    recoveredBatches++;
                    recoveredEvents += b.eventCount();
                }
            }
        }

        // Pkt 1 + Wariant 1: najpierw utrwal odzyskane checkpoints.json i nextBatchId, dopiero POTEM kasuj stare segmenty i acked.log!
        long safeNextBatchId = Math.max(
                checkpointStore.getPersistedNextBatchId(),
                Math.max(maxBatchId, maxAckedId) + 1L
        );
        nextBatchId.set(safeNextBatchId);
        activeSegmentId.set(maxSegId + 1);
        checkpointStore.ensureNextBatchIdAtLeast(safeNextBatchId);
        checkpointStore.flushIfDirty();

        for (Path segPath : fullyAckedSegments) {
            Files.deleteIfExists(segPath);
            log.info("WAL recovery: usunięto w pełni potwierdzony segment {}", segPath.getFileName());
        }

        if (recoveredBatches > 0) {
            log.info("WAL recovery zakończony: odzyskano {} paczek ({} zdarzeń, w RAM: {}), {} MB, nextBatchId={}",
                    recoveredBatches, recoveredEvents, ramCachedPayloads.get(),
                    String.format("%.2f", totalDiskBytes.get() / (1024.0 * 1024.0)), safeNextBatchId);
        } else {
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
    public QueuedBatch enqueue(
            String dbName,
            String env,
            String tier,
            long epoch,
            long minId,
            long maxId,
            int eventCount,
            byte[] payloadGz
    ) throws IOException {
        lock.lock();
        try {
            if (activeSegmentSize.get() >= segmentMaxBytes) {
                rotateSegmentLocked();
            }

            long batchId = nextBatchId.getAndIncrement();
            long segId = activeSegmentId.get();
            long nowMs = System.currentTimeMillis();

            FrameMeta meta = new FrameMeta(dbName, env, tier, epoch, minId, maxId, eventCount, nowMs);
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
            long posBefore = activeWalChannel.size();
            long payloadOffset = posBefore + HEADER_BYTES + metaBytes.length;

            // Pkt 12: w razie błędu zapisu (np. ENOSPC) przytnij segment do ostatniej poprawnej pozycji
            try {
                while (frame.hasRemaining()) {
                    activeWalChannel.write(frame);
                }
                activeWalChannel.force(false);
            } catch (IOException writeEx) {
                try {
                    activeWalChannel.truncate(posBefore);
                } catch (IOException truncEx) {
                    writeEx.addSuppressed(truncEx);
                }
                throw writeEx;
            }

            long newSegSize = activeSegmentSize.addAndGet(frameBytes);
            segmentFileSizes.put(segId, newSegSize);
            totalDiskBytes.addAndGet(frameBytes);
            segmentPendingCounts.computeIfAbsent(segId, k -> new AtomicInteger(0)).incrementAndGet();

            // Atomowa aktualizacja fetchedId + trwałego licznika nextBatchId
            checkpointStore.updateFetchedIdAndBatchCounter(dbName, epoch, maxId, nextBatchId.get());

            // Pkt 13: hybrydowy bufor RAM — trzymaj payloadGz w pamięci tylko do ramQueueCapacity
            byte[] cachedPayload = null;
            if (ramCachedPayloads.get() < ramQueueCapacity) {
                cachedPayload = payloadGz;
                ramCachedPayloads.incrementAndGet();
            }

            QueuedBatch batch = new QueuedBatch(
                    batchId, segId, epoch, payloadOffset, payloadGz.length,
                    dbName, env, tier, minId, maxId, eventCount, nowMs, cachedPayload
            );
            pendingBatchCreatedAt.put(batchId, nowMs);
            queue.offer(batch);
            queuedBatches.incrementAndGet();
            queuedEvents.addAndGet(eventCount);

            recomputeBackpressure();
            return batch;
        } finally {
            lock.unlock();
        }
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
    public byte[] loadPayload(QueuedBatch batch) throws IOException {
        if (batch.payloadGz() != null) {
            return batch.payloadGz();
        }
        Path segPath = segmentPath(batch.segmentId());
        byte[] payload = new byte[batch.payloadLength()];
        try (FileChannel ch = FileChannel.open(segPath, StandardOpenOption.READ)) {
            int read = readFully(ch, ByteBuffer.wrap(payload), batch.payloadOffset());
            if (read != batch.payloadLength()) {
                throw new IOException("Incomplete payload read from " + segPath.getFileName()
                        + " at offset " + batch.payloadOffset() + " (read=" + read + ", expected=" + batch.payloadLength() + ")");
            }
        }
        return payload;
    }

    @Override
    public void ack(QueuedBatch batch) throws IOException {
        ackInternal(batch, true);
    }

    @Override
    public void ackSplitParent(QueuedBatch batch) throws IOException {
        ackInternal(batch, false);
    }

    private void ackInternal(QueuedBatch batch, boolean advanceAckedCheckpoint) throws IOException {
        lock.lock();
        try {
            if (ackedBatchIds.contains(batch.batchId())) {
                return;
            }
            // Pkt 11: najpierw trwały zapis do acked.log, dopiero potem aktualizacja zbioru w RAM!
            appendAckLocked(batch.batchId());
            ackedBatchIds.add(batch.batchId());
            if (advanceAckedCheckpoint) {
                checkpointStore.updateAckedId(batch.dbName(), batch.epoch(), batch.maxId());
            }
            finishBatchLocked(batch);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void moveToDlq(QueuedBatch batch, String reason) throws IOException {
        lock.lock();
        try {
            if (ackedBatchIds.contains(batch.batchId())) {
                return;
            }
            byte[] payload = loadPayload(batch);

            // Pkt 6: unikalna nazwa (timestamp + batchId + UUID) + CREATE_NEW + fsync PRZED ack!
            String unique = String.format("dlq-%d-%012d-%s-%s",
                    System.currentTimeMillis(),
                    batch.batchId(),
                    UUID.randomUUID().toString().substring(0, 8),
                    batch.dbName().toLowerCase());

            writeFileCreateNewAndSync(dlqDir.resolve(unique + ".json.gz"), payload);

            Map<String, Object> meta = new LinkedHashMap<>();
            meta.put("batch_id", batch.batchId());
            meta.put("db_name", batch.dbName());
            meta.put("env", batch.env());
            meta.put("tier", batch.tier());
            meta.put("epoch", batch.epoch());
            meta.put("min_id", batch.minId());
            meta.put("max_id", batch.maxId());
            meta.put("event_count", batch.eventCount());
            meta.put("reason", reason);
            meta.put("moved_at", Instant.now().toString());
            byte[] metaBytes = MAPPER.writeValueAsBytes(meta);
            writeFileCreateNewAndSync(dlqDir.resolve(unique + ".meta.json"), metaBytes);
            dlqBatches.incrementAndGet();
            dlqBytes.addAndGet(payload.length + metaBytes.length);

            appendAckLocked(batch.batchId());
            ackedBatchIds.add(batch.batchId());
            finishBatchLocked(batch);
            log.error("Przeniesiono paczkę batchId={} (db={}, {} zdarzeń) do DLQ ({}). Powód: {}",
                    batch.batchId(), batch.dbName(), batch.eventCount(), unique, reason);
        } finally {
            lock.unlock();
        }
    }

    private static void writeFileCreateNewAndSync(Path path, byte[] data) throws IOException {
        try (FileChannel ch = FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            ByteBuffer buf = ByteBuffer.wrap(data);
            while (buf.hasRemaining()) {
                ch.write(buf);
            }
            ch.force(true);
        }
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
        pendingBatchCreatedAt.remove(batch.batchId());
        queuedBatches.decrementAndGet();
        queuedEvents.addAndGet(-batch.eventCount());
        if (batch.payloadGz() != null) {
            ramCachedPayloads.decrementAndGet();
        }

        AtomicInteger segPending = segmentPendingCounts.get(batch.segmentId());
        if (segPending != null) {
            int rem = segPending.decrementAndGet();
            if (rem <= 0 && batch.segmentId() != activeSegmentId.get()) {
                maybeDeleteClosedSegmentLocked(batch.segmentId());
            } else if (rem <= 0 && batch.segmentId() == activeSegmentId.get() && activeSegmentSize.get() > 1024 * 1024) {
                rotateSegmentLocked();
            }
        }
        // Pkt 2: przed kompaktowaniem acked.log ZAWSZE obróć i usuń aktywny segment,
        // aby żaden potwierdzony wpis nie został na dysku bez swojego ack!
        if (queuedBatches.get() == 0 && ackChannel.size() > 256 * 1024) {
            compactAckLogAndRotateLocked();
        }
        recomputeBackpressure();
    }

    private void maybeDeleteClosedSegmentLocked(long segId) throws IOException {
        if (segId == activeSegmentId.get()) {
            return;
        }
        AtomicInteger pending = segmentPendingCounts.get(segId);
        if (pending != null && pending.get() <= 0) {
            // Wariant 1: ZAWSZE utrwal checkpoints.json przed usunięciem segmentu WAL z dysku!
            checkpointStore.flushIfDirty();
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

    void compactAckLogAndRotateLocked() throws IOException {
        if (activeSegmentSize.get() > 0) {
            rotateSegmentLocked();
        }
        checkpointStore.flushIfDirty();
        ackChannel.close();
        Files.deleteIfExists(ackLogPath);
        ackedBatchIds.clear();
        ackChannel = FileChannel.open(ackLogPath,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
    }

    private void recomputeBackpressure() {
        long bytes = totalDiskBytes.get() + dlqBytes.get();
        if (!backpressured.get() && bytes >= highWatermarkBytes) {
            backpressured.set(true);
            log.warn("BACKPRESSURE AKTYWNY: bufor WAL+DLQ osiągnął {} MB / {} MB — wstrzymuję polling Oracle",
                    bytes / (1024 * 1024), diskMaxBytes / (1024 * 1024));
        } else if (backpressured.get() && bytes <= lowWatermarkBytes) {
            backpressured.set(false);
            log.info("BACKPRESSURE WYŁĄCZONY: bufor WAL+DLQ spadł do {} MB — wznawiam polling Oracle",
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
                    // Ignoruj niekompletną końcówkę po SIGKILL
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
    public long getEpoch(String dbName) {
        return checkpointStore.getEpoch(dbName);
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
    public long getDiskFreeBytes() {
        try {
            return Files.getFileStore(walDir).getUsableSpace();
        } catch (IOException e) {
            return -1L;
        }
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
    public int getRamCachedPayloadCount() {
        return ramCachedPayloads.get();
    }

    @Override
    public double getOldestBatchAgeSeconds() {
        long oldest = Long.MAX_VALUE;
        for (Long createdAt : pendingBatchCreatedAt.values()) {
            if (createdAt != null && createdAt < oldest) {
                oldest = createdAt;
            }
        }
        if (oldest == Long.MAX_VALUE) {
            return 0.0;
        }
        return Math.max(0.0, (System.currentTimeMillis() - oldest) / 1000.0);
    }

    @Override
    public long getDlqBatchCount() {
        return dlqBatches.get();
    }

    @Override
    public long getDlqBytes() {
        return dlqBytes.get();
    }

    @Override
    public List<Map<String, Object>> listDlq() throws IOException {
        List<Map<String, Object>> items = new ArrayList<>();
        try (Stream<Path> s = Files.list(dlqDir)) {
            List<Path> metas = s.filter(p -> p.getFileName().toString().endsWith(".meta.json"))
                    .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                    .toList();
            for (Path metaPath : metas) {
                String baseName = metaPath.getFileName().toString().replace(".meta.json", "");
                Path gzPath = dlqDir.resolve(baseName + ".json.gz");
                @SuppressWarnings("unchecked")
                Map<String, Object> meta = MAPPER.readValue(metaPath.toFile(), LinkedHashMap.class);
                meta.put("file", baseName);
                meta.put("payload_bytes", Files.exists(gzPath) ? Files.size(gzPath) : 0L);
                items.add(meta);
            }
        }
        return items;
    }

    @Override
    public Map<String, Object> replayDlq(String dbFilter) throws IOException {
        String normalizedFilter = (dbFilter != null && !dbFilter.isBlank()) ? dbFilter.trim().toUpperCase() : null;
        int replayedBatches = 0;
        long replayedEvents = 0;
        int skipped = 0;
        List<String> errors = new ArrayList<>();

        List<Path> metas;
        try (Stream<Path> s = Files.list(dlqDir)) {
            metas = s.filter(p -> p.getFileName().toString().endsWith(".meta.json"))
                    .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                    .toList();
        }

        for (Path metaPath : metas) {
            String baseName = metaPath.getFileName().toString().replace(".meta.json", "");
            Path gzPath = dlqDir.resolve(baseName + ".json.gz");
            try {
                @SuppressWarnings("unchecked")
                Map<String, Object> meta = MAPPER.readValue(metaPath.toFile(), Map.class);
                String dbName = String.valueOf(meta.getOrDefault("db_name", "UNKNOWN")).toUpperCase();
                if (normalizedFilter != null && !normalizedFilter.equals(dbName)) {
                    skipped++;
                    continue;
                }
                if (!Files.exists(gzPath)) {
                    errors.add(baseName + ": missing .json.gz payload");
                    continue;
                }

                String env = String.valueOf(meta.getOrDefault("env", "prod"));
                String tier = String.valueOf(meta.getOrDefault("tier", "tier2"));
                long minId = ((Number) meta.getOrDefault("min_id", 0)).longValue();
                long maxId = ((Number) meta.getOrDefault("max_id", 0)).longValue();
                int eventCount = ((Number) meta.getOrDefault("event_count", 1)).intValue();
                long currentEpoch = checkpointStore.getEpoch(dbName);

                byte[] payloadGz = Files.readAllBytes(gzPath);
                long freedBytes = payloadGz.length + Files.size(metaPath);

                enqueue(dbName, env, tier, currentEpoch, minId, maxId, eventCount, payloadGz);

                Files.deleteIfExists(gzPath);
                Files.deleteIfExists(metaPath);
                dlqBatches.updateAndGet(v -> Math.max(0, v - 1));
                dlqBytes.updateAndGet(v -> Math.max(0, v - freedBytes));

                replayedBatches++;
                replayedEvents += eventCount;
                log.info("DLQ replay: przywrócono paczkę {} (db={}, {} zdarzeń) do kolejki WAL", baseName, dbName, eventCount);
            } catch (Exception ex) {
                errors.add(baseName + ": " + ex.getMessage());
                log.error("DLQ replay nieudany dla {}: {}", baseName, ex.getMessage());
            }
        }

        recomputeBackpressure();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("status", errors.isEmpty() ? "ok" : "partial");
        result.put("db_filter", normalizedFilter);
        result.put("replayed_batches", replayedBatches);
        result.put("replayed_events", replayedEvents);
        result.put("skipped", skipped);
        result.put("errors", errors);
        return result;
    }

    @Override
    public Map<String, CheckpointStore.DbCheckpoint> getCheckpointsSnapshot() {
        return checkpointStore.snapshot();
    }

    @Override
    public void close() throws IOException {
        lock.lock();
        try {
            checkpointStore.flushIfDirty();
            if (activeWalChannel != null && activeWalChannel.isOpen()) {
                activeWalChannel.force(true);
                activeWalChannel.close();
            }
            if (ackChannel != null && ackChannel.isOpen()) {
                ackChannel.force(true);
                ackChannel.close();
            }
        } finally {
            lock.unlock();
        }
    }
}

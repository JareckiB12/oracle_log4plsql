package pl.loglab.poller.buffer;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Atomowy plik checkpointów (z ReentrantLock bez pinningu Virtual Threads).
 * Przechowuje:
 * - trwały, monotoniczny licznik nextBatchId (ochrona przed ponownym użyciem batchId po restarcie),
 * - per-DB: fetchedId, ackedId oraz epoch (ochrona przed cofnięciem resetCheckpoint przez stare acki).
 */
public class CheckpointStore {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(SerializationFeature.INDENT_OUTPUT);

    public static class DbCheckpoint {
        public long fetchedId;
        public long ackedId;
        public long epoch;
        public String updatedAt;

        public DbCheckpoint() {}

        public DbCheckpoint(long fetchedId, long ackedId, long epoch, String updatedAt) {
            this.fetchedId = fetchedId;
            this.ackedId = ackedId;
            this.epoch = epoch;
            this.updatedAt = updatedAt;
        }
    }

    public static class StateFile {
        public long nextBatchId = 1;
        public Map<String, DbCheckpoint> databases = new HashMap<>();
    }

    private static final long PERIODIC_FLUSH_NANOS = 1_000_000_000L; // 1 s

    private final Path filePath;
    private final ReentrantLock lock = new ReentrantLock();
    private final ConcurrentHashMap<String, DbCheckpoint> checkpoints = new ConcurrentHashMap<>();
    private volatile long persistedNextBatchId = 1L;
    private boolean dirty = false;
    private long lastPersistNanos = System.nanoTime();

    public CheckpointStore(Path filePath) throws IOException {
        this.filePath = filePath;
        Files.createDirectories(filePath.getParent());
        load();
    }

    private void load() throws IOException {
        if (!Files.exists(filePath)) {
            return;
        }
        byte[] bytes = Files.readAllBytes(filePath);
        if (bytes.length == 0) {
            return;
        }
        JsonNode root = MAPPER.readTree(bytes);
        if (root.has("databases") && root.get("databases").isObject()) {
            StateFile state = MAPPER.treeToValue(root, StateFile.class);
            persistedNextBatchId = Math.max(1L, state.nextBatchId);
            if (state.databases != null) {
                checkpoints.putAll(state.databases);
            }
        } else if (root.isObject()) {
            // Kompatybilność wsteczna ze starym płaskim formatem checkpoints.json
            Map<String, DbCheckpoint> legacy = MAPPER.convertValue(root, new TypeReference<>() {});
            if (legacy != null) {
                checkpoints.putAll(legacy);
            }
        }
    }

    public long getPersistedNextBatchId() {
        return persistedNextBatchId;
    }

    public long getFetchedId(String dbName) {
        DbCheckpoint cp = checkpoints.get(dbName);
        return cp != null ? cp.fetchedId : 0L;
    }

    public long getAckedId(String dbName) {
        DbCheckpoint cp = checkpoints.get(dbName);
        return cp != null ? cp.ackedId : 0L;
    }

    public long getEpoch(String dbName) {
        DbCheckpoint cp = checkpoints.get(dbName);
        return cp != null ? cp.epoch : 0L;
    }

    public void updateFetchedIdAndBatchCounter(String dbName, long epoch, long maxId, long nextBatchId) throws IOException {
        lock.lock();
        try {
            boolean changed = false;
            if (nextBatchId > persistedNextBatchId) {
                persistedNextBatchId = nextBatchId;
                changed = true;
            }
            DbCheckpoint cp = checkpoints.computeIfAbsent(dbName,
                    k -> new DbCheckpoint(0, 0, epoch, Instant.now().toString()));
            if (epoch == cp.epoch && maxId > cp.fetchedId) {
                cp.fetchedId = maxId;
                cp.updatedAt = Instant.now().toString();
                changed = true;
            }
            if (changed) {
                dirty = true;
                maybeFlushPeriodicLocked();
            }
        } finally {
            lock.unlock();
        }
    }

    public void updateAckedId(String dbName, long epoch, long maxId) throws IOException {
        lock.lock();
        try {
            DbCheckpoint cp = checkpoints.computeIfAbsent(dbName,
                    k -> new DbCheckpoint(0, 0, epoch, Instant.now().toString()));
            // Ignoruj spóźnione acki ze starej epoki po resetCheckpoint (pkt 3!)
            if (epoch != cp.epoch) {
                return;
            }
            if (maxId > cp.ackedId) {
                cp.ackedId = maxId;
                cp.updatedAt = Instant.now().toString();
                dirty = true;
                maybeFlushPeriodicLocked();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Odbudowa stanu checkpointów w RAM podczas recovery z ramek WAL (zarówno potwierdzonych jak i niepotwierdzonych).
     * Gwarantuje 0% braków i 0% dodatkowych duplikatów po SIGKILL mimo okresowego flushu checkpoints.json.
     */
    public void advanceFromWalRecovery(String dbName, long epoch, long maxId, boolean isAcked, long nextBatchIdCandidate) {
        lock.lock();
        try {
            if (nextBatchIdCandidate > persistedNextBatchId) {
                persistedNextBatchId = nextBatchIdCandidate;
                dirty = true;
            }
            DbCheckpoint cp = checkpoints.computeIfAbsent(dbName,
                    k -> new DbCheckpoint(0, 0, epoch, Instant.now().toString()));
            if (epoch != cp.epoch) {
                return;
            }
            if (maxId > cp.fetchedId) {
                cp.fetchedId = maxId;
                cp.updatedAt = Instant.now().toString();
                dirty = true;
            }
            if (isAcked && maxId > cp.ackedId) {
                cp.ackedId = maxId;
                cp.updatedAt = Instant.now().toString();
                dirty = true;
            }
        } finally {
            lock.unlock();
        }
    }

    public void ensureNextBatchIdAtLeast(long candidate) {
        lock.lock();
        try {
            if (candidate > persistedNextBatchId) {
                persistedNextBatchId = candidate;
                dirty = true;
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Wymusza synchroniczny atomowy zapis checkpoints.json jeśli stan w RAM jest nowszy niż na dysku.
     * Obowiązkowo wywoływane przed usunięciem segmentu WAL, przed kompaktowaniem acked.log i przy close().
     */
    public void flushIfDirty() throws IOException {
        lock.lock();
        try {
            if (dirty) {
                persistAtomic();
            }
        } finally {
            lock.unlock();
        }
    }

    private void maybeFlushPeriodicLocked() throws IOException {
        if (dirty && (System.nanoTime() - lastPersistNanos) >= PERIODIC_FLUSH_NANOS) {
            persistAtomic();
        }
    }

    public void reset(String dbName, long newId) throws IOException {
        lock.lock();
        try {
            DbCheckpoint prev = checkpoints.get(dbName);
            long nextEpoch = prev != null ? prev.epoch + 1 : 1L;
            checkpoints.put(dbName, new DbCheckpoint(newId, newId, nextEpoch, Instant.now().toString()));
            persistAtomic();
        } finally {
            lock.unlock();
        }
    }

    public Map<String, DbCheckpoint> snapshot() {
        lock.lock();
        try {
            Map<String, DbCheckpoint> copy = new HashMap<>();
            checkpoints.forEach((k, v) -> copy.put(k, new DbCheckpoint(v.fetchedId, v.ackedId, v.epoch, v.updatedAt)));
            return Collections.unmodifiableMap(copy);
        } finally {
            lock.unlock();
        }
    }

    private void persistAtomic() throws IOException {
        StateFile state = new StateFile();
        state.nextBatchId = persistedNextBatchId;
        state.databases = new HashMap<>(checkpoints);
        byte[] data = MAPPER.writeValueAsBytes(state);

        Path tmp = filePath.resolveSibling(filePath.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = ByteBuffer.wrap(data);
            while (buf.hasRemaining()) {
                ch.write(buf);
            }
            ch.force(true);
        }
        Files.move(tmp, filePath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        dirty = false;
        lastPersistNanos = System.nanoTime();
    }
}

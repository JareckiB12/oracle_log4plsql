package pl.loglab.poller.buffer;

import com.fasterxml.jackson.core.type.TypeReference;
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

/**
 * Atomowy plik checkpointów przechowujący dwa kursory dla każdej bazy:
 * - fetchedId: ostatnie ID zapisane do bufora WAL
 * - ackedId:   ostatnie ID potwierdzone HTTP 200 OK przez Vectora
 */
public class CheckpointStore {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(SerializationFeature.INDENT_OUTPUT);

    public static class DbCheckpoint {
        public long fetchedId;
        public long ackedId;
        public String updatedAt;

        public DbCheckpoint() {}

        public DbCheckpoint(long fetchedId, long ackedId, String updatedAt) {
            this.fetchedId = fetchedId;
            this.ackedId = ackedId;
            this.updatedAt = updatedAt;
        }
    }

    private final Path filePath;
    private final ConcurrentHashMap<String, DbCheckpoint> checkpoints = new ConcurrentHashMap<>();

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
        Map<String, DbCheckpoint> loaded = MAPPER.readValue(bytes, new TypeReference<>() {});
        if (loaded != null) {
            checkpoints.putAll(loaded);
        }
    }

    public long getFetchedId(String dbName) {
        DbCheckpoint cp = checkpoints.get(dbName);
        return cp != null ? cp.fetchedId : 0L;
    }

    public long getAckedId(String dbName) {
        DbCheckpoint cp = checkpoints.get(dbName);
        return cp != null ? cp.ackedId : 0L;
    }

    public synchronized void updateFetchedId(String dbName, long maxId) throws IOException {
        DbCheckpoint cp = checkpoints.computeIfAbsent(dbName, k -> new DbCheckpoint(0, 0, Instant.now().toString()));
        if (maxId > cp.fetchedId) {
            cp.fetchedId = maxId;
            cp.updatedAt = Instant.now().toString();
            persistAtomic();
        }
    }

    public synchronized void updateAckedId(String dbName, long maxId) throws IOException {
        DbCheckpoint cp = checkpoints.computeIfAbsent(dbName, k -> new DbCheckpoint(0, 0, Instant.now().toString()));
        if (maxId > cp.ackedId) {
            cp.ackedId = maxId;
            if (cp.fetchedId < cp.ackedId) {
                cp.fetchedId = cp.ackedId;
            }
            cp.updatedAt = Instant.now().toString();
            persistAtomic();
        }
    }

    public synchronized void reset(String dbName, long newId) throws IOException {
        checkpoints.put(dbName, new DbCheckpoint(newId, newId, Instant.now().toString()));
        persistAtomic();
    }

    public Map<String, DbCheckpoint> snapshot() {
        Map<String, DbCheckpoint> copy = new HashMap<>();
        checkpoints.forEach((k, v) -> copy.put(k, new DbCheckpoint(v.fetchedId, v.ackedId, v.updatedAt)));
        return Collections.unmodifiableMap(copy);
    }

    private void persistAtomic() throws IOException {
        byte[] data = MAPPER.writeValueAsBytes(checkpoints);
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
    }
}

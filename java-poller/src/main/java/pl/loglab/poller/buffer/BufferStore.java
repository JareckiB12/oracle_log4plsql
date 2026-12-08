package pl.loglab.poller.buffer;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public interface BufferStore extends AutoCloseable {
    QueuedBatch enqueue(
            String dbName,
            String env,
            String tier,
            long epoch,
            long minId,
            long maxId,
            int eventCount,
            byte[] payloadGz
    ) throws IOException;

    QueuedBatch poll(long timeout, TimeUnit unit) throws InterruptedException;

    void requeue(QueuedBatch batch);

    byte[] loadPayload(QueuedBatch batch) throws IOException;

    void ack(QueuedBatch batch) throws IOException;

    /**
     * Potwierdza usunięcie paczki nadrzędnej po podziale 413 BEZ przesuwania ackedId
     * (ackedId przesuną dopiero jej połówki po udanym HTTP 200 OK).
     */
    void ackSplitParent(QueuedBatch batch) throws IOException;

    void moveToDlq(QueuedBatch batch, String reason) throws IOException;

    long getFetchedId(String dbName);

    long getAckedId(String dbName);

    long getEpoch(String dbName);

    void resetCheckpoint(String dbName, long newId) throws IOException;

    boolean isBackpressured();

    long getDiskBytes();

    int getQueuedBatchCount();

    long getQueuedEventCount();

    int getRamCachedPayloadCount();

    long getDlqBatchCount();

    Map<String, CheckpointStore.DbCheckpoint> getCheckpointsSnapshot();

    @Override
    void close() throws IOException;
}

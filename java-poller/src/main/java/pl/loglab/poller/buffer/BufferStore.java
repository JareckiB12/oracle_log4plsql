package pl.loglab.poller.buffer;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public interface BufferStore extends AutoCloseable {
    QueuedBatch enqueue(
            String dbName,
            String env,
            String tier,
            long minId,
            long maxId,
            int eventCount,
            byte[] payloadGz
    ) throws IOException;

    QueuedBatch poll(long timeout, TimeUnit unit) throws InterruptedException;

    void requeue(QueuedBatch batch);

    void ack(QueuedBatch batch) throws IOException;

    void moveToDlq(QueuedBatch batch, String reason) throws IOException;

    long getFetchedId(String dbName);

    long getAckedId(String dbName);

    void resetCheckpoint(String dbName, long newId) throws IOException;

    boolean isBackpressured();

    long getDiskBytes();

    int getQueuedBatchCount();

    long getQueuedEventCount();

    long getDlqBatchCount();

    Map<String, CheckpointStore.DbCheckpoint> getCheckpointsSnapshot();

    @Override
    void close() throws IOException;
}

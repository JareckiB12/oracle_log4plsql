package pl.loglab.poller.buffer;

public record QueuedBatch(
        long batchId,
        long segmentId,
        String dbName,
        String env,
        String tier,
        long minId,
        long maxId,
        int eventCount,
        long createdAtEpochMs,
        byte[] payloadGz
) {}

package pl.loglab.poller.buffer;

/**
 * Reprezentacja paczki w buforze WAL.
 * Gdy kolejka RAM przekracza ramQueueCapacity, payloadGz jest null i jest doczytywany
 * bezpośrednio z pliku segmentu WAL pod pozycją (fileOffset, payloadLen) w momencie wysyłki.
 */
public record QueuedBatch(
        long batchId,
        long segmentId,
        long epoch,
        long payloadOffset,
        int payloadLength,
        String dbName,
        String env,
        String tier,
        long minId,
        long maxId,
        int eventCount,
        long createdAtEpochMs,
        byte[] payloadGz
) {}

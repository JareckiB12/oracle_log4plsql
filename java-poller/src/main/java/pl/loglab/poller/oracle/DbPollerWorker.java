package pl.loglab.poller.oracle;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pl.loglab.poller.buffer.BufferStore;
import pl.loglab.poller.config.PollerConfig;

import java.io.ByteArrayOutputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Types;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPOutputStream;

/**
 * Dedykowany Virtual Thread odpytujący pojedynczą bazę Oracle (PDB).
 *
 * Wdrożone poprawki z review (Etap 1 + Etap 2):
 * - przy błędzie AUTH natychmiastowe zamknięcie HikariDataSource (brak logowań housekeepera w tle — pkt 4),
 * - NUMTODSINTERVAL(?, 'SECOND') + zatrzymanie pętli na pierwszym zbyt młodym wierszu (pkt 5 i 14),
 * - prawdziwy stan HALTED przy warn_and_halt + logowanie błędów checkSequenceReset (pkt 15),
 * - czyszczenie gauge poller_db_up przy zamknięciu workera (pkt 8),
 * - CountingOutputStream mierzący bajty nieskompresowanego JSON przed gzip,
 * - osobna kategoria błędów BUFFER (nie miesza błędów dysku z błędami Oracle),
 * - System.nanoTime() w sleepInterruptible, catch (Throwable) chroniący przed cichą śmiercią wątku (pkt 16).
 */
public class DbPollerWorker implements Runnable, AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(DbPollerWorker.class);
    private static final JsonFactory JSON_FACTORY = new JsonFactory();

    // Współdzielony 2-wątkowy housekeeper dla wszystkich pul HikariCP (przy 170 bazach oszczędza ~168 wątków OS!)
    private static final ScheduledExecutorService SHARED_HIKARI_HOUSEKEEPER =
            Executors.newScheduledThreadPool(2, r -> {
                Thread t = new Thread(r, "hikari-shared-housekeeper");
                t.setDaemon(true);
                return t;
            });

    private static final String POLL_SQL = "SELECT "
            + "t.id, "
            + "TO_CHAR(SYS_EXTRACT_UTC(FROM_TZ(CAST(t.ldate AS TIMESTAMP), COALESCE(?, TO_CHAR(SYSTIMESTAMP, 'TZH:TZM')))), 'YYYY-MM-DD HH24:MI:SS') AS ldate_iso, "
            + "t.lhsecs, "
            + "t.llevel, "
            + "lv.lcode AS llevel_code, "
            + "t.lsection, "
            + "t.ltexte, "
            + "t.luser, "
            + "CASE WHEN t.ldate < SYSDATE - NUMTODSINTERVAL(?, 'SECOND') THEN 1 ELSE 0 END AS is_mature, "
            + "GREATEST(0, ROUND((SYSDATE - t.ldate) * 86400)) AS row_age_sec "
            + "FROM LOG4PLSQL.TLOG t "
            + "LEFT JOIN LOG4PLSQL.TLOGLEVEL lv ON lv.llevel = t.llevel "
            + "WHERE t.id > ? "
            + "ORDER BY t.id ASC "
            + "FETCH FIRST ? ROWS ONLY";

    private static final class BufferWriteException extends IOException {
        BufferWriteException(IOException cause) {
            super(cause.getMessage(), cause);
        }
    }

    private final PollerConfig.ResolvedDbConfig db;
    private final PollerConfig.VectorConfig vectorCfg;
    private final String collectorInstance;
    private final BufferStore bufferStore;
    private final MeterRegistry metrics;

    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicBoolean halted = new AtomicBoolean(false);
    private final AtomicInteger upState = new AtomicInteger(0);
    private final AtomicLong lagSeconds = new AtomicLong(0);
    private final AtomicInteger consecutiveErrors = new AtomicInteger(0);
    private final AtomicLong totalFetched = new AtomicLong(0);
    private final AtomicReference<String> stateLabel = new AtomicReference<>("STARTING");
    private final AtomicReference<String> lastError = new AtomicReference<>(null);
    private final AtomicReference<Instant> nextPollAt = new AtomicReference<>(Instant.now());

    private final Counter fetchedCounter;
    private final Timer pollTimer;
    private final Gauge upGauge;
    private final Gauge lagGauge;
    private volatile HikariDataSource dataSource;

    public DbPollerWorker(
            PollerConfig.ResolvedDbConfig db,
            PollerConfig.VectorConfig vectorCfg,
            String collectorInstance,
            BufferStore bufferStore,
            MeterRegistry metrics
    ) {
        this.db = db;
        this.vectorCfg = vectorCfg;
        this.collectorInstance = collectorInstance;
        this.bufferStore = bufferStore;
        this.metrics = metrics;

        this.fetchedCounter = Counter.builder("poller_events_fetched_total")
                .tag("db", db.name())
                .tag("env", db.env())
                .tag("tier", db.tier())
                .register(metrics);
        this.pollTimer = Timer.builder("poller_db_poll_duration_seconds")
                .tag("db", db.name())
                .tag("env", db.env())
                .tag("tier", db.tier())
                .register(metrics);
        this.upGauge = Gauge.builder("poller_db_up", upState, AtomicInteger::get)
                .tag("db", db.name())
                .tag("env", db.env())
                .tag("tier", db.tier())
                .register(metrics);
        this.lagGauge = Gauge.builder("poller_db_lag_seconds", lagSeconds, AtomicLong::get)
                .tag("db", db.name())
                .tag("env", db.env())
                .tag("tier", db.tier())
                .register(metrics);
    }

    private HikariDataSource ensureDataSource() {
        if (dataSource != null && !dataSource.isClosed()) {
            return dataSource;
        }
        HikariConfig hc = new HikariConfig();
        hc.setPoolName("hikari-" + db.name());
        hc.setJdbcUrl(db.jdbcUrl());
        hc.setUsername(db.username());
        hc.setPassword(db.password());
        hc.setMaximumPoolSize(Math.max(1, db.poolMaxSize()));
        hc.setMinimumIdle(Math.max(0, db.poolMinIdle()));
        if (db.poolMinIdle() == 0) {
            hc.setIdleTimeout(10_000L);
        }
        hc.setScheduledExecutor(SHARED_HIKARI_HOUSEKEEPER);
        hc.setConnectionTimeout(db.connectTimeoutMs());
        hc.setValidationTimeout(Math.min(5000, db.connectTimeoutMs()));
        hc.setReadOnly(true);
        hc.setKeepaliveTime(60_000L);
        hc.setInitializationFailTimeout(-1);
        hc.addDataSourceProperty("oracle.net.CONNECT_TIMEOUT", String.valueOf(db.connectTimeoutMs()));
        hc.addDataSourceProperty("oracle.jdbc.ReadTimeout", String.valueOf(db.readTimeoutMs()));
        hc.addDataSourceProperty("v$session.program", "java-poller");
        hc.addDataSourceProperty("v$session.module", "log4plsql-poller");
        dataSource = new HikariDataSource(hc);
        return dataSource;
    }

    private void closeDataSource() {
        HikariDataSource ds = dataSource;
        dataSource = null;
        if (ds != null && !ds.isClosed()) {
            try {
                ds.close();
            } catch (Exception e) {
                log.debug("[{}] Błąd podczas zamykania puli HikariCP: {}", db.name(), e.getMessage());
            }
        }
    }

    @Override
    public void run() {
        try {
            if (db.jitterOffsetSec() > 0) {
                sleepInterruptible(db.jitterOffsetSec() * 1000L);
            }

            log.info("[{}] Start pollera (interval={}s, jitter={}s, commitLag={}s, fetchSize={}, env={})",
                    db.name(), db.pollIntervalSec(), db.jitterOffsetSec(), db.commitLagSeconds(), db.fetchSize(), db.env());

            while (running.get()) {
                if (halted.get()) {
                    upState.set(0);
                    stateLabel.set("HALTED");
                    sleepInterruptible(5000L);
                    continue;
                }

                long waitMs = db.pollIntervalSec() * 1000L;
                if (bufferStore.isBackpressured()) {
                    stateLabel.set("BACKPRESSURED");
                    waitMs = 2000L;
                } else {
                    try {
                        int fetched = pollOnce();
                        if (!halted.get()) {
                            upState.set(1);
                            consecutiveErrors.set(0);
                            lastError.set(null);
                            stateLabel.set("HEALTHY");
                            if (fetched >= db.maxRowsPerPoll()) {
                                waitMs = 250L;
                            }
                        }
                    } catch (BufferWriteException bufEx) {
                        // Błąd lokalnego bufora WAL — nie klasyfikuj go jako błąd Oracle!
                        int errs = consecutiveErrors.incrementAndGet();
                        lastError.set("BUFFER: " + conciseMessage(bufEx));
                        stateLabel.set("BUFFER_ERROR");
                        metrics.counter("poller_db_errors_total",
                                "db", db.name(),
                                "env", db.env(),
                                "category", "buffer"
                        ).increment();
                        waitMs = Math.min(30000L, 2000L * Math.min(errs, 15));
                        log.error("[{}] Błąd zapisu do lokalnego bufora WAL (ponowienie za {}s): {}",
                                db.name(), waitMs / 1000, conciseMessage(bufEx));
                    } catch (Exception ex) {
                        upState.set(0);
                        int errs = consecutiveErrors.incrementAndGet();
                        OracleErrorClassifier.Category cat = OracleErrorClassifier.classify(ex);
                        lastError.set(cat + ": " + conciseMessage(ex));
                        metrics.counter("poller_db_errors_total",
                                "db", db.name(),
                                "env", db.env(),
                                "category", cat.name().toLowerCase()
                        ).increment();

                        waitMs = computeBackoffMs(cat, errs);
                        stateLabel.set(cat == OracleErrorClassifier.Category.AUTH ? "AUTH_PAUSED" : "DEGRADED");

                        if (cat == OracleErrorClassifier.Category.AUTH) {
                            // Pkt 4: zamknij HikariCP, aby wątek housekeepera NIE ponawiał logowania i nie zablokował konta!
                            closeDataSource();
                            log.error("[{}] BŁĄD AUTORYZACJI ({}) — zamykam pulę HikariCP i pauzuję poller na {}s, aby uniknąć blokady konta! {}",
                                    db.name(), cat, waitMs / 1000, conciseMessage(ex));
                        } else if (errs == 1 || errs % 5 == 0) {
                            log.warn("[{}] Błąd odczytu Oracle (próba #{}, {}, ponowienie za {}s): {}",
                                    db.name(), errs, cat, waitMs / 1000, conciseMessage(ex));
                        }
                    }
                }

                nextPollAt.set(Instant.now().plusMillis(waitMs));
                sleepInterruptible(waitMs);
            }
        } catch (Throwable fatal) {
            upState.set(0);
            stateLabel.set("FATAL_ERROR");
            lastError.set("FATAL: " + conciseMessage(fatal));
            log.error("[{}] Krytyczny, nieobsłużony błąd w workerze Oracle", db.name(), fatal);
        } finally {
            closeDataSource();
            log.info("[{}] Poller zatrzymany czysto (łącznie pobrano {} zdarzeń).", db.name(), totalFetched.get());
        }
    }

    private int pollOnce() throws Exception {
        Timer.Sample sample = Timer.start(metrics);
        try {
            HikariDataSource ds = ensureDataSource();
            long epoch = bufferStore.getEpoch(db.name());
            long lastFetchedId = bufferStore.getFetchedId(db.name());

            int totalRowsInCycle = 0;
            boolean stoppedOnYoungRow = false;

            try (Connection conn = ds.getConnection();
                 PreparedStatement ps = conn.prepareStatement(POLL_SQL)) {
                ps.setFetchSize(db.fetchSize());
                ps.setQueryTimeout(db.queryTimeoutSec());
                if ("AUTO".equalsIgnoreCase(db.dbTimezone())) {
                    ps.setNull(1, Types.VARCHAR);
                } else {
                    ps.setString(1, db.dbTimezone());
                }
                ps.setInt(2, db.commitLagSeconds());
                ps.setLong(3, lastFetchedId);
                ps.setInt(4, db.maxRowsPerPoll());

                long latestRowAgeSec = 0L;
                try (ResultSet rs = ps.executeQuery()) {
                    BatchBuilder batch = new BatchBuilder();
                    while (rs.next()) {
                        // Pkt 5: zatrzymaj kursor na pierwszym wierszu młodszym niż commitLagSeconds
                        // (nie przesuwaj fetchedId ponad wiersz niespełniający warunku lag!)
                        int isMature = rs.getInt(9);
                        long rowAgeSec = Math.max(0L, rs.getLong(10));
                        if (isMature == 0) {
                            stoppedOnYoungRow = true;
                            if (totalRowsInCycle == 0) {
                                latestRowAgeSec = rowAgeSec;
                            }
                            break;
                        }

                        long id = rs.getLong(1);
                        String ldateIso = rs.getString(2);
                        long lhsecs = rs.getLong(3);
                        int llevel = rs.getInt(4);
                        String llevelCode = rs.getString(5);
                        String lsection = rs.getString(6);
                        String ltexte = rs.getString(7);
                        String luser = rs.getString(8);

                        batch.addRow(id, ldateIso, lhsecs, llevel, llevelCode, lsection, ltexte, luser);
                        latestRowAgeSec = rowAgeSec;
                        totalRowsInCycle++;

                        if (batch.count >= vectorCfg.maxBatchEvents
                                || batch.uncompressedBytes() >= vectorCfg.maxBatchBytes) {
                            flushBatch(batch, epoch);
                            batch = new BatchBuilder();
                        }
                    }
                    if (batch.count > 0) {
                        flushBatch(batch, epoch);
                    }
                }
                lagSeconds.set(latestRowAgeSec);

                // Sprawdź ewentualny TRUNCATE / reset sekwencji tylko gdy brak jakichkolwiek wierszy > lastFetchedId
                if (totalRowsInCycle == 0 && !stoppedOnYoungRow && lastFetchedId > 0) {
                    checkSequenceReset(conn, lastFetchedId);
                }
            }
            return totalRowsInCycle;
        } finally {
            sample.stop(pollTimer);
        }
    }

    private void checkSequenceReset(Connection conn, long lastFetchedId) {
        try (PreparedStatement ps = conn.prepareStatement("SELECT NVL(MAX(ID), 0) FROM LOG4PLSQL.TLOG")) {
            ps.setQueryTimeout(5);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    long maxId = rs.getLong(1);
                    if (maxId > 0 && maxId < lastFetchedId) {
                        metrics.counter("poller_sequence_resets_total", "db", db.name(), "env", db.env()).increment();
                        log.warn("[{}] Wykryto reset sekwencji / TRUNCATE w TLOG (MAX(ID)={} < fetchedId={}). Polityka: {}",
                                db.name(), maxId, lastFetchedId, db.onSequenceReset());
                        if ("warn_and_reset".equalsIgnoreCase(db.onSequenceReset())) {
                            bufferStore.resetCheckpoint(db.name(), 0L);
                            log.warn("[{}] Zresetowano checkpoint do 0 (nowa epoka={})", db.name(), bufferStore.getEpoch(db.name()));
                        } else {
                            // Pkt 15: warn_and_halt naprawdę zatrzymuje poller tej bazy w stanie HALTED!
                            halted.set(true);
                            upState.set(0);
                            stateLabel.set("HALTED");
                            lastError.set("HALTED: sequence reset detected (MAX(ID)=" + maxId + " < fetchedId=" + lastFetchedId + ")");
                            closeDataSource();
                        }
                    }
                }
            }
        } catch (Exception ex) {
            log.warn("[{}] Nie udało się sprawdzić MAX(ID) w checkSequenceReset: {}", db.name(), conciseMessage(ex));
        }
    }

    private void flushBatch(BatchBuilder batch, long epoch) throws BufferWriteException {
        try {
            byte[] gz = batch.finishGzip();
            bufferStore.enqueue(db.name(), db.env(), db.tier(), epoch, batch.minId, batch.maxId, batch.count, gz);
            fetchedCounter.increment(batch.count);
            totalFetched.addAndGet(batch.count);
        } catch (IOException ioEx) {
            throw new BufferWriteException(ioEx);
        }
    }

    private long computeBackoffMs(OracleErrorClassifier.Category cat, int attempts) {
        if (cat == OracleErrorClassifier.Category.AUTH) {
            return db.authBackoffSec() * 1000L;
        }
        if (cat == OracleErrorClassifier.Category.SCHEMA) {
            return db.schemaBackoffSec() * 1000L;
        }
        double exp = db.transientInitialBackoffSec() * Math.pow(2.0, Math.min(attempts - 1, 6));
        long capped = Math.min((long) exp, db.transientMaxBackoffSec());
        double jitter = 0.8 + ThreadLocalRandom.current().nextDouble(0.4);
        return Math.max(1000L, (long) (capped * 1000L * jitter));
    }

    private void sleepInterruptible(long millis) {
        long deadlineNanos = System.nanoTime() + millis * 1_000_000L;
        while (running.get()) {
            long remMs = (deadlineNanos - System.nanoTime()) / 1_000_000L;
            if (remMs <= 0) {
                return;
            }
            try {
                Thread.sleep(Math.min(remMs, 500L));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private static String conciseMessage(Throwable t) {
        Throwable root = t;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        String m = root.getMessage();
        String cleaned = m != null ? m.replace('\n', ' ').replace('\r', ' ').trim() : root.getClass().getSimpleName();
        return cleaned.length() > 200 ? cleaned.substring(0, 200) + "...(truncated)" : cleaned;
    }

    public void stop() {
        running.set(false);
    }

    public void clearHalt() {
        if (halted.compareAndSet(true, false)) {
            stateLabel.set("RESUMING");
            lastError.set(null);
            log.info("[{}] Wznowiono poller po ręcznym resecie checkpointu.", db.name());
        }
    }

    public Map<String, Object> statusSnapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("name", db.name());
        m.put("env", db.env());
        m.put("tier", db.tier());
        m.put("state", stateLabel.get());
        m.put("up", upState.get() == 1);
        m.put("lag_seconds", lagSeconds.get());
        m.put("epoch", bufferStore.getEpoch(db.name()));
        m.put("fetched_id", bufferStore.getFetchedId(db.name()));
        m.put("acked_id", bufferStore.getAckedId(db.name()));
        m.put("total_fetched", totalFetched.get());
        m.put("consecutive_errors", consecutiveErrors.get());
        m.put("last_error", lastError.get());
        m.put("next_poll_at", nextPollAt.get().toString());
        return m;
    }

    @Override
    public void close() {
        running.set(false);
        closeDataSource();
        // Pkt 8: usuń gauge z Micrometer, aby po reloadzie/usunięciu bazy nie zostawały martwe serie
        metrics.remove(upGauge);
        metrics.remove(lagGauge);
    }

    private static final class CountingOutputStream extends FilterOutputStream {
        private long count = 0;

        CountingOutputStream(OutputStream out) {
            super(out);
        }

        @Override
        public void write(int b) throws IOException {
            out.write(b);
            count++;
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            out.write(b, off, len);
            count += len;
        }

        long bytesWritten() {
            return count;
        }
    }

    private final class BatchBuilder {
        private final ByteArrayOutputStream baos = new ByteArrayOutputStream(16 * 1024);
        private final GZIPOutputStream gzos;
        private final CountingOutputStream counting;
        private final JsonGenerator gen;
        private int count = 0;
        private long minId = Long.MAX_VALUE;
        private long maxId = 0;

        BatchBuilder() throws IOException {
            this.gzos = new GZIPOutputStream(baos);
            this.counting = new CountingOutputStream(gzos);
            this.gen = JSON_FACTORY.createGenerator(counting);
            this.gen.writeStartArray();
        }

        void addRow(long id, String ldateIso, long lhsecs, int llevel, String llevelCode,
                    String lsection, String ltexte, String luser) throws IOException {
            gen.writeStartObject();
            gen.writeNumberField("id", id);
            gen.writeStringField("ldate_iso", ldateIso != null ? ldateIso : "");
            gen.writeNumberField("lhsecs", lhsecs);
            gen.writeNumberField("llevel", llevel);
            if (llevelCode != null) {
                gen.writeStringField("llevel_code", llevelCode);
            }
            gen.writeStringField("lsection", lsection != null ? lsection : "");
            gen.writeStringField("ltexte", ltexte != null ? ltexte : "");
            gen.writeStringField("luser", luser != null ? luser : "UNKNOWN");
            gen.writeStringField("source_db", db.name());
            gen.writeStringField("source_env", db.env());
            gen.writeStringField("source_tier", db.tier());
            gen.writeStringField("collector_instance", collectorInstance);
            gen.writeStringField("source_system", "oracle-free-23");
            gen.writeStringField("source_table", "LOG4PLSQL.TLOG");
            gen.writeStringField("ingested_by", "java21-poller");
            gen.writeEndObject();

            count++;
            if (id < minId) minId = id;
            if (id > maxId) maxId = id;
        }

        long uncompressedBytes() throws IOException {
            gen.flush();
            return counting.bytesWritten();
        }

        byte[] finishGzip() throws IOException {
            gen.writeEndArray();
            gen.close();
            gzos.close();
            return baos.toByteArray();
        }
    }
}

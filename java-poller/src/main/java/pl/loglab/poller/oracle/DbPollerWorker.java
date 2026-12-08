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
import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPOutputStream;

/**
 * Dedykowany Virtual Thread odpytujący pojedynczą bazę Oracle (PDB).
 * - Własna mini-pula HikariCP z twardymi timeoutami (CONNECT_TIMEOUT, ReadTimeout, queryTimeout),
 * - Kursor bez OFFSET + FETCH FIRST N ROWS ONLY + bufor na opóźnione COMMIT-y,
 * - Strumieniowa serializacja JSON prosto do GZIPOutputStream,
 * - Exponential backoff per baza + natychmiastowa pauza przy ORA-01017 (ochrona przed blokadą konta).
 */
public class DbPollerWorker implements Runnable, AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(DbPollerWorker.class);
    private static final JsonFactory JSON_FACTORY = new JsonFactory();

    private final PollerConfig.ResolvedDbConfig db;
    private final PollerConfig.VectorConfig vectorCfg;
    private final String collectorInstance;
    private final BufferStore bufferStore;
    private final MeterRegistry metrics;

    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicInteger upState = new AtomicInteger(0);
    private final AtomicInteger consecutiveErrors = new AtomicInteger(0);
    private final AtomicLong totalFetched = new AtomicLong(0);
    private final AtomicReference<String> stateLabel = new AtomicReference<>("STARTING");
    private final AtomicReference<String> lastError = new AtomicReference<>(null);
    private final AtomicReference<Instant> nextPollAt = new AtomicReference<>(Instant.now());

    private final Counter fetchedCounter;
    private final Timer pollTimer;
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
                .register(metrics);
        Gauge.builder("poller_db_up", upState, AtomicInteger::get)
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
        hc.setConnectionTimeout(db.connectTimeoutMs());
        hc.setValidationTimeout(Math.min(5000, db.connectTimeoutMs()));
        hc.setConnectionTestQuery("SELECT 1 FROM DUAL");
        hc.setInitializationFailTimeout(-1); // Pozwól wystartować nawet gdy dana PDB jest chwilowo wyłączona!
        hc.addDataSourceProperty("oracle.net.CONNECT_TIMEOUT", String.valueOf(db.connectTimeoutMs()));
        hc.addDataSourceProperty("oracle.jdbc.ReadTimeout", String.valueOf(db.readTimeoutMs()));
        dataSource = new HikariDataSource(hc);
        return dataSource;
    }

    @Override
    public void run() {
        // Początkowy jitter z konfiguracji
        if (db.jitterOffsetSec() > 0) {
            sleepInterruptible(db.jitterOffsetSec() * 1000L);
        }

        log.info("[{}] Start pollera (interval={}s, jitter={}s, commitLag={}s, env={})",
                db.name(), db.pollIntervalSec(), db.jitterOffsetSec(), db.commitLagSeconds(), db.env());

        while (running.get()) {
            long waitMs = db.pollIntervalSec() * 1000L;
            if (bufferStore.isBackpressured()) {
                stateLabel.set("BACKPRESSURED");
                waitMs = 2000L;
            } else {
                try {
                    int fetched = pollOnce();
                    upState.set(1);
                    consecutiveErrors.set(0);
                    lastError.set(null);
                    stateLabel.set("HEALTHY");
                    // Jeśli odebraliśmy pełny limit paczki (nadrabianie zaległości), nie czekaj pełnego interwału
                    if (fetched >= db.maxRowsPerPoll()) {
                        waitMs = 250L;
                    }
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
                        log.error("[{}] BŁĄD AUTORYZACJI ({}) — pauzuję poller na {}s, aby uniknąć blokady konta! {}",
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

        close();
        log.info("[{}] Poller zatrzymany czysto (łącznie pobrano {} zdarzeń).", db.name(), totalFetched.get());
    }

    private int pollOnce() throws Exception {
        Timer.Sample sample = Timer.start(metrics);
        try {
            HikariDataSource ds = ensureDataSource();
            long lastFetchedId = bufferStore.getFetchedId(db.name());

            String sql = "SELECT "
                    + "t.id, "
                    + "TO_CHAR(t.ldate, 'YYYY-MM-DD HH24:MI:SS') AS ldate_iso, "
                    + "t.lhsecs, "
                    + "t.llevel, "
                    + "lv.lcode AS llevel_code, "
                    + "t.lsection, "
                    + "t.ltexte, "
                    + "t.luser "
                    + "FROM LOG4PLSQL.TLOG t "
                    + "LEFT JOIN LOG4PLSQL.TLOGLEVEL lv ON lv.llevel = t.llevel "
                    + "WHERE t.id > ? "
                    + "  AND t.ldate < SYSDATE - INTERVAL '" + db.commitLagSeconds() + "' SECOND "
                    + "ORDER BY t.id ASC "
                    + "FETCH FIRST ? ROWS ONLY";

            int totalRowsInCycle = 0;
            try (Connection conn = ds.getConnection();
                 PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setFetchSize(db.fetchSize());
                ps.setQueryTimeout(db.queryTimeoutSec());
                ps.setLong(1, lastFetchedId);
                ps.setInt(2, db.maxRowsPerPoll());

                try (ResultSet rs = ps.executeQuery()) {
                    BatchBuilder batch = new BatchBuilder();
                    while (rs.next()) {
                        long id = rs.getLong(1);
                        String ldateIso = rs.getString(2);
                        long lhsecs = rs.getLong(3);
                        int llevel = rs.getInt(4);
                        String llevelCode = rs.getString(5);
                        String lsection = rs.getString(6);
                        String ltexte = rs.getString(7);
                        String luser = rs.getString(8);

                        batch.addRow(id, ldateIso, lhsecs, llevel, llevelCode, lsection, ltexte, luser);
                        totalRowsInCycle++;

                        if (batch.count >= vectorCfg.maxBatchEvents || batch.approxBytes() >= vectorCfg.maxBatchBytes) {
                            flushBatch(batch);
                            batch = new BatchBuilder();
                        }
                    }
                    if (batch.count > 0) {
                        flushBatch(batch);
                    }
                }

                // Jeśli brak nowych wierszy, a lastFetchedId > 0 — sprawdź ewentualny TRUNCATE / reset sekwencji
                if (totalRowsInCycle == 0 && lastFetchedId > 0) {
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
                        log.warn("[{}] Wykryto reset sekwencji / TRUNCATE w TLOG (MAX(ID)={} < fetchedId={}). Polityka: {}",
                                db.name(), maxId, lastFetchedId, db.onSequenceReset());
                        if ("warn_and_reset".equalsIgnoreCase(db.onSequenceReset())) {
                            bufferStore.resetCheckpoint(db.name(), 0L);
                        }
                    }
                }
            }
        } catch (Exception ignored) {
            // Nie przerywaj normalnego cyklu przez dodatkową diagnostykę
        }
    }

    private void flushBatch(BatchBuilder batch) throws IOException {
        byte[] gz = batch.finishGzip();
        bufferStore.enqueue(db.name(), db.env(), db.tier(), batch.minId, batch.maxId, batch.count, gz);
        fetchedCounter.increment(batch.count);
        totalFetched.addAndGet(batch.count);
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
        long deadline = System.currentTimeMillis() + millis;
        while (running.get()) {
            long rem = deadline - System.currentTimeMillis();
            if (rem <= 0) {
                return;
            }
            try {
                Thread.sleep(Math.min(rem, 500L));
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
        return m != null ? m.replace('\n', ' ').trim() : root.getClass().getSimpleName();
    }

    public void stop() {
        running.set(false);
    }

    public Map<String, Object> statusSnapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("name", db.name());
        m.put("env", db.env());
        m.put("tier", db.tier());
        m.put("state", stateLabel.get());
        m.put("up", upState.get() == 1);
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
        if (dataSource != null && !dataSource.isClosed()) {
            dataSource.close();
        }
    }

    private final class BatchBuilder {
        private final ByteArrayOutputStream baos = new ByteArrayOutputStream(16 * 1024);
        private final GZIPOutputStream gzos;
        private final JsonGenerator gen;
        private int count = 0;
        private long minId = Long.MAX_VALUE;
        private long maxId = 0;

        BatchBuilder() throws IOException {
            this.gzos = new GZIPOutputStream(baos);
            this.gen = JSON_FACTORY.createGenerator(gzos);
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

        int approxBytes() {
            return baos.size();
        }

        byte[] finishGzip() throws IOException {
            gen.writeEndArray();
            gen.close();
            gzos.close();
            return baos.toByteArray();
        }
    }
}

package pl.loglab.poller.config;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class PollerConfig {
    public String collectorInstance = "java-poller";
    public int httpPort = 8081;
    public VectorConfig vector = new VectorConfig();
    public BufferConfig buffer = new BufferConfig();
    public DbDefaults defaults = new DbDefaults();
    public Map<String, TierConfig> tiers = new HashMap<>();
    public List<DatabaseEntry> databases = new ArrayList<>();

    public static class VectorConfig {
        public List<String> primaryEndpoints = new ArrayList<>(List.of("http://haproxy:8080/oracle/log4plsql"));
        public List<String> fallbackEndpoints = new ArrayList<>();
        public boolean compression = true;
        public int connectTimeoutMs = 5000;
        public int requestTimeoutMs = 30000;
        public int maxBatchEvents = 500;
        public int maxBatchBytes = 2 * 1024 * 1024;
        public int senderConcurrency = 8;
        public int circuitFailureThreshold = 3;
        public int circuitOpenDurationMs = 10000;
        public int retryInitialBackoffMs = 1000;
        public int retryMaxBackoffMs = 30000;
        public int poisonPillMaxAttempts = 3;
    }

    public static class BufferConfig {
        public String dataDir = "/var/lib/poller";
        public long segmentMaxBytes = 16L * 1024 * 1024;
        public long diskMaxMb = 1024;
        public double backpressureHighWatermark = 0.85;
        public double backpressureLowWatermark = 0.70;
        public int ramQueueCapacity = 512;
    }

    public static class DbDefaults {
        public int fetchSize = 1000;
        public int maxRowsPerPoll = 50000;
        public int commitLagSeconds = 2;
        public int connectTimeoutMs = 5000;
        public int readTimeoutMs = 15000;
        public int queryTimeoutSec = 15;
        public String username = "LOGSTASH_RO";
        public String password = "${ORACLE_RO_PASSWORD}";
        public String onSequenceReset = "warn_and_halt"; // warn_and_halt | warn_and_reset
        public int transientInitialBackoffSec = 5;
        public int transientMaxBackoffSec = 60;
        public int authBackoffSec = 900;
        public int schemaBackoffSec = 300;
        public String dbTimezone = "AUTO"; // AUTO (offset SYSTIMESTAMP) lub jawna strefa np. UTC / Europe/Warsaw
    }

    public static class TierConfig {
        public int pollIntervalSec = 5;
        public int poolMaxSize = 1;
        public int poolMinIdle = 0;
    }

    public static class DatabaseEntry {
        public String name;
        public String tier = "tier2";
        public String env = "prod";
        public String host = "oracle";
        public int port = 1521;
        public String serviceName;
        public Integer pollIntervalSec;
        public Integer jitterOffsetSec;
        public Integer poolMaxSize;
        public Integer poolMinIdle;
        public Integer fetchSize;
        public Integer maxRowsPerPoll;
        public Integer commitLagSeconds;
        public String username;
        public String password;
        public String onSequenceReset;
        public String dbTimezone;
    }

    public record ResolvedDbConfig(
            String name,
            String tier,
            String env,
            String host,
            int port,
            String serviceName,
            int pollIntervalSec,
            int jitterOffsetSec,
            int poolMaxSize,
            int poolMinIdle,
            int fetchSize,
            int maxRowsPerPoll,
            int commitLagSeconds,
            int connectTimeoutMs,
            int readTimeoutMs,
            int queryTimeoutSec,
            String username,
            String password,
            String onSequenceReset,
            int transientInitialBackoffSec,
            int transientMaxBackoffSec,
            int authBackoffSec,
            int schemaBackoffSec,
            String dbTimezone
    ) {
        public String jdbcUrl() {
            int connSec = Math.max(1, connectTimeoutMs / 1000);
            return "jdbc:oracle:thin:@(DESCRIPTION="
                    + "(CONNECT_TIMEOUT=" + connSec + ")"
                    + "(TRANSPORT_CONNECT_TIMEOUT=" + connSec + ")"
                    + "(RETRY_COUNT=0)"
                    + "(ADDRESS=(PROTOCOL=TCP)(HOST=" + host + ")(PORT=" + port + "))"
                    + "(CONNECT_DATA=(SERVICE_NAME=" + serviceName + ")))";
        }

        @Override
        public String toString() {
            return "ResolvedDbConfig[name=" + name
                    + ", tier=" + tier
                    + ", env=" + env
                    + ", host=" + host
                    + ", port=" + port
                    + ", serviceName=" + serviceName
                    + ", pollIntervalSec=" + pollIntervalSec
                    + ", jitterOffsetSec=" + jitterOffsetSec
                    + ", username=" + username
                    + ", password=***"
                    + ", onSequenceReset=" + onSequenceReset
                    + ", dbTimezone=" + dbTimezone + "]";
        }
    }
}

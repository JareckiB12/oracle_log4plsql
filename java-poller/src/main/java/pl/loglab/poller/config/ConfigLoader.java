package pl.loglab.poller.config;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class ConfigLoader {
    private static final Pattern ENV_PATTERN = Pattern.compile("\\$\\{([A-Za-z0-9_]+)(?::-(.*?))?\\}");
    private static final Pattern SAFE_DB_NAME = Pattern.compile("^[A-Z0-9_]+$");
    private static final Pattern SAFE_HOST = Pattern.compile("^[A-Za-z0-9._-]+$");
    private static final Pattern SAFE_TIMEZONE = Pattern.compile("^[A-Za-z0-9_/+:-]+$");
    private static final Set<String> VALID_RESET_POLICIES = Set.of("warn_and_halt", "warn_and_reset");

    private static final ObjectMapper YAML_MAPPER = new ObjectMapper(new YAMLFactory())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true);

    public static PollerConfig load(Path configPath) throws IOException {
        String raw = Files.readString(configPath, StandardCharsets.UTF_8);
        PollerConfig cfg = YAML_MAPPER.readValue(raw, PollerConfig.class);
        validate(cfg);
        return cfg;
    }

    public static List<PollerConfig.ResolvedDbConfig> resolveDatabases(PollerConfig cfg, Map<String, String> env) throws IOException {
        List<PollerConfig.ResolvedDbConfig> resolved = new ArrayList<>();
        Set<String> seenNames = new HashSet<>();

        for (int i = 0; i < cfg.databases.size(); i++) {
            PollerConfig.DatabaseEntry db = cfg.databases.get(i);
            if (db.name == null || db.name.isBlank()) {
                throw new IllegalArgumentException("Database entry #" + i + " missing required field 'name'");
            }
            String normName = db.name.trim().toUpperCase();
            if (!SAFE_DB_NAME.matcher(normName).matches()) {
                throw new IllegalArgumentException("Invalid database name '" + normName + "' (must match ^[A-Z0-9_]+$)");
            }
            if (!seenNames.add(normName)) {
                throw new IllegalArgumentException("Duplicate database name in config: " + normName);
            }

            String tierName = db.tier != null ? db.tier.trim() : "tier2";
            PollerConfig.TierConfig tier;
            if (!cfg.tiers.isEmpty()) {
                tier = cfg.tiers.get(tierName);
                if (tier == null) {
                    throw new IllegalArgumentException("Unknown tier '" + tierName + "' for database " + normName
                            + " (defined tiers: " + cfg.tiers.keySet() + ")");
                }
            } else {
                tier = new PollerConfig.TierConfig();
            }

            PollerConfig.DbDefaults def = cfg.defaults;

            String host = db.host != null ? db.host.trim() : "oracle";
            if (!SAFE_HOST.matcher(host).matches()) {
                throw new IllegalArgumentException("Invalid host '" + host + "' for database " + normName);
            }
            if (db.port < 1 || db.port > 65535) {
                throw new IllegalArgumentException("Invalid port for " + normName + ": " + db.port);
            }

            String svc = (db.serviceName != null && !db.serviceName.isBlank()) ? db.serviceName.trim() : normName;
            if (!SAFE_HOST.matcher(svc).matches()) {
                throw new IllegalArgumentException("Invalid serviceName '" + svc + "' for database " + normName);
            }

            int pollSec = db.pollIntervalSec != null ? db.pollIntervalSec : tier.pollIntervalSec;
            if (pollSec < 1) {
                throw new IllegalArgumentException("Invalid pollIntervalSec for " + normName + ": " + pollSec);
            }
            // Deterministyczny jitter niezależny od kolejności wpisów w pliku konfiguracyjnym
            int jitter = db.jitterOffsetSec != null ? db.jitterOffsetSec : Math.floorMod(normName.hashCode(), pollSec);
            if (jitter < 0) {
                throw new IllegalArgumentException("Invalid jitterOffsetSec for " + normName + ": " + jitter);
            }

            int fetchSize = db.fetchSize != null ? db.fetchSize : def.fetchSize;
            int maxRows = db.maxRowsPerPoll != null ? db.maxRowsPerPoll : def.maxRowsPerPoll;
            int commitLag = db.commitLagSeconds != null ? db.commitLagSeconds : def.commitLagSeconds;
            if (fetchSize < 1 || maxRows < 1 || commitLag < 0) {
                throw new IllegalArgumentException("Invalid fetchSize/maxRowsPerPoll/commitLagSeconds for " + normName);
            }

            String resetPolicy = (db.onSequenceReset != null ? db.onSequenceReset : def.onSequenceReset).trim().toLowerCase();
            if (!VALID_RESET_POLICIES.contains(resetPolicy)) {
                throw new IllegalArgumentException("Invalid onSequenceReset '" + resetPolicy + "' for " + normName
                        + " (allowed: " + VALID_RESET_POLICIES + ")");
            }

            String dbTimezone = (db.dbTimezone != null && !db.dbTimezone.isBlank())
                    ? db.dbTimezone.trim()
                    : (def.dbTimezone != null && !def.dbTimezone.isBlank() ? def.dbTimezone.trim() : "AUTO");
            if (!SAFE_TIMEZONE.matcher(dbTimezone).matches()) {
                throw new IllegalArgumentException("Invalid dbTimezone '" + dbTimezone + "' for " + normName);
            }

            String rawUser = db.username != null ? db.username : def.username;
            String rawPass = db.password != null ? db.password : def.password;
            String user = resolveSecret(rawUser, env);
            String pass = resolveSecret(rawPass, env);
            if (user.isBlank() || pass.isBlank()) {
                throw new IllegalArgumentException("Empty username or password for database " + normName);
            }

            resolved.add(new PollerConfig.ResolvedDbConfig(
                    normName,
                    tierName,
                    db.env != null ? db.env.trim().toLowerCase() : "prod",
                    host,
                    db.port,
                    svc,
                    pollSec,
                    jitter,
                    db.poolMaxSize != null ? db.poolMaxSize : tier.poolMaxSize,
                    db.poolMinIdle != null ? db.poolMinIdle : tier.poolMinIdle,
                    fetchSize,
                    maxRows,
                    commitLag,
                    def.connectTimeoutMs,
                    def.readTimeoutMs,
                    def.queryTimeoutSec,
                    user,
                    pass,
                    resetPolicy,
                    def.transientInitialBackoffSec,
                    def.transientMaxBackoffSec,
                    def.authBackoffSec,
                    def.schemaBackoffSec,
                    dbTimezone
            ));
        }
        return resolved;
    }

    public static String resolveSecret(String value, Map<String, String> env) throws IOException {
        if (value == null) {
            return "";
        }
        String trimmed = value.trim();
        if (trimmed.startsWith("file:")) {
            Path p = Path.of(trimmed.substring("file:".length()));
            return Files.readString(p, StandardCharsets.UTF_8).trim();
        }
        Matcher m = ENV_PATTERN.matcher(trimmed);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            String varName = m.group(1);
            String defaultVal = m.group(2);
            String envVal = env.get(varName);
            if (envVal == null && defaultVal == null) {
                throw new IllegalArgumentException("Missing required environment variable: ${" + varName + "}");
            }
            String replacement = envVal != null ? envVal : defaultVal;
            m.appendReplacement(sb, Matcher.quoteReplacement(replacement));
        }
        m.appendTail(sb);
        return sb.toString();
    }

    private static void validate(PollerConfig cfg) {
        if (cfg.httpPort < 1 || cfg.httpPort > 65535) {
            throw new IllegalArgumentException("httpPort must be in range 1..65535");
        }
        if (cfg.vector.primaryEndpoints == null || cfg.vector.primaryEndpoints.isEmpty()) {
            throw new IllegalArgumentException("vector.primaryEndpoints must contain at least one endpoint");
        }
        if (cfg.vector.maxBatchEvents < 1 || cfg.vector.maxBatchBytes < 1024 || cfg.vector.senderConcurrency < 1) {
            throw new IllegalArgumentException("vector.maxBatchEvents, maxBatchBytes (>=1024) and senderConcurrency must be positive");
        }
        if (cfg.buffer.backpressureLowWatermark <= 0.0 || cfg.buffer.backpressureHighWatermark > 1.0
                || cfg.buffer.backpressureLowWatermark >= cfg.buffer.backpressureHighWatermark) {
            throw new IllegalArgumentException("buffer watermarks must satisfy 0 < lowWatermark < highWatermark <= 1.0");
        }
        if (cfg.buffer.diskMaxMb < 1 || cfg.buffer.ramQueueCapacity < 1) {
            throw new IllegalArgumentException("buffer.diskMaxMb and ramQueueCapacity must be >= 1");
        }
        if (cfg.databases == null || cfg.databases.isEmpty()) {
            throw new IllegalArgumentException("At least one database must be configured");
        }
    }
}

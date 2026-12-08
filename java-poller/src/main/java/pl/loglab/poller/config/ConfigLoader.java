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
    private static final ObjectMapper YAML_MAPPER = new ObjectMapper(new YAMLFactory())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    public static PollerConfig load(Path configPath) throws IOException {
        return load(configPath, System.getenv());
    }

    public static PollerConfig load(Path configPath, Map<String, String> env) throws IOException {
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
            if (!seenNames.add(normName)) {
                throw new IllegalArgumentException("Duplicate database name in config: " + normName);
            }

            PollerConfig.TierConfig tier = cfg.tiers.getOrDefault(db.tier, new PollerConfig.TierConfig());
            PollerConfig.DbDefaults def = cfg.defaults;

            int pollSec = db.pollIntervalSec != null ? db.pollIntervalSec : tier.pollIntervalSec;
            if (pollSec < 1) {
                throw new IllegalArgumentException("Invalid pollIntervalSec for " + normName + ": " + pollSec);
            }
            int jitter = db.jitterOffsetSec != null ? db.jitterOffsetSec : (i % pollSec);

            String rawUser = db.username != null ? db.username : def.username;
            String rawPass = db.password != null ? db.password : def.password;
            String user = resolveSecret(rawUser, env);
            String pass = resolveSecret(rawPass, env);

            String svc = (db.serviceName != null && !db.serviceName.isBlank()) ? db.serviceName : normName;

            resolved.add(new PollerConfig.ResolvedDbConfig(
                    normName,
                    db.tier != null ? db.tier : "tier2",
                    db.env != null ? db.env.toLowerCase() : "prod",
                    db.host != null ? db.host : "oracle",
                    db.port > 0 ? db.port : 1521,
                    svc,
                    pollSec,
                    jitter,
                    db.poolMaxSize != null ? db.poolMaxSize : tier.poolMaxSize,
                    db.poolMinIdle != null ? db.poolMinIdle : tier.poolMinIdle,
                    db.fetchSize != null ? db.fetchSize : def.fetchSize,
                    db.maxRowsPerPoll != null ? db.maxRowsPerPoll : def.maxRowsPerPoll,
                    db.commitLagSeconds != null ? db.commitLagSeconds : def.commitLagSeconds,
                    def.connectTimeoutMs,
                    def.readTimeoutMs,
                    def.queryTimeoutSec,
                    user,
                    pass,
                    db.onSequenceReset != null ? db.onSequenceReset : def.onSequenceReset,
                    def.transientInitialBackoffSec,
                    def.transientMaxBackoffSec,
                    def.authBackoffSec,
                    def.schemaBackoffSec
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
            String replacement = envVal != null ? envVal : (defaultVal != null ? defaultVal : "");
            m.appendReplacement(sb, Matcher.quoteReplacement(replacement));
        }
        m.appendTail(sb);
        return sb.toString();
    }

    private static void validate(PollerConfig cfg) {
        if (cfg.vector.primaryEndpoints == null || cfg.vector.primaryEndpoints.isEmpty()) {
            throw new IllegalArgumentException("vector.primaryEndpoints must contain at least one endpoint");
        }
        if (cfg.buffer.backpressureLowWatermark >= cfg.buffer.backpressureHighWatermark) {
            throw new IllegalArgumentException("buffer.backpressureLowWatermark must be < backpressureHighWatermark");
        }
        if (cfg.buffer.diskMaxMb < 1) {
            throw new IllegalArgumentException("buffer.diskMaxMb must be >= 1");
        }
        if (cfg.databases == null || cfg.databases.isEmpty()) {
            throw new IllegalArgumentException("At least one database must be configured");
        }
    }
}

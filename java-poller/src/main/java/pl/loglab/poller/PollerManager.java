package pl.loglab.poller;

import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pl.loglab.poller.buffer.BufferStore;
import pl.loglab.poller.config.ConfigLoader;
import pl.loglab.poller.config.PollerConfig;
import pl.loglab.poller.oracle.DbPollerWorker;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Zarządza cyklem życia wszystkich DbPollerWorker (1 Virtual Thread / baza)
 * oraz wspiera hot-reload konfiguracji bez przerywania pracy niezmienionych baz.
 */
public class PollerManager implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(PollerManager.class);

    private final Path configPath;
    private final BufferStore bufferStore;
    private final MeterRegistry metrics;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final ConcurrentHashMap<String, DbPollerWorker> workers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, PollerConfig.ResolvedDbConfig> activeConfigs = new ConcurrentHashMap<>();

    private volatile PollerConfig currentConfig;

    public PollerManager(Path configPath, PollerConfig initialConfig, BufferStore bufferStore, MeterRegistry metrics) {
        this.configPath = configPath;
        this.currentConfig = initialConfig;
        this.bufferStore = bufferStore;
        this.metrics = metrics;
    }

    public synchronized void start() throws IOException {
        applyDatabases(currentConfig);
    }

    public synchronized Map<String, Object> reload() throws IOException {
        log.info("Hot-reload konfiguracji z {}", configPath);
        PollerConfig newCfg = ConfigLoader.load(configPath);
        int added = 0;
        int updated = 0;
        int removed = 0;

        List<PollerConfig.ResolvedDbConfig> resolved = ConfigLoader.resolveDatabases(newCfg, System.getenv());
        Set<String> desired = new HashSet<>();

        for (PollerConfig.ResolvedDbConfig dbCfg : resolved) {
            desired.add(dbCfg.name());
            PollerConfig.ResolvedDbConfig prev = activeConfigs.get(dbCfg.name());
            if (prev == null) {
                startWorker(newCfg, dbCfg);
                added++;
            } else if (!prev.equals(dbCfg)) {
                stopWorker(dbCfg.name());
                startWorker(newCfg, dbCfg);
                updated++;
            }
        }

        for (String existing : new ArrayList<>(workers.keySet())) {
            if (!desired.contains(existing)) {
                stopWorker(existing);
                removed++;
            }
        }

        currentConfig = newCfg;
        log.info("Hot-reload zakończony: +{} dodane, ~{} zmienione, -{} usunięte", added, updated, removed);
        return Map.of("status", "reloaded", "added", added, "updated", updated, "removed", removed);
    }

    private void applyDatabases(PollerConfig cfg) throws IOException {
        List<PollerConfig.ResolvedDbConfig> resolved = ConfigLoader.resolveDatabases(cfg, System.getenv());
        for (PollerConfig.ResolvedDbConfig dbCfg : resolved) {
            startWorker(cfg, dbCfg);
        }
        log.info("Uruchomiono {} pollerów Oracle (Virtual Threads)", resolved.size());
    }

    private void startWorker(PollerConfig cfg, PollerConfig.ResolvedDbConfig dbCfg) {
        DbPollerWorker worker = new DbPollerWorker(dbCfg, cfg.vector, cfg.collectorInstance, bufferStore, metrics);
        workers.put(dbCfg.name(), worker);
        activeConfigs.put(dbCfg.name(), dbCfg);
        executor.submit(worker);
    }

    private void stopWorker(String dbName) {
        DbPollerWorker w = workers.remove(dbName);
        activeConfigs.remove(dbName);
        if (w != null) {
            w.stop();
        }
    }

    public List<Map<String, Object>> statusSnapshots() {
        return workers.values().stream()
                .map(DbPollerWorker::statusSnapshot)
                .sorted((a, b) -> String.valueOf(a.get("name")).compareTo(String.valueOf(b.get("name"))))
                .toList();
    }

    @Override
    public void close() {
        workers.values().forEach(DbPollerWorker::stop);
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
        workers.values().forEach(DbPollerWorker::close);
        workers.clear();
    }
}

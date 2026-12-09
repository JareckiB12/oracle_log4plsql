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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Zarządza cyklem życia wszystkich DbPollerWorker (1 Virtual Thread / baza).
 *
 * Wdrożone poprawki z review (Etap 2):
 * - przy hot-reloadzie czeka na zakończenie starego workera (Future.get z timeoutem) przed startem nowego (pkt 7),
 * - czyści metryki zatrzymywanych/usuwanych workerów (pkt 8),
 * - raportuje w odpowiedzi /admin/reload, jeśli zmieniono sekcje wymagające restartu (vector, buffer, httpPort).
 */
public class PollerManager implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(PollerManager.class);

    private final Path configPath;
    private final BufferStore bufferStore;
    private final MeterRegistry metrics;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final ConcurrentHashMap<String, DbPollerWorker> workers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Future<?>> workerFutures = new ConcurrentHashMap<>();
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
        List<PollerConfig.ResolvedDbConfig> resolved = ConfigLoader.resolveDatabases(newCfg, System.getenv());

        List<String> restartRequiredNotes = detectNonReloadableChanges(currentConfig, newCfg);

        int added = 0;
        int updated = 0;
        int removed = 0;
        Set<String> desired = new HashSet<>();

        for (PollerConfig.ResolvedDbConfig dbCfg : resolved) {
            desired.add(dbCfg.name());
            PollerConfig.ResolvedDbConfig prev = activeConfigs.get(dbCfg.name());
            if (prev == null) {
                startWorker(newCfg, dbCfg);
                added++;
            } else if (!prev.equals(dbCfg)) {
                stopAndAwaitWorker(dbCfg.name());
                startWorker(newCfg, dbCfg);
                updated++;
            }
        }

        for (String existing : new ArrayList<>(workers.keySet())) {
            if (!desired.contains(existing)) {
                stopAndAwaitWorker(existing);
                removed++;
            }
        }

        currentConfig = newCfg;
        log.info("Hot-reload zakończony: +{} dodane, ~{} zmienione, -{} usunięte", added, updated, removed);

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("status", "reloaded");
        resp.put("added", added);
        resp.put("updated", updated);
        resp.put("removed", removed);
        if (!restartRequiredNotes.isEmpty()) {
            resp.put("restart_required_for", restartRequiredNotes);
        }
        return resp;
    }

    private List<String> detectNonReloadableChanges(PollerConfig oldCfg, PollerConfig newCfg) {
        List<String> notes = new ArrayList<>();
        if (oldCfg.httpPort != newCfg.httpPort) {
            notes.add("httpPort");
        }
        if (!oldCfg.vector.primaryEndpoints.equals(newCfg.vector.primaryEndpoints)
                || !oldCfg.vector.fallbackEndpoints.equals(newCfg.vector.fallbackEndpoints)
                || oldCfg.vector.senderConcurrency != newCfg.vector.senderConcurrency) {
            notes.add("vector");
        }
        if (!oldCfg.buffer.dataDir.equals(newCfg.buffer.dataDir)
                || oldCfg.buffer.diskMaxMb != newCfg.buffer.diskMaxMb
                || oldCfg.buffer.ramQueueCapacity != newCfg.buffer.ramQueueCapacity) {
            notes.add("buffer");
        }
        return notes;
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
        Future<?> future = executor.submit(worker);
        workerFutures.put(dbCfg.name(), future);
    }

    private void stopAndAwaitWorker(String dbName) {
        DbPollerWorker w = workers.remove(dbName);
        Future<?> f = workerFutures.remove(dbName);
        activeConfigs.remove(dbName);
        if (w != null) {
            w.stop();
        }
        if (f != null) {
            try {
                f.get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                log.warn("[{}] Timeout lub przerwanie podczas oczekiwania na zakończenie starego workera — wymuszam cancel", dbName);
                f.cancel(true);
            }
        }
        if (w != null) {
            w.close();
        }
    }

    public List<String> activeDatabaseNames() {
        return workers.keySet().stream().sorted().toList();
    }

    public void clearHalt(String dbName) {
        DbPollerWorker w = workers.get(dbName);
        if (w != null) {
            w.clearHalt();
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
        workerFutures.clear();
        activeConfigs.clear();
    }
}

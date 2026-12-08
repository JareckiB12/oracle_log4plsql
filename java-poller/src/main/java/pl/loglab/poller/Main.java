package pl.loglab.poller;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pl.loglab.poller.buffer.BufferStore;
import pl.loglab.poller.buffer.SegmentWalBufferStore;
import pl.loglab.poller.config.ConfigLoader;
import pl.loglab.poller.config.PollerConfig;
import pl.loglab.poller.sender.VectorHttpSender;
import pl.loglab.poller.web.ObservabilityServer;

import java.nio.file.Path;
import java.security.Security;
import java.util.concurrent.CountDownLatch;

public class Main {
    private static final Logger log = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        Security.setProperty("networkaddress.cache.ttl", "10");
        Security.setProperty("networkaddress.cache.negative.ttl", "5");

        String cfgFile = args.length > 0
                ? args[0]
                : System.getenv().getOrDefault("POLLER_CONFIG", "/etc/poller/poller.yaml");
        Path configPath = Path.of(cfgFile);

        ObservabilityServer web = null;
        PollerManager pollerManager = null;
        VectorHttpSender sender = null;
        BufferStore bufferStore = null;

        try {
            log.info("Start oracle-log4plsql-poller (Java {}, Virtual Threads), config={}",
                    Runtime.version(), configPath);

            PollerConfig config = ConfigLoader.load(configPath);
            // Waliduj wszystkie bazy i sekrety ZANIM uruchomimy serwer HTTP / wątki (pkt 16 — brak zombie JVM!)
            ConfigLoader.resolveDatabases(config, System.getenv());

            PrometheusMeterRegistry metrics = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
            new JvmMemoryMetrics().bindTo(metrics);
            new JvmGcMetrics().bindTo(metrics);
            new JvmThreadMetrics().bindTo(metrics);
            new ProcessorMetrics().bindTo(metrics);

            bufferStore = new SegmentWalBufferStore(config.buffer);
            Gauge.builder("poller_buffer_queued_batches", bufferStore, BufferStore::getQueuedBatchCount).register(metrics);
            Gauge.builder("poller_buffer_queued_events", bufferStore, BufferStore::getQueuedEventCount).register(metrics);
            Gauge.builder("poller_buffer_ram_cached_payloads", bufferStore, BufferStore::getRamCachedPayloadCount).register(metrics);
            Gauge.builder("poller_buffer_oldest_batch_age_seconds", bufferStore, BufferStore::getOldestBatchAgeSeconds).register(metrics);
            Gauge.builder("poller_buffer_disk_bytes", bufferStore, BufferStore::getDiskBytes).register(metrics);
            Gauge.builder("poller_buffer_disk_free_bytes", bufferStore, BufferStore::getDiskFreeBytes).register(metrics);
            Gauge.builder("poller_buffer_backpressure_active", bufferStore, b -> b.isBackpressured() ? 1.0 : 0.0).register(metrics);
            Gauge.builder("poller_buffer_dlq_batches", bufferStore, BufferStore::getDlqBatchCount).register(metrics);
            Gauge.builder("poller_buffer_dlq_bytes", bufferStore, BufferStore::getDlqBytes).register(metrics);

            sender = new VectorHttpSender(config.vector, bufferStore, metrics);
            pollerManager = new PollerManager(configPath, config, bufferStore, metrics);
            web = new ObservabilityServer(config.httpPort, metrics, bufferStore, pollerManager, sender);

            final PollerManager pmRef = pollerManager;
            final VectorHttpSender sndRef = sender;
            final BufferStore bufRef = bufferStore;
            final ObservabilityServer webRef = web;
            CountDownLatch shutdownLatch = new CountDownLatch(1);

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Otrzymano SIGTERM — rozpoczynam graceful shutdown...");
                try {
                    pmRef.close();  // 1. Zatrzymaj nowe zapytania do Oracle
                    sndRef.close(); // 2. Dokończ aktywne wysyłki (bez busy-spinu; reszta bezpieczna w WAL)
                    bufRef.close(); // 3. Flush i zamknięcie WAL + checkpointów
                    webRef.close(); // 4. Zamknij serwer HTTP
                } catch (Exception e) {
                    log.error("Błąd podczas zamykania", e);
                } finally {
                    shutdownLatch.countDown();
                }
            }, "shutdown-hook"));

            sender.start();
            pollerManager.start();
            web.start();

            shutdownLatch.await();
            log.info("oracle-log4plsql-poller zakończył działanie czysto.");
        } catch (Throwable ex) {
            log.error("Krytyczny błąd startu oracle-log4plsql-poller — kończę proces", ex);
            if (pollerManager != null) try { pollerManager.close(); } catch (Exception ignored) {}
            if (sender != null) try { sender.close(); } catch (Exception ignored) {}
            if (bufferStore != null) try { bufferStore.close(); } catch (Exception ignored) {}
            if (web != null) try { web.close(); } catch (Exception ignored) {}
            System.exit(1);
        }
    }
}

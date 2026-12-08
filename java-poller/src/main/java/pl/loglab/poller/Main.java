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

    public static void main(String[] args) throws Exception {
        // Krótki TTL DNS w JVM, aby failover DNS/VIP HAProxy działał bez opóźnień
        Security.setProperty("networkaddress.cache.ttl", "10");
        Security.setProperty("networkaddress.cache.negative.ttl", "5");

        String cfgFile = args.length > 0
                ? args[0]
                : System.getenv().getOrDefault("POLLER_CONFIG", "/etc/poller/poller.yaml");
        Path configPath = Path.of(cfgFile);

        log.info("Start oracle-log4plsql-poller (Java {}, Virtual Threads), config={}",
                Runtime.version(), configPath);

        PollerConfig config = ConfigLoader.load(configPath);

        PrometheusMeterRegistry metrics = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        new JvmMemoryMetrics().bindTo(metrics);
        new JvmGcMetrics().bindTo(metrics);
        new JvmThreadMetrics().bindTo(metrics);
        new ProcessorMetrics().bindTo(metrics);

        BufferStore bufferStore = new SegmentWalBufferStore(config.buffer);
        Gauge.builder("poller_buffer_queued_batches", bufferStore, BufferStore::getQueuedBatchCount).register(metrics);
        Gauge.builder("poller_buffer_queued_events", bufferStore, BufferStore::getQueuedEventCount).register(metrics);
        Gauge.builder("poller_buffer_disk_bytes", bufferStore, BufferStore::getDiskBytes).register(metrics);
        Gauge.builder("poller_buffer_backpressure_active", bufferStore, b -> b.isBackpressured() ? 1.0 : 0.0).register(metrics);
        Gauge.builder("poller_buffer_dlq_batches", bufferStore, BufferStore::getDlqBatchCount).register(metrics);

        VectorHttpSender sender = new VectorHttpSender(config.vector, bufferStore, metrics);
        PollerManager pollerManager = new PollerManager(configPath, config, bufferStore, metrics);
        ObservabilityServer web = new ObservabilityServer(config.httpPort, metrics, bufferStore, pollerManager, sender);

        CountDownLatch shutdownLatch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Otrzymano SIGTERM — rozpoczynam graceful shutdown...");
            try {
                pollerManager.close(); // 1. Zatrzymaj nowe zapytania do Oracle
                sender.close();        // 2. Dokończ aktywne wysyłki (do 15s)
                bufferStore.close();   // 3. Flush i zamknięcie WAL + checkpointów
                web.close();           // 4. Zamknij serwer HTTP
            } catch (Exception e) {
                log.error("Błąd podczas zamykania", e);
            } finally {
                shutdownLatch.countDown();
            }
        }, "shutdown-hook"));

        web.start();
        sender.start();
        pollerManager.start();

        shutdownLatch.await();
        log.info("oracle-log4plsql-poller zakończył działanie czysto.");
    }
}

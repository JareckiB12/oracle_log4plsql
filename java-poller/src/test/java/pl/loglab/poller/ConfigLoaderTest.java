package pl.loglab.poller;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pl.loglab.poller.config.ConfigLoader;
import pl.loglab.poller.config.PollerConfig;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ConfigLoaderTest {

    @Test
    void loadsYamlResolvesTiersEnvAndFileSecrets(@TempDir Path tempDir) throws Exception {
        Path secretFile = tempDir.resolve("db_secret.txt");
        Files.writeString(secretFile, "SuperSecretFromFile\n");

        Path cfgFile = tempDir.resolve("poller.yaml");
        Files.writeString(cfgFile, """
                collectorInstance: java-poller-test
                vector:
                  primaryEndpoints:
                    - http://haproxy:8080/oracle/log4plsql
                defaults:
                  username: LOGSTASH_RO
                  password: "${ORACLE_RO_PASSWORD}"
                tiers:
                  tier1:
                    pollIntervalSec: 3
                    poolMaxSize: 2
                databases:
                  - name: PDB_ERP_PROD
                    tier: tier1
                    env: prod
                  - name: PDB_ARCH_UAT
                    tier: tier3
                    env: uat
                    password: "file:%s"
                """.formatted(secretFile));

        PollerConfig cfg = ConfigLoader.load(cfgFile);
        List<PollerConfig.ResolvedDbConfig> dbs = ConfigLoader.resolveDatabases(cfg, Map.of("ORACLE_RO_PASSWORD", "EnvPass123"));

        assertEquals(2, dbs.size());
        assertEquals("PDB_ERP_PROD", dbs.get(0).name());
        assertEquals(3, dbs.get(0).pollIntervalSec());
        assertEquals(2, dbs.get(0).poolMaxSize());
        assertEquals("EnvPass123", dbs.get(0).password());

        assertEquals("PDB_ARCH_UAT", dbs.get(1).name());
        assertEquals("SuperSecretFromFile", dbs.get(1).password());
        assertTrue(dbs.get(0).jdbcUrl().contains("CONNECT_TIMEOUT=5"));
    }
}

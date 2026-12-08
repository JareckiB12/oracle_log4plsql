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
    void loadsYamlResolvesTiersEnvAndFileSecretsAndMasksPasswordInToString(@TempDir Path tempDir) throws Exception {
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
                  tier3:
                    pollIntervalSec: 15
                    poolMaxSize: 1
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
        assertFalse(dbs.get(0).toString().contains("EnvPass123"), "toString() nie może ujawniać hasła!");
        assertTrue(dbs.get(0).toString().contains("password=***"));

        assertEquals("PDB_ARCH_UAT", dbs.get(1).name());
        assertEquals("SuperSecretFromFile", dbs.get(1).password());
        assertTrue(dbs.get(0).jdbcUrl().contains("CONNECT_TIMEOUT=5"));
    }

    @Test
    void rejectsMissingEnvVarUnknownTierAndUnsafeDbName(@TempDir Path tempDir) throws Exception {
        // 1. Brakująca zmienna ${ORACLE_RO_PASSWORD} bez wartości domyślnej -> błąd zamiast pustego hasła
        Path missingEnvCfg = tempDir.resolve("missing_env.yaml");
        Files.writeString(missingEnvCfg, """
                vector:
                  primaryEndpoints: [http://haproxy:8080/oracle/log4plsql]
                tiers:
                  tier1: { pollIntervalSec: 3 }
                databases:
                  - name: PDB_ERP_PROD
                    tier: tier1
                """);
        PollerConfig c1 = ConfigLoader.load(missingEnvCfg);
        assertThrows(IllegalArgumentException.class, () -> ConfigLoader.resolveDatabases(c1, Map.of()));

        // 2. Nieznany tier (literówka) -> błąd
        Path badTierCfg = tempDir.resolve("bad_tier.yaml");
        Files.writeString(badTierCfg, """
                vector:
                  primaryEndpoints: [http://haproxy:8080/oracle/log4plsql]
                tiers:
                  tier1: { pollIntervalSec: 3 }
                databases:
                  - name: PDB_ERP_PROD
                    tier: teir1
                """);
        PollerConfig c2 = ConfigLoader.load(badTierCfg);
        assertThrows(IllegalArgumentException.class, () -> ConfigLoader.resolveDatabases(c2, Map.of("ORACLE_RO_PASSWORD", "x")));

        // 3. Niebezpieczna nazwa bazy (path traversal) -> błąd
        Path badNameCfg = tempDir.resolve("bad_name.yaml");
        Files.writeString(badNameCfg, """
                vector:
                  primaryEndpoints: [http://haproxy:8080/oracle/log4plsql]
                tiers:
                  tier1: { pollIntervalSec: 3 }
                databases:
                  - name: "../ETC_PASSWD"
                    tier: tier1
                """);
        PollerConfig c3 = ConfigLoader.load(badNameCfg);
        assertThrows(IllegalArgumentException.class, () -> ConfigLoader.resolveDatabases(c3, Map.of("ORACLE_RO_PASSWORD", "x")));
    }
}

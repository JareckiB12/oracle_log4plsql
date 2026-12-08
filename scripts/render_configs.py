#!/usr/bin/env python3
"""
Generator konfiguracji Logstash (tier1 + tier2) ORAZ Java 21 Pollera (poller.yaml)
na podstawie centralnego inwentarza inventory/databases.json.

Tryby (--mode):
  both      : 4 bazy -> Logstash (tier1+tier2), 4 bazy -> Java Poller (porównanie 1:1 bez duplikatów)
  logstash  : wszystkie 8 baz -> Logstash (tier1+tier2)
  java      : wszystkie 8 baz -> Java Poller
"""

import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
INVENTORY_PATH = ROOT / "inventory" / "databases.json"
LOGSTASH_OUT = ROOT / "logstash" / "generated"
JAVA_OUT = ROOT / "java-poller" / "config" / "poller.yaml"


def render_jdbc_input(db: dict) -> str:
    name = db["name"]
    pdb = db["pdb"]
    env = db["env"]
    tier = db["tier"]
    collector = db["logstash_instance"]
    schedule = db["schedule"]

    jdbc_url = (
        "jdbc:oracle:thin:@(DESCRIPTION="
        "(CONNECT_TIMEOUT=5)(TRANSPORT_CONNECT_TIMEOUT=5)(RETRY_COUNT=0)"
        "(ADDRESS=(PROTOCOL=TCP)(HOST=oracle)(PORT=1521))"
        f"(CONNECT_DATA=(SERVICE_NAME={pdb})))"
    )

    return f"""  jdbc {{
    id => "jdbc_{name.lower()}"
    jdbc_driver_library => "/usr/share/logstash/vendor/jdbc/ojdbc11.jar"
    jdbc_driver_class => "Java::oracle.jdbc.driver.OracleDriver"
    jdbc_connection_string => "{jdbc_url}"
    jdbc_user => "${{ORACLE_RO_USER}}"
    jdbc_password => "${{ORACLE_RO_PASSWORD}}"

    jdbc_validate_connection => true
    jdbc_validation_timeout => 5
    connection_retry_attempts => 1
    connection_retry_attempts_wait_time => 1

    jdbc_paging_enabled => false
    jdbc_fetch_size => 5000
    jdbc_default_timezone => "UTC"

    schedule => "{schedule}"

    use_column_value => true
    tracking_column => "id"
    tracking_column_type => "numeric"
    last_run_metadata_path => "/usr/share/logstash/state/last_run_{name.lower()}.yml"
    clean_run => false

    lowercase_column_names => true

    statement => "
      SELECT
        t.id,
        TO_CHAR(t.ldate, 'YYYY-MM-DD HH24:MI:SS') AS ldate_iso,
        t.lhsecs,
        t.llevel,
        lv.lcode AS llevel_code,
        t.lsection,
        t.ltexte,
        t.luser,
        '{name}' AS source_db,
        '{env}' AS source_env,
        '{tier}' AS source_tier,
        '{collector}' AS collector_instance
      FROM LOG4PLSQL.TLOG t
      LEFT JOIN LOG4PLSQL.TLOGLEVEL lv ON lv.llevel = t.llevel
      WHERE t.id > :sql_last_value
        AND t.ldate < SYSDATE - INTERVAL '2' SECOND
      ORDER BY t.id ASC
      FETCH FIRST 50000 ROWS ONLY
    "
  }}"""


FILTER_AND_OUTPUT = """filter {
  mutate {
    convert => {
      "id" => "integer"
      "lhsecs" => "integer"
      "llevel" => "integer"
    }
    add_field => {
      "source_system" => "oracle-free-23"
      "source_table" => "LOG4PLSQL.TLOG"
      "ingested_by" => "logstash-jdbc"
    }
    remove_field => ["@version"]
  }
}

output {
  http {
    url => "${VECTOR_URL}"
    http_method => "post"
    format => "json_batch"
    content_type => "application/json"
    http_compression => true
    pool_max => 50
    automatic_retries => 5
    retry_non_idempotent => true
    connect_timeout => 10
    socket_timeout => 30
  }
}
"""


def render_logstash(databases: list[dict]):
    by_instance: dict[str, list[dict]] = {"logstash-tier1": [], "logstash-tier2": []}
    for db in databases:
        by_instance.setdefault(db["logstash_instance"], []).append(db)

    for instance, dbs in by_instance.items():
        short = instance.replace("logstash-", "")
        inst_dir = LOGSTASH_OUT / short
        pipe_dir = inst_dir / "pipeline"
        pipe_dir.mkdir(parents=True, exist_ok=True)
        for old in pipe_dir.glob("*.conf"):
            old.unlink()

        pipelines_entries: list[str] = []
        dedicated = [d for d in dbs if d.get("pipeline_mode") == "dedicated"]
        shared = [d for d in dbs if d.get("pipeline_mode") != "dedicated"]

        for db in dedicated:
            pid = db["name"].lower()
            conf_name = f"{pid}.conf"
            conf_content = (
                f"# Auto-generated from inventory/databases.json for {db['name']} ({instance})\n"
                "input {\n"
                f"{render_jdbc_input(db)}\n"
                "}\n\n"
                f"{FILTER_AND_OUTPUT}"
            )
            (pipe_dir / conf_name).write_text(conf_content, encoding="utf-8")
            pipelines_entries.append(
                f"- pipeline.id: {pid}\n"
                f"  path.config: \"/usr/share/logstash/pipeline/{conf_name}\"\n"
                "  pipeline.workers: 2\n"
                "  pipeline.batch.size: 500\n"
                "  pipeline.batch.delay: 50\n"
            )

        if shared:
            pid = f"{short}_shared"
            conf_name = f"{pid}.conf"
            inputs_block = "\n\n".join(render_jdbc_input(db) for db in shared)
            db_names = ", ".join(db["name"] for db in shared)
            conf_content = (
                f"# Auto-generated shared pipeline from inventory/databases.json ({instance}: {db_names})\n"
                "input {\n"
                f"{inputs_block}\n"
                "}\n\n"
                f"{FILTER_AND_OUTPUT}"
            )
            (pipe_dir / conf_name).write_text(conf_content, encoding="utf-8")
            pipelines_entries.append(
                f"- pipeline.id: {pid}\n"
                f"  path.config: \"/usr/share/logstash/pipeline/{conf_name}\"\n"
                "  pipeline.workers: 2\n"
                "  pipeline.batch.size: 500\n"
                "  pipeline.batch.delay: 50\n"
            )

        (inst_dir / "pipelines.yml").write_text("\n".join(pipelines_entries), encoding="utf-8")
        print(f"[render] {instance}: {len(dbs)} baz -> {inst_dir}")


def render_java_poller(databases: list[dict]):
    JAVA_OUT.parent.mkdir(parents=True, exist_ok=True)
    db_lines: list[str] = []
    for db in databases:
        reset_policy = "warn_and_reset" if db["env"] == "uat" else "warn_and_halt"
        db_lines.append(
            f"  - name: {db['name']}\n"
            f"    tier: {db['tier']}\n"
            f"    env: {db['env']}\n"
            f"    host: oracle\n"
            f"    port: 1521\n"
            f"    serviceName: {db['pdb']}\n"
            f"    pollIntervalSec: {db['poll_interval_sec']}\n"
            f"    jitterOffsetSec: {db['jitter_offset_sec']}\n"
            f"    onSequenceReset: {reset_policy}"
        )

    yaml_text = f"""# Auto-generated from inventory/databases.json
collectorInstance: java-poller
httpPort: 8081

vector:
  primaryEndpoints:
    - "http://haproxy:8080/oracle/log4plsql"
  fallbackEndpoints:
    - "http://vector-1:8080/oracle/log4plsql"
    - "http://vector-2:8080/oracle/log4plsql"
    - "http://vector-3:8080/oracle/log4plsql"
  compression: true
  connectTimeoutMs: 5000
  requestTimeoutMs: 30000
  maxBatchEvents: 500
  maxBatchBytes: 2097152
  senderConcurrency: 8
  circuitFailureThreshold: 3
  circuitOpenDurationMs: 10000
  retryInitialBackoffMs: 1000
  retryMaxBackoffMs: 30000
  poisonPillMaxAttempts: 3

buffer:
  dataDir: "/var/lib/poller"
  segmentMaxBytes: 16777216
  diskMaxMb: 1024
  backpressureHighWatermark: 0.85
  backpressureLowWatermark: 0.70
  ramQueueCapacity: 512

defaults:
  fetchSize: 5000
  maxRowsPerPoll: 50000
  commitLagSeconds: 2
  connectTimeoutMs: 5000
  readTimeoutMs: 15000
  queryTimeoutSec: 15
  username: "LOGSTASH_RO"
  password: "${{ORACLE_RO_PASSWORD}}"
  onSequenceReset: "warn_and_halt"
  transientInitialBackoffSec: 5
  transientMaxBackoffSec: 60
  authBackoffSec: 900
  schemaBackoffSec: 300

tiers:
  tier1:
    pollIntervalSec: 3
    poolMaxSize: 2
    poolMinIdle: 1
  tier2:
    pollIntervalSec: 10
    poolMaxSize: 1
    poolMinIdle: 0
  tier3:
    pollIntervalSec: 10
    poolMaxSize: 1
    poolMinIdle: 0

databases:
{chr(10).join(db_lines)}
"""
    JAVA_OUT.write_text(yaml_text, encoding="utf-8")
    print(f"[render] java-poller: {len(databases)} baz -> {JAVA_OUT}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["both", "logstash", "java"], default="both")
    args = parser.parse_args()

    all_dbs = json.loads(INVENTORY_PATH.read_text(encoding="utf-8"))["databases"]

    if args.mode == "both":
        ls_dbs = [d for d in all_dbs if d.get("both_owner") == "logstash"]
        java_dbs = [d for d in all_dbs if d.get("both_owner") == "java"]
        render_logstash(ls_dbs)
        render_java_poller(java_dbs)
    elif args.mode == "logstash":
        render_logstash(all_dbs)
        # Nadal wygeneruj poprawny poller.yaml dla ewentualnego przełączenia
        render_java_poller(all_dbs)
    else:  # java
        render_logstash(all_dbs)
        render_java_poller(all_dbs)


if __name__ == "__main__":
    main()

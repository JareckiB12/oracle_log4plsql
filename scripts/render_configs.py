#!/usr/bin/env python3
"""
Generator konfiguracji Logstash (pipelines.yml + pliki .conf) na podstawie
centralnego inwentarza inventory/databases.json (wzorzec GitOps / Config-as-Code).

Implementuje wszystkie produkcyjne zabezpieczenia:
- osobny plik stanu last_run_metadata_path dla każdej bazy,
- jitter w harmonogramie (schedule),
- krótkie timeouty JDBC (CONNECT_TIMEOUT=5, TRANSPORT_CONNECT_TIMEOUT=5),
- kursor bez OFFSET (jdbc_paging_enabled => false + jdbc_fetch_size => 5000),
- keyset pagination (FETCH FIRST 50000 ROWS ONLY),
- bufor 2s na opóźnione COMMIT-y (t.ldate < SYSDATE - INTERVAL '2' SECOND),
- kompresję HTTP gzip + pulę połączeń do Vectora,
- jednoznaczne metadane source_db / source_env / source_tier / collector_instance.
"""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
INVENTORY_PATH = ROOT / "inventory" / "databases.json"
OUT_ROOT = ROOT / "logstash" / "generated"


def render_jdbc_input(db: dict) -> str:
    name = db["name"]
    pdb = db["pdb"]
    env = db["env"]
    tier = db["tier"]
    collector = db["logstash_instance"]
    schedule = db["schedule"]

    # TNS descriptor z twardym CONNECT_TIMEOUT=5s chroni przed zawieszeniem wątku przy awarii jednej bazy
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

    # Szybkie wykrywanie niedostępności pojedynczej bazy (izolacja awarii)
    jdbc_validate_connection => true
    jdbc_validation_timeout => 5
    connection_retry_attempts => 1
    connection_retry_attempts_wait_time => 1

    # Kursor bez OFFSET (O(N)) + duży fetch sieciowy zamiast stronicowania O(N^2)
    jdbc_paging_enabled => false
    jdbc_fetch_size => 5000
    jdbc_default_timezone => "UTC"

    # Harmonogram z jitterem (przesunięcie sekundowe między bazami)
    schedule => "{schedule}"

    # Osobny plik stanu dla każdej bazy
    use_column_value => true
    tracking_column => "id"
    tracking_column_type => "numeric"
    last_run_metadata_path => "/usr/share/logstash/state/last_run_{name.lower()}.yml"
    clean_run => false

    lowercase_column_names => true

    # Keyset pagination (FETCH FIRST 50000) + bufor 2s na opóźnione COMMIT-y w Oracle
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
  # Minimalistyczny filter — ciężkie parsowanie wykonuje Vector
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


def main():
    data = json.loads(INVENTORY_PATH.read_text(encoding="utf-8"))
    databases = data["databases"]

    by_instance: dict[str, list[dict]] = {}
    for db in databases:
        by_instance.setdefault(db["logstash_instance"], []).append(db)

    for instance, dbs in by_instance.items():
        short = instance.replace("logstash-", "")
        inst_dir = OUT_ROOT / short
        pipe_dir = inst_dir / "pipeline"
        pipe_dir.mkdir(parents=True, exist_ok=True)

        # Wyczyść stare pliki .conf przed wygenerowaniem nowych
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
        print(
            f"[render] {instance}: wygenerowano {len(dedicated)} dedykowanych pipeline'ów "
            f"+ {1 if shared else 0} wspólny ({len(shared)} baz) -> {inst_dir}"
        )


if __name__ == "__main__":
    main()

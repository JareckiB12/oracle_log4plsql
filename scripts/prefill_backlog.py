#!/usr/bin/env python3
"""
Szybki pre-fill wszystkich 8 baz PDB realistycznymi, dojrzałymi wierszami TLOG
(LDATE = SYSDATE - 15s) za pomocą set-based INSERT ... SELECT FROM DUAL CONNECT BY.
"""

import argparse
import json
import os
import threading
import time
from pathlib import Path
import oracledb

SET_INSERT_SQL = """
INSERT INTO LOG4PLSQL.TLOG (ID, LDATE, LHSECS, LLEVEL, LSECTION, LTEXTE, LUSER)
SELECT
    LOG4PLSQL.SQ_STLOG.NEXTVAL,
    SYSDATE - NUMTODSINTERVAL(15, 'SECOND'),
    MOD(LEVEL * 7, 100),
    CASE
        WHEN MOD(LEVEL, 20) < 10 THEN 50
        WHEN MOD(LEVEL, 20) < 14 THEN 50
        WHEN MOD(LEVEL, 20) < 17 THEN 40
        WHEN MOD(LEVEL, 20) < 19 THEN 30
        ELSE 60
    END,
    CASE
        WHEN MOD(LEVEL, 20) < 10 THEN :dom || '.ORDERS.PKG_ORDER_PROC.CREATE_ORDER'
        WHEN MOD(LEVEL, 20) < 14 THEN :dom || '.PAYMENTS.PKG_GATEWAY.AUTHORIZE'
        WHEN MOD(LEVEL, 20) < 17 THEN :dom || '.REPORTING.PKG_ANALYTICS.RUN_QUERY'
        WHEN MOD(LEVEL, 20) < 19 THEN :dom || '.ORDERS.PKG_ORDER_PROC.CREATE_ORDER'
        ELSE :dom || '.INVENTORY.PKG_STOCK.CHECK_AVAILABILITY'
    END,
    CASE
        WHEN MOD(LEVEL, 20) < 10 THEN 'Order created order_id=ORD-' || TO_CHAR(100000 + LEVEL) || ' customer_id=' || TO_CHAR(1000 + MOD(LEVEL, 20)) || ' amount=249.95 currency=PLN status=NEW duration_ms=' || TO_CHAR(15 + MOD(LEVEL, 20) * 7)
        WHEN MOD(LEVEL, 20) < 14 THEN 'Payment gateway response: {"tx_id":"TX-' || TO_CHAR(500000 + LEVEL) || '","provider":"PAYU","http_status":200,"amount":189.50,"latency_ms":' || TO_CHAR(60 + MOD(LEVEL, 20) * 9) || ',"customer_email":"bench.user@example.com"}'
        WHEN MOD(LEVEL, 20) < 17 THEN 'Slow query detected table=FACT_SALES elapsed_ms=' || TO_CHAR(1800 + MOD(LEVEL, 20) * 120) || ' rows_scanned=145000 threshold_ms=1000'
        WHEN MOD(LEVEL, 20) < 19 THEN 'ORA-00001: unique constraint (LOG4PLSQL.UK_ORDER_EXT_REF) violated' || CHR(10) || 'ORA-06512: at "LOG4PLSQL.PKG_ORDER_PROC", line 142' || CHR(10) || 'context: order_id=ORD-' || TO_CHAR(100000 + LEVEL) || ' customer_email=err.user@firma.pl'
        ELSE 'Weryfikacja stanu magazynowego: magazyn=ŁÓDŹ-03 indeks=SKU-' || TO_CHAR(2000 + LEVEL) || ' dostępność=TAK czas_ms=6'
    END,
    CASE WHEN MOD(LEVEL, 20) BETWEEN 14 AND 16 THEN 'REPORT_SVC' ELSE 'APP_' || :dom END
FROM DUAL
CONNECT BY LEVEL <= :chunk_size
"""

DOMAIN_MAP = {
    "PDB_ERP_PROD": "ERP",
    "PDB_PAY_PROD": "PAY",
    "PDB_BILL_PROD": "BILL",
    "PDB_WMS_PROD": "WMS",
    "PDB_CRM_PROD": "CRM",
    "PDB_SHIP_PROD": "SHIP",
    "PDB_RPT_UAT": "RPT",
    "PDB_ARCH_UAT": "ARCH",
}


def worker(db: dict, host: str, port: int, user: str, password: str,
           rows_per_db: int, chunk_size: int, results: dict):
    name = db["name"]
    owner = db["both_owner"]
    dsn = f"{host}:{port}/{db['pdb']}"
    dom = DOMAIN_MAP.get(name, "APP")

    conn = oracledb.connect(user=user, password=password, dsn=dsn, tcp_connect_timeout=15.0)
    inserted = 0
    t0 = time.monotonic()
    try:
        with conn.cursor() as cur:
            while inserted < rows_per_db:
                n = min(chunk_size, rows_per_db - inserted)
                cur.execute(SET_INSERT_SQL, {"dom": dom, "chunk_size": n})
                conn.commit()
                inserted += n
    finally:
        conn.close()

    elapsed = max(0.01, time.monotonic() - t0)
    results[name] = {
        "owner": owner,
        "inserted": inserted,
        "elapsed_sec": round(elapsed, 2),
        "insert_eps": round(inserted / elapsed, 1),
    }
    print(f"[prefill:{name:14s} | {owner:8s}] +{inserted:7d} wierszy w {elapsed:5.1f}s ({inserted/elapsed:8.1f} EPS)", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows-per-db", type=int, default=250000)
    parser.add_argument("--chunk-size", type=int, default=50000)
    args = parser.parse_args()

    host = os.environ.get("ORACLE_HOST", "oracle")
    port = int(os.environ.get("ORACLE_PORT", "1521"))
    user = os.environ.get("ORACLE_USER", "LOG4PLSQL")
    password = os.environ.get("ORACLE_PASSWORD", "Log4PlsqlPass123")
    inv_path = Path(os.environ.get("INVENTORY_PATH", "/inventory/databases.json"))

    dbs = json.loads(inv_path.read_text(encoding="utf-8"))["databases"]
    results: dict = {}
    threads: list[threading.Thread] = []
    t_all = time.monotonic()

    print(f"[prefill] START: {args.rows_per_db} wierszy/PDB x {len(dbs)} PDB = {args.rows_per_db * len(dbs):,} wierszy (chunk={args.chunk_size})", flush=True)
    for db in dbs:
        t = threading.Thread(
            target=worker,
            args=(db, host, port, user, password, args.rows_per_db, args.chunk_size, results),
        )
        t.start()
        threads.append(t)

    for t in threads:
        t.join()

    tot_elapsed = time.monotonic() - t_all
    ls_tot = sum(v["inserted"] for v in results.values() if v["owner"] == "logstash")
    jv_tot = sum(v["inserted"] for v in results.values() if v["owner"] == "java")
    print(f"[prefill] GOTOWE w {tot_elapsed:.1f}s | Java PDBs: +{jv_tot:,} | Logstash PDBs: +{ls_tot:,} | Łącznie: +{jv_tot+ls_tot:,}", flush=True)


if __name__ == "__main__":
    main()

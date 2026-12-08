#!/usr/bin/env python3
"""
Symetryczny generator obciążenia maksymalnego dla benchmarku 8 baz PDB
(4 bazy obsługiwane przez Logstash vs 4 bazy obsługiwane przez Java 21 Poller).

Używa bloków PL/SQL (250 realistycznych rekordów TLOG per wywołanie + COMMIT)
w 8 równoległych wątkach, aby nasycić zapis do Oracle i maksymalnie obciążyć
oba kolektory, HAProxy, 3x Vector oraz OpenSearch Data Streams.
"""

import argparse
import json
import os
import threading
import time
from pathlib import Path
import oracledb

PLSQL_BULK_BLOCK = """
DECLARE
    v_now   TIMESTAMP := SYSTIMESTAMP;
    v_date  DATE      := CAST(v_now AS DATE);
    v_hsecs NUMBER    := FLOOR(EXTRACT(SECOND FROM v_now) * 100) - FLOOR(EXTRACT(SECOND FROM v_now)) * 100;
    v_mod   NUMBER;
    v_lvl   NUMBER;
    v_sec   VARCHAR2(200);
    v_txt   VARCHAR2(2000);
    v_usr   VARCHAR2(30);
    v_dom   VARCHAR2(16) := :domain;
    v_n     PLS_INTEGER  := :batch_size;
BEGIN
    FOR i IN 1 .. v_n LOOP
        v_mod := MOD(i, 20);
        IF v_mod < 10 THEN
            v_lvl := 50;
            v_sec := v_dom || '.ORDERS.PKG_ORDER_PROC.CREATE_ORDER';
            v_txt := 'Order created order_id=ORD-' || TO_CHAR(10000 + i) || ' customer_id=' || TO_CHAR(1000 + v_mod) || ' amount=249.95 currency=PLN status=NEW duration_ms=' || TO_CHAR(15 + v_mod * 7);
            v_usr := 'APP_' || v_dom;
        ELSIF v_mod < 14 THEN
            v_lvl := 50;
            v_sec := v_dom || '.PAYMENTS.PKG_GATEWAY.AUTHORIZE';
            v_txt := 'Payment gateway response: {"tx_id":"TX-' || TO_CHAR(50000 + i) || '","provider":"PAYU","http_status":200,"amount":189.50,"latency_ms":' || TO_CHAR(60 + v_mod * 9) || ',"customer_email":"bench.user@example.com"}';
            v_usr := 'APP_' || v_dom;
        ELSIF v_mod < 17 THEN
            v_lvl := 40;
            v_sec := v_dom || '.REPORTING.PKG_ANALYTICS.RUN_QUERY';
            v_txt := 'Slow query detected table=FACT_SALES elapsed_ms=' || TO_CHAR(1800 + v_mod * 120) || ' rows_scanned=145000 threshold_ms=1000';
            v_usr := 'REPORT_SVC';
        ELSIF v_mod < 19 THEN
            v_lvl := 30;
            v_sec := v_dom || '.ORDERS.PKG_ORDER_PROC.CREATE_ORDER';
            v_txt := 'ORA-00001: unique constraint (LOG4PLSQL.UK_ORDER_EXT_REF) violated' || CHR(10)
                  || 'ORA-06512: at "LOG4PLSQL.PKG_ORDER_PROC", line 142' || CHR(10)
                  || 'context: order_id=ORD-' || TO_CHAR(10000 + i) || ' customer_email=err.user@firma.pl';
            v_usr := 'APP_' || v_dom;
        ELSE
            v_lvl := 60;
            v_sec := v_dom || '.INVENTORY.PKG_STOCK.CHECK_AVAILABILITY';
            v_txt := 'Weryfikacja stanu magazynowego: magazyn=ŁÓDŹ-03 indeks=SKU-' || TO_CHAR(2000 + i) || ' dostępność=TAK czas_ms=6';
            v_usr := 'APP_' || v_dom;
        END IF;

        INSERT INTO LOG4PLSQL.TLOG (ID, LDATE, LHSECS, LLEVEL, LSECTION, LTEXTE, LUSER)
        VALUES (LOG4PLSQL.SQ_STLOG.NEXTVAL, v_date, v_hsecs, v_lvl, v_sec, v_txt, v_usr);
    END LOOP;
    COMMIT;
END;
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
           duration_sec: int, batch_size: int, max_rows_per_db: int, results: dict):
    name = db["name"]
    owner = db["both_owner"]
    dsn = f"{host}:{port}/{db['pdb']}"
    domain = DOMAIN_MAP.get(name, "APP")

    conn = oracledb.connect(user=user, password=password, dsn=dsn, tcp_connect_timeout=10.0)
    inserted = 0
    errors = 0
    t_start = time.monotonic()
    t_end = t_start + duration_sec
    last_log = t_start

    try:
        with conn.cursor() as cur:
            while time.monotonic() < t_end and inserted < max_rows_per_db:
                try:
                    cur.execute(PLSQL_BULK_BLOCK, {"domain": domain, "batch_size": batch_size})
                    inserted += batch_size
                except Exception as exc:
                    errors += 1
                    msg = str(exc)
                    if "ORA-01653" in msg or "ORA-12954" in msg:
                        print(f"[bench:{name}] Osiągnięto limit tablespace ({msg.splitlines()[0]}) — kończę wstawianie do tej PDB.", flush=True)
                        break
                    if errors <= 3:
                        print(f"[bench:{name}] Błąd: {msg.splitlines()[0]}", flush=True)
                    time.sleep(0.5)

                now = time.monotonic()
                if now - last_log >= 30.0:
                    elapsed = now - t_start
                    print(f"[bench:{name:14s} | {owner:8s}] {elapsed:5.0f}s | +{inserted:7d} wierszy ({inserted/elapsed:7.1f} EPS)", flush=True)
                    last_log = now
    finally:
        conn.close()

    elapsed = max(0.1, time.monotonic() - t_start)
    results[name] = {
        "owner": owner,
        "inserted": inserted,
        "errors": errors,
        "elapsed_sec": round(elapsed, 2),
        "eps": round(inserted / elapsed, 1),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=int, default=300)
    parser.add_argument("--batch-size", type=int, default=250)
    parser.add_argument("--max-rows-per-db", type=int, default=450000)
    args = parser.parse_args()

    host = os.environ.get("ORACLE_HOST", "oracle")
    port = int(os.environ.get("ORACLE_PORT", "1521"))
    user = os.environ.get("ORACLE_USER", "LOG4PLSQL")
    password = os.environ.get("ORACLE_PASSWORD", "Log4PlsqlPass123")
    inv_path = Path(os.environ.get("INVENTORY_PATH", "/inventory/databases.json"))

    dbs = json.loads(inv_path.read_text(encoding="utf-8"))["databases"]
    results: dict = {}
    threads: list[threading.Thread] = []

    print(
        f"[bench] START 8-PDB max-load benchmark: duration={args.duration}s, "
        f"batch={args.batch_size}/call, cap={args.max_rows_per_db}/DB",
        flush=True,
    )

    for db in dbs:
        t = threading.Thread(
            target=worker,
            args=(db, host, port, user, password, args.duration, args.batch_size, args.max_rows_per_db, results),
        )
        t.start()
        threads.append(t)

    for t in threads:
        t.join()

    ls_tot = sum(v["inserted"] for v in results.values() if v["owner"] == "logstash")
    jv_tot = sum(v["inserted"] for v in results.values() if v["owner"] == "java")
    print("\n[bench] === PODSUMOWANIE WSTAWIANIA DO ORACLE ===", flush=True)
    for name in sorted(results):
        r = results[name]
        print(f"  {name:14s} ({r['owner']:8s}): +{r['inserted']:8d} wierszy | {r['eps']:7.1f} EPS | błędy: {r['errors']}", flush=True)
    print(f"  RAZEM LOGSTASH (4 PDB): +{ls_tot} wierszy ({ls_tot/args.duration:.1f} EPS)", flush=True)
    print(f"  RAZEM JAVA     (4 PDB): +{jv_tot} wierszy ({jv_tot/args.duration:.1f} EPS)", flush=True)
    print(f"  RAZEM WSZYSTKO (8 PDB): +{ls_tot + jv_tot} wierszy ({(ls_tot + jv_tot)/args.duration:.1f} EPS)", flush=True)


if __name__ == "__main__":
    main()

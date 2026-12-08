#!/usr/bin/env python3
"""
Wielowątkowy generator ciągłych zdarzeń log4plsql dla wielu baz Oracle (PDB).
Odczytuje profil każdej bazy (tempo EPS, batch, środowisko) z inventory/databases.json
i zasila każdą PDB w osobnym wątku, z odpornością na czasową niedostępność wybranej bazy
(np. podczas testu awarii / maintenance pojedynczej PDB).
"""

import argparse
import json
import os
import random
import signal
import sys
import threading
import time
from pathlib import Path
import oracledb

RUNNING = True


def handle_signal(signum, _frame):
    global RUNNING
    print(f"[generator] Otrzymano sygnał {signum}, zamykanie wszystkich wątków...", flush=True)
    RUNNING = False


signal.signal(signal.SIGTERM, handle_signal)
signal.signal(signal.SIGINT, handle_signal)

WAREHOUSES = ["WAW-01", "KRK-02", "ŁÓDŹ-03", "GDA-04", "WRO-05"]
CARRIERS = ["INPOST", "DHL", "DPD", "UPS"]
PROVIDERS = ["PAYU", "PRZELEWY24", "STRIPE", "BLIK"]
EMAILS = [
    "jan.kowalski@example.com",
    "anna.nowak@firma.pl",
    "piotr.zielinski@example.com",
    "katarzyna.wisniewska@sklep.pl",
    "marek.lewandowski@corp.eu",
]

DB_DOMAIN_PREFIX = {
    "PDB_ERP_PROD": "ERP",
    "PDB_PAY_PROD": "PAY",
    "PDB_BILL_PROD": "BILL",
    "PDB_WMS_PROD": "WMS",
    "PDB_CRM_PROD": "CRM",
    "PDB_SHIP_PROD": "SHIP",
    "PDB_RPT_UAT": "RPT",
    "PDB_ARCH_UAT": "ARCH",
}


def build_event(db_name: str, kind: str | None = None) -> tuple[str, str, str, str]:
    """Zwraca krotkę: (plog_method, lsection, ltexte, luser)."""
    domain = DB_DOMAIN_PREFIX.get(db_name, "APP")

    if kind is None:
        kind = random.choices(
            population=[
                "info_kv_order",
                "info_kv_stock",
                "info_kv_shipping",
                "info_json_payment",
                "info_json_auth",
                "warn_slow_query",
                "warn_retry",
                "error_ora_unique",
                "error_ora_nodata",
                "error_ora_fk",
                "fatal_ora_deadlock",
                "debug_utf8",
            ],
            weights=[18, 12, 10, 14, 8, 9, 7, 7, 5, 4, 2, 4],
            k=1,
        )[0]

    order_id = f"ORD-{random.randint(10000, 99999)}"
    customer_id = random.randint(1000, 9999)
    sku = f"SKU-{random.randint(1000, 9999)}"
    tx_id = f"TX-{random.randint(100000, 999999)}"
    email = random.choice(EMAILS)
    warehouse = random.choice(WAREHOUSES)

    if kind == "info_kv_order":
        amount = round(random.uniform(19.99, 2499.99), 2)
        dur = random.randint(12, 180)
        return (
            "INFO",
            f"{domain}.ORDERS.PKG_ORDER_PROC.CREATE_ORDER",
            f"Order created order_id={order_id} customer_id={customer_id} amount={amount} currency=PLN status=NEW duration_ms={dur}",
            f"APP_{domain}",
        )

    if kind == "info_kv_stock":
        qty = random.randint(1, 12)
        rem = random.randint(0, 500)
        dur = random.randint(5, 60)
        return (
            "INFO",
            f"{domain}.INVENTORY.PKG_STOCK.RESERVE",
            f"Stock reserved warehouse={warehouse} sku={sku} qty={qty} remaining={rem} duration_ms={dur}",
            f"APP_{domain}",
        )

    if kind == "info_kv_shipping":
        carrier = random.choice(CARRIERS)
        tracking = f"PL{random.randint(10000000, 99999999)}"
        weight = round(random.uniform(0.2, 24.5), 2)
        dur = random.randint(25, 220)
        return (
            "INFO",
            f"{domain}.SHIPPING.PKG_DISPATCH.CREATE_LABEL",
            f"Shipment label generated carrier={carrier} tracking_no={tracking} weight_kg={weight} order_id={order_id} duration_ms={dur}",
            f"APP_{domain}",
        )

    if kind == "info_json_payment":
        payload = {
            "tx_id": tx_id,
            "order_id": order_id,
            "provider": random.choice(PROVIDERS),
            "http_status": random.choice([200, 200, 200, 201, 202]),
            "amount": round(random.uniform(25.0, 1850.0), 2),
            "currency": "PLN",
            "latency_ms": random.randint(45, 420),
            "customer_email": email,
        }
        return (
            "INFO",
            f"{domain}.PAYMENTS.PKG_GATEWAY.AUTHORIZE",
            f"Payment gateway response: {json.dumps(payload)}",
            f"APP_{domain}",
        )

    if kind == "info_json_auth":
        payload = {
            "session_id": f"SES-{random.randint(10000, 99999)}",
            "auth_method": random.choice(["SSO", "PASSWORD", "OAUTH2"]),
            "client_ip": f"10.24.{random.randint(1, 20)}.{random.randint(2, 250)}",
            "user_email": email,
            "mfa": random.choice([True, True, False]),
        }
        return (
            "INFO",
            f"{domain}.AUTH.PKG_SESSION.LOGIN",
            f"User login event: {json.dumps(payload)}",
            f"APP_{domain}",
        )

    if kind == "warn_slow_query":
        elapsed = random.randint(1500, 8900)
        rows = random.randint(50000, 450000)
        table = random.choice(["FACT_SALES", "ORDERS_HIST", "INVENTORY_MOVEMENTS"])
        return (
            "WARN",
            f"{domain}.REPORTING.PKG_ANALYTICS.RUN_QUERY",
            f"Slow query detected table={table} elapsed_ms={elapsed} rows_scanned={rows} threshold_ms=1000",
            "REPORT_SVC",
        )

    if kind == "warn_retry":
        provider = random.choice(PROVIDERS)
        attempt = random.randint(1, 3)
        latency = random.randint(3000, 6500)
        return (
            "WARN",
            f"{domain}.PAYMENTS.PKG_GATEWAY.RETRY",
            f"Gateway timeout scheduling retry attempt={attempt} max_attempts=3 provider={provider} tx_id={tx_id} latency_ms={latency}",
            f"APP_{domain}",
        )

    if kind == "error_ora_unique":
        return (
            "ERROR",
            f"{domain}.ORDERS.PKG_ORDER_PROC.CREATE_ORDER",
            (
                "ORA-00001: unique constraint (LOG4PLSQL.UK_ORDER_EXT_REF) violated\n"
                "ORA-06512: at \"LOG4PLSQL.PKG_ORDER_PROC\", line 142\n"
                "ORA-06512: at \"LOG4PLSQL.PKG_ORDER_PROC\", line 58\n"
                f"context: order_id={order_id} customer_email={email}"
            ),
            f"APP_{domain}",
        )

    if kind == "error_ora_nodata":
        return (
            "ERROR",
            f"{domain}.INVENTORY.PKG_STOCK.RESERVE",
            (
                "ORA-01403: no data found\n"
                "ORA-06512: at \"LOG4PLSQL.PKG_STOCK\", line 89\n"
                f"context: warehouse={warehouse} sku={sku} requested_qty={random.randint(1, 10)}"
            ),
            f"APP_{domain}",
        )

    if kind == "error_ora_fk":
        inv_id = f"FV-2026-{random.randint(10000, 99999)}"
        return (
            "ERROR",
            f"{domain}.BILLING.PKG_INVOICE.ISSUE",
            (
                "ORA-02291: integrity constraint (LOG4PLSQL.FK_INV_CUSTOMER) violated - parent key not found\n"
                "ORA-06512: at \"LOG4PLSQL.PKG_INVOICE\", line 211\n"
                "ORA-06512: at \"LOG4PLSQL.PKG_BILLING_API\", line 44\n"
                f"context: invoice_id={inv_id} customer_id={customer_id}"
            ),
            f"APP_{domain}",
        )

    if kind == "fatal_ora_deadlock":
        return (
            "FATAL",
            f"{domain}.CORE.PKG_LOCK_MGR.ACQUIRE",
            (
                "ORA-00060: deadlock detected while waiting for resource\n"
                "ORA-06512: at \"LOG4PLSQL.PKG_LOCK_MGR\", line 37\n"
                "context: lock_name=BATCH_SETTLEMENT_LOCK session_owner=BATCH_SVC"
            ),
            "BATCH_SVC",
        )

    return (
        "DEBUG",
        f"{domain}.INVENTORY.PKG_STOCK.CHECK_AVAILABILITY",
        f"Weryfikacja stanu magazynowego: magazyn={warehouse} indeks={sku} dostępność=TAK czas_ms={random.randint(2, 25)}",
        f"APP_{domain}",
    )


def connect_with_retry(db_name: str, dsn: str, user: str, password: str) -> oracledb.Connection | None:
    attempt = 0
    while RUNNING:
        attempt += 1
        try:
            conn = oracledb.connect(user=user, password=password, dsn=dsn, tcp_connect_timeout=5.0)
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM LOG4PLSQL.TLOG")
                count = cur.fetchone()[0]
            print(f"[generator:{db_name}] Połączono z {dsn} (TLOG={count} rekordów)", flush=True)
            return conn
        except Exception as exc:
            wait = min(attempt * 2, 10)
            if attempt == 1 or attempt % 5 == 0:
                print(f"[generator:{db_name}] Baza niedostępna ({exc}) — ponowienie za {wait}s...", flush=True)
            slept = 0.0
            while RUNNING and slept < wait:
                time.sleep(min(0.5, wait - slept))
                slept += 0.5
    return None


def emit_events(conn: oracledb.Connection, db_name: str, count: int, deterministic_seed: bool = False) -> int:
    seed_kinds = [
        "info_kv_order",
        "info_kv_stock",
        "info_kv_shipping",
        "info_json_payment",
        "info_json_auth",
        "warn_slow_query",
        "warn_retry",
        "error_ora_unique",
        "error_ora_nodata",
        "error_ora_fk",
        "fatal_ora_deadlock",
        "debug_utf8",
    ]
    inserted = 0
    with conn.cursor() as cur:
        for idx in range(count):
            kind = seed_kinds[idx % len(seed_kinds)] if deterministic_seed else None
            method, section, texte, luser = build_event(db_name, kind)
            cur.callproc(f"LOG4PLSQL.PLOG.{method}", [section, texte, luser])
            inserted += 1
    return inserted


def db_worker(db: dict, host: str, port: int, user: str, password: str, pace_mult: float, seed_count: int):
    db_name = db["name"]
    dsn = f"{host}:{port}/{db['pdb']}"
    interval = max(0.2, float(db.get("generator_interval_sec", 2.0)) * pace_mult)
    batch_size = int(db.get("generator_batch_size", 2))
    target_eps = batch_size / interval

    conn = connect_with_retry(db_name, dsn, user, password)
    if conn is None:
        return

    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM LOG4PLSQL.TLOG")
            existing = cur.fetchone()[0]
        if existing == 0 and seed_count > 0:
            n = emit_events(conn, db_name, seed_count, deterministic_seed=True)
            print(f"[generator:{db_name}] Seed: +{n} rekordów", flush=True)
    except Exception as exc:
        print(f"[generator:{db_name}] Błąd podczas seedu: {exc}", flush=True)

    print(
        f"[generator:{db_name}] Start: {batch_size} rekordy co {interval:.2f}s (~{target_eps:.1f} EPS, {db['logstash_instance']})",
        flush=True,
    )

    total_sent = 0
    report_every = max(batch_size * 15, 30)
    last_reported = 0

    while RUNNING:
        try:
            n = emit_events(conn, db_name, batch_size)
            total_sent += n
            if total_sent - last_reported >= report_every:
                last_reported = total_sent
                with conn.cursor() as cur:
                    cur.execute("SELECT MAX(ID), COUNT(*) FROM LOG4PLSQL.TLOG")
                    max_id, total_rows = cur.fetchone()
                print(
                    f"[generator:{db_name}] aktywny | sesja: +{total_sent} | TLOG: {total_rows} (MAX ID={max_id})",
                    flush=True,
                )
        except Exception as exc:
            print(f"[generator:{db_name}] Utracono połączenie ({exc}) — wznawiam...", flush=True)
            try:
                conn.close()
            except Exception:
                pass
            conn = connect_with_retry(db_name, dsn, user, password)
            if conn is None:
                return

        slept = 0.0
        while RUNNING and slept < interval:
            step = min(0.25, interval - slept)
            time.sleep(step)
            slept += step

    try:
        conn.close()
    except Exception:
        pass
    print(f"[generator:{db_name}] Zatrzymano czysto (+{total_sent} rekordów).", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Wielobazowy generator logów Oracle log4plsql")
    parser.add_argument("--burst", type=int, default=0, help="Wstaw jednorazowo N zdarzeń (na wybraną bazę lub po równo) i zakończ")
    parser.add_argument("--db", type=str, default="", help="Nazwa konkretnej bazy PDB dla --burst (np. PDB_ERP_PROD)")
    args = parser.parse_args()

    host = os.environ.get("ORACLE_HOST", "oracle")
    port = int(os.environ.get("ORACLE_PORT", "1521"))
    user = os.environ.get("ORACLE_USER", "LOG4PLSQL")
    password = os.environ.get("ORACLE_PASSWORD", "Log4PlsqlPass123")
    inv_path = Path(os.environ.get("INVENTORY_PATH", "/inventory/databases.json"))
    pace_mult = float(os.environ.get("GENERATOR_PACE_MULTIPLIER", "1.0"))
    seed_count = int(os.environ.get("GENERATOR_SEED_COUNT", "10"))

    databases = json.loads(inv_path.read_text(encoding="utf-8"))["databases"]

    if args.burst > 0:
        targets = [d for d in databases if not args.db or d["name"].upper() == args.db.upper()]
        if not targets:
            print(f"[generator] Nie znaleziono bazy '{args.db}' w {inv_path}", file=sys.stderr)
            sys.exit(1)
        per_db = max(1, args.burst // len(targets))
        t0 = time.monotonic()
        total = 0
        for db in targets:
            dsn = f"{host}:{port}/{db['pdb']}"
            conn = connect_with_retry(db["name"], dsn, user, password)
            if conn:
                n = emit_events(conn, db["name"], per_db, deterministic_seed=False)
                total += n
                conn.close()
                print(f"[generator:{db['name']}] Burst: +{n} rekordów", flush=True)
        print(f"[generator] Burst zakończony: łącznie +{total} rekordów w {time.monotonic() - t0:.2f}s", flush=True)
        return

    threads: list[threading.Thread] = []
    for db in databases:
        t = threading.Thread(
            target=db_worker,
            args=(db, host, port, user, password, pace_mult, seed_count),
            name=f"gen-{db['name']}",
            daemon=False,
        )
        t.start()
        threads.append(t)

    for t in threads:
        t.join()


if __name__ == "__main__":
    main()

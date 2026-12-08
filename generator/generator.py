#!/usr/bin/env python3
"""
Ciągły generator realistycznych zdarzeń log4plsql w Oracle Database.
Wywołuje procedury pakietu LOG4PLSQL.PLOG (PRAGMA AUTONOMOUS_TRANSACTION),
dzięki czemu tabela TLOG jest stale zasilana zróżnicowanymi wpisami.
"""

import argparse
import json
import os
import random
import signal
import sys
import time
import oracledb

RUNNING = True


def handle_signal(signum, _frame):
    global RUNNING
    print(f"[generator] Otrzymano sygnał {signum}, zamykanie...", flush=True)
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


def build_event(kind: str | None = None) -> tuple[str, str, str, str]:
    """Zwraca krotkę: (plog_method, lsection, ltexte, luser)."""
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
            "ERP.ORDERS.PKG_ORDER_PROC.CREATE_ORDER",
            f"Order created order_id={order_id} customer_id={customer_id} amount={amount} currency=PLN status=NEW duration_ms={dur}",
            "APP_ORDERS",
        )

    if kind == "info_kv_stock":
        qty = random.randint(1, 12)
        rem = random.randint(0, 500)
        dur = random.randint(5, 60)
        return (
            "INFO",
            "ERP.INVENTORY.PKG_STOCK.RESERVE",
            f"Stock reserved warehouse={warehouse} sku={sku} qty={qty} remaining={rem} duration_ms={dur}",
            "APP_WAREHOUSE",
        )

    if kind == "info_kv_shipping":
        carrier = random.choice(CARRIERS)
        tracking = f"PL{random.randint(10000000, 99999999)}"
        weight = round(random.uniform(0.2, 24.5), 2)
        dur = random.randint(25, 220)
        return (
            "INFO",
            "ERP.SHIPPING.PKG_DISPATCH.CREATE_LABEL",
            f"Shipment label generated carrier={carrier} tracking_no={tracking} weight_kg={weight} order_id={order_id} duration_ms={dur}",
            "APP_SHIPPING",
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
            "ERP.PAYMENTS.PKG_GATEWAY.AUTHORIZE",
            f"Payment gateway response: {json.dumps(payload)}",
            "APP_PAYMENTS",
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
            "ERP.AUTH.PKG_SESSION.LOGIN",
            f"User login event: {json.dumps(payload)}",
            "APP_AUTH",
        )

    if kind == "warn_slow_query":
        elapsed = random.randint(1500, 8900)
        rows = random.randint(50000, 450000)
        table = random.choice(["FACT_SALES", "ORDERS_HIST", "INVENTORY_MOVEMENTS"])
        return (
            "WARN",
            "ERP.REPORTING.PKG_ANALYTICS.RUN_QUERY",
            f"Slow query detected table={table} elapsed_ms={elapsed} rows_scanned={rows} threshold_ms=1000",
            "REPORT_SVC",
        )

    if kind == "warn_retry":
        provider = random.choice(PROVIDERS)
        attempt = random.randint(1, 3)
        latency = random.randint(3000, 6500)
        return (
            "WARN",
            "ERP.PAYMENTS.PKG_GATEWAY.RETRY",
            f"Gateway timeout scheduling retry attempt={attempt} max_attempts=3 provider={provider} tx_id={tx_id} latency_ms={latency}",
            "APP_PAYMENTS",
        )

    if kind == "error_ora_unique":
        return (
            "ERROR",
            "ERP.ORDERS.PKG_ORDER_PROC.CREATE_ORDER",
            (
                "ORA-00001: unique constraint (LOG4PLSQL.UK_ORDER_EXT_REF) violated\n"
                "ORA-06512: at \"LOG4PLSQL.PKG_ORDER_PROC\", line 142\n"
                "ORA-06512: at \"LOG4PLSQL.PKG_ORDER_PROC\", line 58\n"
                f"context: order_id={order_id} customer_email={email}"
            ),
            "APP_ORDERS",
        )

    if kind == "error_ora_nodata":
        return (
            "ERROR",
            "ERP.INVENTORY.PKG_STOCK.RESERVE",
            (
                "ORA-01403: no data found\n"
                "ORA-06512: at \"LOG4PLSQL.PKG_STOCK\", line 89\n"
                f"context: warehouse={warehouse} sku={sku} requested_qty={random.randint(1, 10)}"
            ),
            "APP_WAREHOUSE",
        )

    if kind == "error_ora_fk":
        inv_id = f"FV-2026-{random.randint(10000, 99999)}"
        return (
            "ERROR",
            "ERP.BILLING.PKG_INVOICE.ISSUE",
            (
                "ORA-02291: integrity constraint (LOG4PLSQL.FK_INV_CUSTOMER) violated - parent key not found\n"
                "ORA-06512: at \"LOG4PLSQL.PKG_INVOICE\", line 211\n"
                "ORA-06512: at \"LOG4PLSQL.PKG_BILLING_API\", line 44\n"
                f"context: invoice_id={inv_id} customer_id={customer_id}"
            ),
            "APP_BILLING",
        )

    if kind == "fatal_ora_deadlock":
        return (
            "FATAL",
            "ERP.CORE.PKG_LOCK_MGR.ACQUIRE",
            (
                "ORA-00060: deadlock detected while waiting for resource\n"
                "ORA-06512: at \"LOG4PLSQL.PKG_LOCK_MGR\", line 37\n"
                "context: lock_name=BATCH_SETTLEMENT_LOCK session_owner=BATCH_SVC"
            ),
            "BATCH_SVC",
        )

    # debug_utf8
    return (
        "DEBUG",
        "ERP.INVENTORY.PKG_STOCK.CHECK_AVAILABILITY",
        f"Weryfikacja stanu magazynowego: magazyn={warehouse} indeks={sku} dostępność=TAK czas_ms={random.randint(2, 25)}",
        "APP_WAREHOUSE",
    )


def connect_with_retry(dsn: str, user: str, password: str) -> oracledb.Connection:
    attempt = 0
    while RUNNING:
        attempt += 1
        try:
            conn = oracledb.connect(user=user, password=password, dsn=dsn)
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM LOG4PLSQL.TLOG")
                count = cur.fetchone()[0]
            print(f"[generator] Połączono z Oracle ({dsn}) jako {user}. Obecna liczba rekordów w TLOG: {count}", flush=True)
            return conn
        except Exception as exc:
            wait = min(attempt * 2, 10)
            print(f"[generator] Oczekiwanie na Oracle ({exc}) — ponowienie za {wait}s...", flush=True)
            time.sleep(wait)
    sys.exit(0)


def emit_events(conn: oracledb.Connection, count: int, deterministic_seed: bool = False) -> int:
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
            method, section, texte, luser = build_event(kind)
            cur.callproc(f"LOG4PLSQL.PLOG.{method}", [section, texte, luser])
            inserted += 1
    return inserted


def main():
    parser = argparse.ArgumentParser(description="Generator logów Oracle log4plsql")
    parser.add_argument("--burst", type=int, default=0, help="Wstaw jednorazowo N zdarzeń i zakończ")
    args = parser.parse_args()

    dsn = os.environ.get("ORACLE_DSN", "oracle:1521/FREEPDB1")
    user = os.environ.get("ORACLE_USER", "LOG4PLSQL")
    password = os.environ.get("ORACLE_PASSWORD", "Log4PlsqlPass123")
    interval = float(os.environ.get("GENERATOR_INTERVAL_SEC", "2"))
    batch_size = int(os.environ.get("GENERATOR_BATCH_SIZE", "3"))
    seed_count = int(os.environ.get("GENERATOR_SEED_COUNT", "15"))

    conn = connect_with_retry(dsn, user, password)

    if args.burst > 0:
        t0 = time.monotonic()
        n = emit_events(conn, args.burst, deterministic_seed=False)
        elapsed = time.monotonic() - t0
        print(f"[generator] Burst zakończony: wstawiono {n} rekordów w {elapsed:.2f}s", flush=True)
        conn.close()
        return

    # Seed początkowy gwarantujący pokrycie wszystkich typów zdarzeń przy pustej tabeli
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM LOG4PLSQL.TLOG")
        existing = cur.fetchone()[0]

    if existing == 0 and seed_count > 0:
        n = emit_events(conn, seed_count, deterministic_seed=True)
        print(f"[generator] Seed początkowy: wstawiono {n} zróżnicowanych rekordów do TLOG.", flush=True)

    print(
        f"[generator] Start zasilania ciągłego: {batch_size} rekordy co {interval}s (CTRL+C lub docker stop aby zatrzymać).",
        flush=True,
    )

    total_sent = 0
    while RUNNING:
        try:
            n = emit_events(conn, batch_size)
            total_sent += n
            if total_sent % (batch_size * 10) == 0:
                with conn.cursor() as cur:
                    cur.execute("SELECT MAX(ID), COUNT(*) FROM LOG4PLSQL.TLOG")
                    max_id, total_rows = cur.fetchone()
                print(
                    f"[generator] Zasilanie aktywne | sesja: +{total_sent} | TLOG razem: {total_rows} (MAX ID={max_id})",
                    flush=True,
                )
        except Exception as exc:
            print(f"[generator] Błąd zapisu do Oracle: {exc} — ponawiam połączenie...", flush=True)
            try:
                conn.close()
            except Exception:
                pass
            conn = connect_with_retry(dsn, user, password)

        # Przerywalne oczekiwanie
        slept = 0.0
        while RUNNING and slept < interval:
            step = min(0.5, interval - slept)
            time.sleep(step)
            slept += step

    conn.close()
    print(f"[generator] Zakończono czysto. Łącznie wygenerowano w tej sesji: {total_sent} rekordów.", flush=True)


if __name__ == "__main__":
    main()

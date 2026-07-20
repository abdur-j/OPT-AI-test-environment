"""
Ingestion job for the REAL Krystal connection, using the REAL POS schema
(Order No, Date, Order Type, ... Computer Name) — not the invented schema
from mock_cloud_dashboard.py used in local testing.

Now uses db.py's shared SQLAlchemy models instead of its own hand-rolled
sqlite3 schema — the API server (api_server.py) reads from the exact same
table definition, so the two can't drift apart.

Uses krystal_ftps_client (encrypted, explicit TLS on port 21) — this is the
job that runs repeatedly against real revenue/order data, so it's the one
that needs to be encrypted, unlike a one-off manual connection test.

Run:
    python3 krystal_ingestion_job.py
"""

import csv
import json
import os
from datetime import datetime

from sqlalchemy import func
from sqlalchemy.exc import OperationalError

import krystal_ftps_client
from krystal_ftps_client import FTPConnectionError
from db import init_db, get_session, Order, IngestionRun

CHECKPOINT_FILE = "krystal_checkpoint.json"
QUARANTINE_LOG = "krystal_quarantine_log.json"

REQUIRED_ORDER_COLS = {
    "Order No", "Date", "Order Type", "Order Status", "CustomerId", "Pay Status",
    "Payment Type", "Total", "Prep. Time", "Service Charge", "Delivery Charge",
    "Discount", "WebOrderId", "Operator", "Computer Name",
}


def load_checkpoint():
    if os.path.exists(CHECKPOINT_FILE):
        with open(CHECKPOINT_FILE) as f:
            return set(json.load(f))
    return set()


def save_checkpoint(processed):
    with open(CHECKPOINT_FILE, "w") as f:
        json.dump(sorted(processed), f)


def load_quarantine_log():
    if os.path.exists(QUARANTINE_LOG):
        with open(QUARANTINE_LOG) as f:
            return json.load(f)
    return {}


def save_quarantine_log(log):
    with open(QUARANTINE_LOG, "w") as f:
        json.dump(log, f)


def validate_and_parse(local_path, required_cols):
    try:
        with open(local_path, newline="") as f:
            reader = csv.DictReader(f)
            if reader.fieldnames is None or not required_cols.issubset(set(reader.fieldnames)):
                found = set(reader.fieldnames or [])
                missing = required_cols - found
                return None, f"schema mismatch in {local_path} — missing: {missing}"
            return list(reader), None
    except Exception as e:
        return None, f"failed to read {local_path}: {e}"


def upsert_orders(session, rows):
    """Same row-level isolation the local version was chaos-tested with —
    one bad row gets skipped and logged, not a crash or silent NULLs.
    session.merge() gives INSERT-or-UPDATE-by-primary-key semantics, the
    SQLAlchemy equivalent of the old raw 'INSERT OR REPLACE'."""
    n_ok, n_failed = 0, 0
    for r in rows:
        try:
            if any(r.get(col) in (None, "") for col in REQUIRED_ORDER_COLS):
                raise ValueError("row has missing/empty field(s)")
            order = Order(
                order_no=r["Order No"], date=r["Date"], order_type=r["Order Type"],
                order_status=r["Order Status"], customer_id=r["CustomerId"],
                pay_status=r["Pay Status"], payment_type=r["Payment Type"],
                total=float(r["Total"]), prep_time=r["Prep. Time"],
                service_charge=float(r["Service Charge"]), delivery_charge=float(r["Delivery Charge"]),
                discount=float(r["Discount"]), web_order_id=r["WebOrderId"],
                operator=r["Operator"], computer_name=r["Computer Name"],
            )
            session.merge(order)
            n_ok += 1
        except (ValueError, KeyError, TypeError) as e:
            print(f"    ⚠ skipped bad row (Order No={r.get('Order No', '?')}): {e}")
            n_failed += 1
    return n_ok, n_failed


def recompute_aggregates(session):
    total_revenue = session.query(func.coalesce(func.sum(Order.total), 0)).scalar()
    order_count = session.query(func.count(Order.order_no)).scalar()
    unpaid_count, unpaid_total = session.query(
        func.count(Order.order_no), func.coalesce(func.sum(Order.total), 0)
    ).filter(Order.pay_status == "NOT PAID").one()
    by_type = session.query(
        Order.order_type, func.count(Order.order_no), func.coalesce(func.sum(Order.total), 0)
    ).group_by(Order.order_type).all()
    by_payment = session.query(
        Order.payment_type, func.count(Order.order_no), func.coalesce(func.sum(Order.total), 0)
    ).group_by(Order.payment_type).all()
    operator_values = [row[0] for row in session.query(Order.operator).distinct().all()]
    return total_revenue, order_count, (unpaid_count, unpaid_total), by_type, by_payment, operator_values


def run_ingestion_cycle():
    now = datetime.now().strftime("%H:%M:%S")
    try:
        init_db()
        session = get_session()
    except OperationalError as e:
        print(f"[Krystal ingestion] {now} — ⚠ couldn't connect to the database: {e}")
        return

    try:
        processed = load_checkpoint()

        if not krystal_ftps_client.HOST:
            print(f"[Krystal ingestion] {now} — ⚠ KRYSTAL_HOST not set. Copy .env.example to .env and fill in your real Krystal details.")
            return
        print(f"[Krystal ingestion] {now} — connecting to {krystal_ftps_client.HOST}, checking {krystal_ftps_client.REMOTE_ROOT} ...")

        try:
            local_paths, remote_paths_ok = krystal_ftps_client.fetch_new_files(krystal_ftps_client.REMOTE_ROOT, processed)
        except FTPConnectionError as e:
            print(f"[Krystal ingestion] {now} — ⚠ couldn't reach Krystal this cycle, will retry: {e}")
            return

        if not local_paths:
            print(f"[Krystal ingestion] {now} — no new files since last run, nothing to do")
            return

        files_ok, records_ingested, records_skipped, errors = 0, 0, 0, 0
        quarantine_log = load_quarantine_log()

        for local_path, remote_path in zip(local_paths, remote_paths_ok):
            rows, error = validate_and_parse(local_path, REQUIRED_ORDER_COLS)

            if error:
                quarantine_log[remote_path] = quarantine_log.get(remote_path, 0) + 1
                attempts = quarantine_log[remote_path]
                if attempts >= 3:
                    print(f"[Krystal ingestion] {now} — 🚨 ESCALATE: {remote_path} has failed {attempts} times: {error}")
                else:
                    print(f"[Krystal ingestion] {now} — ⚠ quarantined (attempt {attempts}/3): {error}")
                errors += 1
                continue

            n_ok, n_failed = upsert_orders(session, rows)
            if n_failed > 0:
                print(f"[Krystal ingestion] {now} — ⚠ {n_failed} bad row(s) in {remote_path}, skipped")

            records_ingested += n_ok
            records_skipped += n_failed
            files_ok += 1
            processed.add(remote_path)
            quarantine_log.pop(remote_path, None)

        session.add(IngestionRun(
            run_at=datetime.utcnow(), files_processed=files_ok,
            records_ingested=records_ingested, errors=errors,
        ))
        session.commit()
        save_checkpoint(processed)
        save_quarantine_log(quarantine_log)

        total_revenue, order_count, unpaid, by_type, by_payment, operator_values = recompute_aggregates(session)

        print(f"[Krystal ingestion] {now} — processed {files_ok} file(s), {records_ingested} record(s) ingested, {records_skipped} skipped, {errors} quarantined")
        print(f"[Krystal ingestion] {now} — synced. Revenue so far: £{total_revenue:.2f} across {order_count} orders")
        print(f"[Krystal ingestion] {now} — unpaid: {unpaid[0]} orders, £{unpaid[1]:.2f}")
        print(f"[Krystal ingestion] {now} — by order type: {[(t, c, round(v,2)) for t,c,v in by_type]}")
        print(f"[Krystal ingestion] {now} — by payment type: {[(t, c, round(v,2)) for t,c,v in by_payment]}")
        if operator_values == ["1"]:
            print(f"[Krystal ingestion] {now} — ⚠ Operator field is uniformly '1' across all real orders — per-staff attribution isn't meaningful yet (known gap, see earlier data-pipeline-logic.md)")

    except OperationalError as e:
        print(f"[Krystal ingestion] {now} — ⚠ database is locked or unreachable: {e}")
        print(f"[Krystal ingestion] {now} — if using local SQLite, this usually means another program (e.g. DB Browser) has the file open.")
        session.rollback()
    finally:
        session.close()


if __name__ == "__main__":
    run_ingestion_cycle()

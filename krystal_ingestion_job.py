"""
Ingestion job for the REAL Krystal connection, using the REAL POS schema.

Two fixes from a real production crash:
1. db.py's Order primary key is now (order_no, date) together, not order_no
   alone — the real POS numbering resets (confirmed: 'Order No 1' recurred
   on different real days), so order_no by itself was never truly unique.
2. Each row's database write is now wrapped in its own SAVEPOINT
   (session.begin_nested()). Previously, ALL rows across an entire run
   shared one final commit — a single colliding row crashed and rolled
   back everything else that run had processed, not just that one row.

Checkpoint/quarantine tracking lives in the database (ProcessedFile,
QuarantinedFile) rather than local files, so it survives ephemeral
environments like GitHub Actions runners.

Run:
    python3 krystal_ingestion_job.py
"""

import csv
import re
from datetime import datetime, UTC, date, timedelta

from sqlalchemy import func
from sqlalchemy.exc import OperationalError, IntegrityError

import krystal_ftps_client
from krystal_ftps_client import FTPConnectionError
from db import init_db, get_session, Order, IngestionRun, ProcessedFile, QuarantinedFile, EmployeeHours

REQUIRED_ORDER_COLS = {
    "Order No", "Date", "Order Type", "Order Status", "CustomerId", "Pay Status",
    "Payment Type", "Total", "Prep. Time", "Service Charge", "Delivery Charge",
    "Discount", "WebOrderId", "Operator", "Computer Name",
}

REQUIRED_EMPLOYEE_COLS = {"Employee", "Total Hours", "Hourly Rate", "Salary"}


def load_checkpoint(session):
    return {row.remote_path for row in session.query(ProcessedFile.remote_path).all()}


def mark_processed(session, remote_path):
    session.merge(ProcessedFile(remote_path=remote_path, processed_at=datetime.now(UTC)))


def load_quarantine(session, remote_path):
    row = session.get(QuarantinedFile, remote_path)
    return row.attempts if row else 0


def bump_quarantine(session, remote_path, error):
    row = session.get(QuarantinedFile, remote_path)
    attempts = (row.attempts if row else 0) + 1
    session.merge(QuarantinedFile(remote_path=remote_path, attempts=attempts, last_error=str(error)))
    return attempts


def clear_quarantine(session, remote_path):
    row = session.get(QuarantinedFile, remote_path)
    if row:
        session.delete(row)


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
    """Row-level isolation at TWO levels now: Python-side validation
    (missing/malformed fields) AND database-side (via SAVEPOINT per row,
    catching things like constraint violations that only surface on write).
    Either kind of failure skips just that one row — the rest of the batch
    is unaffected."""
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
        except (ValueError, KeyError, TypeError) as e:
            print(f"    ⚠ skipped bad row (validation, Order No={r.get('Order No', '?')}): {e}")
            n_failed += 1
            continue

        try:
            with session.begin_nested():  # SAVEPOINT — isolates just this row's write
                session.merge(order)
                session.flush()
            n_ok += 1
        except IntegrityError as e:
            print(f"    ⚠ skipped bad row (database conflict, Order No={r.get('Order No', '?')} Date={r.get('Date','?')}): {e.orig}")
            n_failed += 1

    return n_ok, n_failed


def parse_hhmm_to_decimal_hours(hhmm_str):
    """'94:12' -> 94.2 decimal hours. Raises ValueError on anything that
    doesn't look like HH:MM, same as a bad float() would — keeps the
    calling code's error handling uniform regardless of which field type
    failed to parse."""
    parts = hhmm_str.strip().split(":")
    if len(parts) != 2:
        raise ValueError(f"expected HH:MM format, got {hhmm_str!r}")
    hours, minutes = int(parts[0]), int(parts[1])
    if not (0 <= minutes < 60):
        raise ValueError(f"minutes out of range in {hhmm_str!r}")
    return round(hours + minutes / 60, 4)


def derive_period(remote_path, ingested_at, period_days=7):
    """PLACEHOLDER — the employee timesheet file doesn't carry an explicit
    date range yet (a date-range field is planned but not yet added to the
    export). Until then: look for a YYYY-MM-DD date in the filename first
    (treated as the period's end date, i.e. when the file was pulled);
    fall back to today's date if the filename doesn't contain one.
    Swap this out once the file itself carries a real period — nothing
    else needs to change, since period_start_date/period_end_date are
    already first-class columns on EmployeeHours, not derived at query time."""
    match = re.search(r"(\d{4}-\d{2}-\d{2})", remote_path)
    if match:
        end_date = date.fromisoformat(match.group(1))
    else:
        end_date = ingested_at.date()
    start_date = end_date - timedelta(days=period_days - 1)
    return start_date.isoformat(), end_date.isoformat()


def upsert_employee_hours(session, rows, remote_path):
    """Same two-level error isolation as upsert_orders: Python-side
    validation first, then a SAVEPOINT per row for anything that only
    fails at the database level."""
    period_start, period_end = derive_period(remote_path, datetime.now(UTC))
    n_ok, n_failed = 0, 0
    for r in rows:
        try:
            if any(r.get(col) in (None, "") for col in REQUIRED_EMPLOYEE_COLS):
                raise ValueError("row has missing/empty field(s)")
            emp = EmployeeHours(
                employee_name=r["Employee"],
                period_start_date=period_start,
                period_end_date=period_end,
                total_hours=parse_hhmm_to_decimal_hours(r["Total Hours"]),
                hourly_rate=float(r["Hourly Rate"]),
                salary=float(r["Salary"]),
                source_file=remote_path,
                ingested_at=datetime.now(UTC),
            )
        except (ValueError, KeyError, TypeError) as e:
            print(f"    ⚠ skipped bad row (validation, Employee={r.get('Employee', '?')}): {e}")
            n_failed += 1
            continue

        try:
            with session.begin_nested():
                session.merge(emp)
                session.flush()
            n_ok += 1
        except IntegrityError as e:
            print(f"    ⚠ skipped bad row (database conflict, Employee={r.get('Employee', '?')}): {e.orig}")
            n_failed += 1

    return n_ok, n_failed, period_start, period_end


def recompute_aggregates(session):
    total_revenue = session.query(func.coalesce(func.sum(Order.total), 0)).scalar()
    order_count = session.query(func.count()).select_from(Order).scalar()
    unpaid_count, unpaid_total = session.query(
        func.count(), func.coalesce(func.sum(Order.total), 0)
    ).select_from(Order).filter(Order.pay_status == "NOT PAID").one()
    by_type = session.query(
        Order.order_type, func.count(), func.coalesce(func.sum(Order.total), 0)
    ).group_by(Order.order_type).all()
    by_payment = session.query(
        Order.payment_type, func.count(), func.coalesce(func.sum(Order.total), 0)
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
        processed = load_checkpoint(session)

        if not krystal_ftps_client.HOST:
            print(f"[Krystal ingestion] {now} — ⚠ KRYSTAL_HOST not set.")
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
        employee_files_ok, employee_records, employee_skipped = 0, 0, 0

        for local_path, remote_path in zip(local_paths, remote_paths_ok):
            # Try each known schema in turn — first one whose required
            # columns are all present wins. A file matching neither gets
            # quarantined, same as before (this is exactly what currently
            # and correctly happens to nory_orders/sales_report, which
            # don't match either schema yet).
            order_rows, order_error = validate_and_parse(local_path, REQUIRED_ORDER_COLS)
            if not order_error:
                n_ok, n_failed = upsert_orders(session, order_rows)
                if n_failed > 0:
                    print(f"[Krystal ingestion] {now} — ⚠ {n_failed} bad row(s) in {remote_path}, skipped")
                records_ingested += n_ok
                records_skipped += n_failed
                files_ok += 1
                mark_processed(session, remote_path)
                clear_quarantine(session, remote_path)
                continue

            employee_rows, employee_error = validate_and_parse(local_path, REQUIRED_EMPLOYEE_COLS)
            if not employee_error:
                n_ok, n_failed, period_start, period_end = upsert_employee_hours(session, employee_rows, remote_path)
                if n_failed > 0:
                    print(f"[Krystal ingestion] {now} — ⚠ {n_failed} bad row(s) in {remote_path}, skipped")
                print(f"[Krystal ingestion] {now} — employee file: period {period_start} to {period_end} (derived from filename/date, not yet a real field in the file — see derive_period())")
                employee_records += n_ok
                employee_skipped += n_failed
                employee_files_ok += 1
                mark_processed(session, remote_path)
                clear_quarantine(session, remote_path)
                continue

            # Matched neither known schema — quarantine, using whichever
            # error message is more specific (order schema's, arbitrarily,
            # since both report the same kind of "missing columns" detail).
            attempts = bump_quarantine(session, remote_path, order_error)
            if attempts >= 3:
                print(f"[Krystal ingestion] {now} — 🚨 ESCALATE: {remote_path} has failed {attempts} times: {order_error}")
            else:
                print(f"[Krystal ingestion] {now} — ⚠ quarantined (attempt {attempts}/3): {order_error}")
            errors += 1

        session.add(IngestionRun(
            run_at=datetime.now(UTC), files_processed=files_ok + employee_files_ok,
            records_ingested=records_ingested + employee_records, errors=errors,
        ))
        session.commit()

        total_revenue, order_count, unpaid, by_type, by_payment, operator_values = recompute_aggregates(session)

        print(f"[Krystal ingestion] {now} — processed {files_ok} order file(s) ({records_ingested} orders) + {employee_files_ok} employee file(s) ({employee_records} employee-weeks), {records_skipped + employee_skipped} bad row(s) skipped, {errors} quarantined")
        print(f"[Krystal ingestion] {now} — synced. Revenue so far: £{total_revenue:.2f} across {order_count} orders")
        print(f"[Krystal ingestion] {now} — unpaid: {unpaid[0]} orders, £{unpaid[1]:.2f}")
        print(f"[Krystal ingestion] {now} — by order type: {[(t, c, round(v,2)) for t,c,v in by_type]}")
        print(f"[Krystal ingestion] {now} — by payment type: {[(t, c, round(v,2)) for t,c,v in by_payment]}")
        if operator_values == ["1"]:
            print(f"[Krystal ingestion] {now} — ⚠ Operator field is uniformly '1' across all real orders — per-staff attribution isn't meaningful yet")

    except OperationalError as e:
        print(f"[Krystal ingestion] {now} — ⚠ database is locked or unreachable: {e}")
        session.rollback()
    finally:
        session.close()


if __name__ == "__main__":
    run_ingestion_cycle()

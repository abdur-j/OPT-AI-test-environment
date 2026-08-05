"""
Shared database layer — the ONE definition of the orders schema, used by
both krystal_ingestion_job.py (writes) and api_server.py (reads).

Primary key on Order is (order_no, date) together, NOT order_no alone —
the real POS system's Order No resets (observed: 'Order No 1' recurring on
different real days), so order_no by itself was never actually globally
unique. This was a real production bug, not a hypothetical.
"""

import os
from datetime import datetime, UTC

from sqlalchemy import create_engine, Column, String, Float, Integer, DateTime, PrimaryKeyConstraint
from sqlalchemy.orm import declarative_base, sessionmaker

DATABASE_URL = os.environ.get("DATABASE_URL", "sqlite:///krystal_passline.db")

connect_args = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}
engine = create_engine(DATABASE_URL, connect_args=connect_args)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()


class Order(Base):
    __tablename__ = "orders"
    __table_args__ = (PrimaryKeyConstraint("order_no", "date"),)

    order_no = Column(String, nullable=False)
    date = Column(String, nullable=False)
    order_type = Column(String)
    order_status = Column(String)
    customer_id = Column(String)
    pay_status = Column(String)
    payment_type = Column(String)
    total = Column(Float, nullable=False)
    prep_time = Column(String)
    service_charge = Column(Float)
    delivery_charge = Column(Float)
    discount = Column(Float)
    web_order_id = Column(String)
    operator = Column(String)
    computer_name = Column(String)


class IngestionRun(Base):
    __tablename__ = "ingestion_runs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    run_at = Column(DateTime, default=lambda: datetime.now(UTC))
    files_processed = Column(Integer)
    records_ingested = Column(Integer)
    errors = Column(Integer)


class ProcessedFile(Base):
    """Tracks which remote files have already been ingested — lives in the
    database rather than a local JSON checkpoint file specifically so this
    survives across ephemeral environments like GitHub Actions runners."""
    __tablename__ = "processed_files"

    remote_path = Column(String, primary_key=True)
    processed_at = Column(DateTime, default=lambda: datetime.now(UTC))


class QuarantinedFile(Base):
    """Tracks repeated validation failures per file, for the 3-attempts
    escalation logic — same reasoning as ProcessedFile above."""
    __tablename__ = "quarantined_files"

    remote_path = Column(String, primary_key=True)
    attempts = Column(Integer, default=0)
    last_error = Column(String)


class EmployeeHours(Base):
    """One row per employee per reporting period (currently weekly).
    Composite key on (employee_name, period_end_date) — a NEW file each
    week produces new rows, building real week-over-week history, rather
    than overwriting a single 'current' total.

    period_start_date / period_end_date are currently DERIVED (best-effort,
    see derive_period() in krystal_ingestion_job.py), not read from the file
    itself — the file doesn't carry an explicit date range yet. Swap that
    logic out once it does; nothing else here needs to change when it does,
    since the period fields are already first-class columns."""
    __tablename__ = "employee_hours"
    __table_args__ = (PrimaryKeyConstraint("employee_name", "period_end_date"),)

    employee_name = Column(String, nullable=False)
    period_end_date = Column(String, nullable=False)
    period_start_date = Column(String)
    total_hours = Column(Float, nullable=False)
    hourly_rate = Column(Float)
    salary = Column(Float)
    source_file = Column(String)
    ingested_at = Column(DateTime, default=lambda: datetime.now(UTC))


def init_db():
    """Creates tables if they don't exist yet. Safe to call every time."""
    Base.metadata.create_all(engine)


def get_session():
    return SessionLocal()

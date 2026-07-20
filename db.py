"""
Shared database layer — the ONE definition of the orders schema, used by
both krystal_ingestion_job.py (writes) and api_server.py (reads). Having a
single shared definition, rather than each script defining its own copy of
the schema, is what prevents them quietly drifting apart over time.

Defaults to a local SQLite file (zero setup, good for testing). Point
DATABASE_URL at a real Postgres instance for production — nothing else in
this file needs to change; SQLAlchemy handles the difference.

    # Local testing (default, no setup needed):
    #   uses sqlite:///krystal_passline.db

    # Production, e.g.:
    #   export DATABASE_URL="postgresql://user:password@host:5432/passline"
"""

import os
from datetime import datetime

from sqlalchemy import create_engine, Column, String, Float, Integer, DateTime
from sqlalchemy.orm import declarative_base, sessionmaker

DATABASE_URL = os.environ.get("DATABASE_URL", "sqlite:///krystal_passline.db")

# SQLite needs this specific connect_arg for multi-threaded access (the API
# server handles requests on different threads); Postgres doesn't need it and
# ignores extra connect_args it doesn't recognize being passed only when sqlite.
connect_args = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}
engine = create_engine(DATABASE_URL, connect_args=connect_args)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()


class Order(Base):
    __tablename__ = "orders"

    order_no = Column(String, primary_key=True)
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
    run_at = Column(DateTime, default=datetime.utcnow)
    files_processed = Column(Integer)
    records_ingested = Column(Integer)
    errors = Column(Integer)


class ProcessedFile(Base):
    """Tracks which remote files have already been ingested — lives in the
    database rather than a local JSON checkpoint file specifically so this
    survives across ephemeral environments like GitHub Actions runners,
    where no local file persists between scheduled runs."""
    __tablename__ = "processed_files"

    remote_path = Column(String, primary_key=True)
    processed_at = Column(DateTime, default=datetime.utcnow)


class QuarantinedFile(Base):
    """Tracks repeated validation failures per file, for the 3-attempts
    escalation logic — same reasoning as ProcessedFile above."""
    __tablename__ = "quarantined_files"

    remote_path = Column(String, primary_key=True)
    attempts = Column(Integer, default=0)
    last_error = Column(String)


def init_db():
    """Creates tables if they don't exist yet. Safe to call every time —
    it's a no-op if the schema is already there."""
    Base.metadata.create_all(engine)


def get_session():
    return SessionLocal()

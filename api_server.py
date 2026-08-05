"""
API server — the layer a deployed dashboard would actually talk to. Reads
from the exact same database/schema (db.py) that krystal_ingestion_job.py
writes to. Never touches Krystal directly; only ever reads what's already
been ingested.

Run locally:
    uvicorn api_server:app --reload --port 8000

Then visit http://localhost:8000/docs for interactive API documentation
(FastAPI generates this automatically).
"""

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import func

from db import init_db, get_session, Order, IngestionRun, EmployeeHours

app = FastAPI(title="Passline API", version="0.1.0")

# Wide open for now since the dashboard isn't deployed anywhere specific yet.
# Before going live, this should be locked down to the dashboard's real
# deployed domain — and per the auth gap flagged earlier, real authentication
# needs to sit in front of this too, not just CORS.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)


@app.on_event("startup")
def on_startup():
    init_db()


@app.get("/api/health")
def health():
    return {"status": "ok"}


@app.get("/api/summary")
def summary():
    session = get_session()
    try:
        total_revenue = session.query(func.coalesce(func.sum(Order.total), 0)).scalar()
        order_count = session.query(func.count(Order.order_no)).scalar()
        avg_order = (total_revenue / order_count) if order_count else 0
        unpaid_count, unpaid_total = session.query(
            func.count(Order.order_no), func.coalesce(func.sum(Order.total), 0)
        ).filter(Order.pay_status == "NOT PAID").one()

        last_run = session.query(IngestionRun).order_by(IngestionRun.run_at.desc()).first()

        return {
            "total_revenue": round(total_revenue, 2),
            "order_count": order_count,
            "avg_order": round(avg_order, 2),
            "unpaid_count": unpaid_count,
            "unpaid_total": round(unpaid_total, 2),
            "last_synced": last_run.run_at.isoformat() if last_run else None,
        }
    finally:
        session.close()


@app.get("/api/order-mix")
def order_mix():
    session = get_session()
    try:
        by_type = session.query(
            Order.order_type, func.count(Order.order_no), func.coalesce(func.sum(Order.total), 0)
        ).group_by(Order.order_type).all()
        by_payment = session.query(
            Order.payment_type, func.count(Order.order_no), func.coalesce(func.sum(Order.total), 0)
        ).group_by(Order.payment_type).all()
        return {
            "by_order_type": [{"type": t, "count": c, "revenue": round(v, 2)} for t, c, v in by_type],
            "by_payment_type": [{"type": t, "count": c, "revenue": round(v, 2)} for t, c, v in by_payment],
        }
    finally:
        session.close()


@app.get("/api/revenue-by-day")
def revenue_by_day():
    session = get_session()
    try:
        rows = session.query(
            Order.date, func.count(Order.order_no), func.coalesce(func.sum(Order.total), 0)
        ).group_by(Order.date).order_by(Order.date).all()
        return [{"date": d, "orders": c, "revenue": round(v, 2)} for d, c, v in rows]
    finally:
        session.close()


@app.get("/api/orders")
def orders(limit: int = 100):
    session = get_session()
    try:
        rows = session.query(Order).order_by(Order.date.desc()).limit(min(limit, 1000)).all()
        return [
            {
                "order_no": o.order_no, "date": o.date, "order_type": o.order_type,
                "pay_status": o.pay_status, "payment_type": o.payment_type, "total": o.total,
            }
            for o in rows
        ]
    finally:
        session.close()


@app.get("/api/employee-summary")
def employee_summary():
    session = get_session()
    try:
        latest = session.query(EmployeeHours).order_by(EmployeeHours.period_end_date.desc()).first()
        if not latest:
            return {"has_data": False, "period_start": None, "period_end": None, "total_hours": 0, "total_salary": 0, "employee_count": 0, "employees": []}

        period_end = latest.period_end_date
        rows = (
            session.query(EmployeeHours)
            .filter(EmployeeHours.period_end_date == period_end)
            .order_by(EmployeeHours.total_hours.desc())
            .all()
        )
        return {
            "has_data": True,
            "period_start": rows[0].period_start_date,
            "period_end": period_end,
            "total_hours": round(sum(r.total_hours for r in rows), 1),
            "total_salary": round(sum(r.salary for r in rows), 2),
            "employee_count": len(rows),
            "employees": [
                {"name": r.employee_name, "hours": r.total_hours, "hourly_rate": r.hourly_rate, "salary": r.salary}
                for r in rows
            ],
        }
    finally:
        session.close()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)

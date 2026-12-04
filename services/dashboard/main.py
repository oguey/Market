"""Dashboard service — serves the real-time figures computed by Spark Structured Streaming.

Kafka (market.orders, market.stock) -> Spark (windows, state, alerts) -> PostgreSQL schema `analytics`
-> this API -> the Overview and Logistics tabs. The service only *reads* (role dashboard_svc, SELECT only)
and calls no other service: every number on screen comes from the stream, nothing is computed in the browser.
"""
import os
from contextlib import asynccontextmanager
from datetime import datetime

from fastapi import Depends, FastAPI, Query
from prometheus_client import Gauge
from pydantic import BaseModel

from common import observability
from common.auth import require_roles
from common.db import dsn_for, make_pool, ping

TIMEZONE = os.getenv("DASHBOARD_TIMEZONE", "Europe/Paris")  # "today" = the business day in Paris
LOW_STOCK_THRESHOLD = int(os.getenv("LOW_STOCK_THRESHOLD", "5"))
SATURATION_THRESHOLD = 0.90
ACTIVE_ALERT_MINUTES = 30

# Indicators of the brief's role table (C2.4): data freshness < 60 s, event -> screen latency p95 < 5 s.
FRESHNESS = Gauge("market_dashboard_data_freshness_seconds",
                  "Age of the most recent streaming aggregate served by the dashboard")
_freshness_source = [lambda: float("nan")]
FRESHNESS.set_function(lambda: _freshness_source[0]())


class HourCount(BaseModel):
    hour: datetime
    orders: int


class LowStock(BaseModel):
    product_id: int
    product_total: int


class Alert(BaseModel):
    alert_type: str
    entity: str
    window_start: datetime
    value: float
    threshold: float
    detail: str | None
    detected_at: datetime


class Summary(BaseModel):
    day: str
    orders: int                 # orders created today (one "pending" event per order)
    paid_orders: int
    failed_payments: int
    revenue_cents: int          # paid orders only
    avg_basket_cents: int
    out_of_stock_rate: float    # share of tracked products with no stock left
    hourly: list[HourCount]
    low_stock: list[LowStock]
    alerts: list[Alert]
    freshness_seconds: float | None  # None until the stream has produced something
    generated_at: datetime


class WarehouseFill(BaseModel):
    warehouse_id: int
    warehouse_name: str | None
    stored_units: int
    capacity_units: int
    fill_rate: float
    status: str                 # normal | near_saturation
    event_time: datetime
    updated_at: datetime
    latency_ms: int             # event time -> value available to the screen


def _summary(conn) -> dict:
    tz = {"tz": TIMEZONE}
    day = "date_trunc('day', now() AT TIME ZONE %(tz)s) AT TIME ZONE %(tz)s"
    totals = conn.execute(f"""
        SELECT COALESCE(SUM(orders) FILTER (WHERE status = 'pending'), 0)::int           AS orders,
               COALESCE(SUM(orders) FILTER (WHERE status = 'paid'), 0)::int              AS paid_orders,
               COALESCE(SUM(orders) FILTER (WHERE status = 'payment_failed'), 0)::int    AS failed_payments,
               COALESCE(SUM(amount_cents) FILTER (WHERE status = 'paid'), 0)::bigint     AS revenue_cents,
               to_char({day}, 'YYYY-MM-DD')                                              AS day
        FROM analytics.order_windows WHERE window_start >= {day}""", tz).fetchone()
    totals["avg_basket_cents"] = totals["revenue_cents"] // totals["paid_orders"] if totals["paid_orders"] else 0

    totals["hourly"] = conn.execute(f"""
        SELECT date_trunc('hour', window_start AT TIME ZONE %(tz)s) AT TIME ZONE %(tz)s AS hour,
               SUM(orders)::int AS orders
        FROM analytics.order_windows WHERE status = 'pending' AND window_start >= {day}
        GROUP BY 1 ORDER BY 1""", tz).fetchall()

    stock = conn.execute("SELECT COUNT(*) AS tracked, COUNT(*) FILTER (WHERE product_total = 0) AS empty "
                         "FROM analytics.product_stock").fetchone()
    totals["out_of_stock_rate"] = round(stock["empty"] / stock["tracked"], 4) if stock["tracked"] else 0.0
    totals["low_stock"] = conn.execute(
        "SELECT product_id, product_total FROM analytics.product_stock WHERE product_total <= %s "
        "ORDER BY product_total, product_id LIMIT 20", (LOW_STOCK_THRESHOLD,)).fetchall()
    totals["alerts"] = _alerts(conn, ACTIVE_ALERT_MINUTES, 20)
    totals["freshness_seconds"] = _freshness(conn)
    totals["generated_at"] = conn.execute("SELECT now() AS t").fetchone()["t"]
    return totals


def _alerts(conn, minutes: int, limit: int) -> list[dict]:
    return conn.execute(
        "SELECT alert_type, entity, window_start, value, threshold, detail, detected_at FROM analytics.alerts "
        "WHERE detected_at >= now() - make_interval(mins => %s) ORDER BY detected_at DESC LIMIT %s",
        (minutes, limit)).fetchall()


def _freshness(conn) -> float | None:
    row = conn.execute("""SELECT EXTRACT(EPOCH FROM now() - GREATEST(
                              (SELECT MAX(updated_at) FROM analytics.order_windows),
                              (SELECT MAX(updated_at) FROM analytics.warehouse_fill)))::float AS age""").fetchone()
    return row["age"]


def create_app(dsn: str | None = None) -> FastAPI:
    pool = make_pool(dsn or dsn_for("dashboard_svc", "DASHBOARD_DB_PASSWORD"))

    def freshness_metric() -> float:
        try:
            with pool.connection(timeout=1) as conn:
                age = _freshness(conn)
            return float("nan") if age is None else age
        except Exception:
            return float("nan")

    @asynccontextmanager
    async def lifespan(_):
        pool.open()
        _freshness_source[0] = freshness_metric
        yield
        pool.close()

    app = FastAPI(title="Market - Dashboard", version="1.0.0", lifespan=lifespan,
                  description="Real-time figures computed by Spark Structured Streaming from the Kafka events.")
    observability.setup(app, "dashboard", lambda: ping(pool))

    @app.get("/v1/dashboard/summary", response_model=Summary, tags=["dashboard"])
    def summary(_=Depends(require_roles("admin", "catalog_manager", "analyst", "logistics"))):
        """Today's figures, orders per hour, low stock and active alerts (Overview tab)."""
        with pool.connection() as conn:
            return _summary(conn)

    @app.get("/v1/dashboard/warehouses", response_model=list[WarehouseFill], tags=["dashboard"])
    def warehouses(_=Depends(require_roles("admin", "analyst", "logistics"))):
        """Fill rate of each warehouse, computed from the market.stock stream (Logistics tab)."""
        with pool.connection() as conn:
            rows = conn.execute(
                "SELECT warehouse_id, warehouse_name, stored_units, capacity_units, fill_rate::float AS fill_rate, "
                "event_time, updated_at, "
                "GREATEST(0, EXTRACT(EPOCH FROM updated_at - event_time) * 1000)::int AS latency_ms "
                "FROM analytics.warehouse_fill ORDER BY warehouse_id").fetchall()
        for r in rows:
            r["status"] = "near_saturation" if r["fill_rate"] >= SATURATION_THRESHOLD else "normal"
        return rows

    @app.get("/v1/dashboard/alerts", response_model=list[Alert], tags=["dashboard"])
    def alerts(minutes: int = Query(60, ge=1, le=7 * 24 * 60), limit: int = Query(50, ge=1, le=500),
               _=Depends(require_roles("admin", "catalog_manager", "analyst", "logistics"))):
        """Alerts raised by the stream (payment failures, order spike, low stock, saturated warehouse)."""
        with pool.connection() as conn:
            return _alerts(conn, minutes, limit)

    return app

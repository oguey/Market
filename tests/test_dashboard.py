"""Dashboard API: serves what Spark wrote in the analytics schema, read-only, with the rights matrix."""
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest
from fastapi.testclient import TestClient

from conftest import token

ANALYST, LOG, CAT = token("analyst"), token("logistics"), token("catalog_manager")


@pytest.fixture
def dashboard(pg):
    from dashboard.main import create_app
    with TestClient(create_app(pg["role"]("dashboard_svc"))) as client:
        yield client


@pytest.fixture
def windows(sql):
    def add(minutes_ago, status, orders, cents):
        sql("INSERT INTO analytics.order_windows (window_start, window_end, status, orders, amount_cents) "
            "VALUES (date_trunc('minute', now()) - make_interval(mins => %s), "
            "date_trunc('minute', now()) - make_interval(mins => %s) + interval '1 minute', %s, %s, %s)",
            (minutes_ago, minutes_ago, status, orders, cents))
    return add


def test_summary_figures_come_from_the_stream(dashboard, windows, sql):
    windows(0, "pending", 3, 30000)
    windows(0, "paid", 2, 15980)
    windows(0, "payment_failed", 1, 23970)
    windows(60 * 24 * 3, "paid", 50, 999999)  # three days ago: not today
    sql("INSERT INTO analytics.product_stock VALUES (1, 0, now()), (2, 3, now()), (3, 40, now()), (4, 10, now())")
    sql("INSERT INTO analytics.alerts (alert_type, entity, window_start, value, threshold) "
        "VALUES ('payment_failure_spike', 'orders', date_trunc('minute', now()), 3, 3)")
    body = dashboard.get("/v1/dashboard/summary", headers=ANALYST).json()
    assert (body["orders"], body["paid_orders"], body["failed_payments"]) == (3, 2, 1)
    assert body["revenue_cents"] == 15980 and body["avg_basket_cents"] == 7990
    assert body["out_of_stock_rate"] == 0.25
    assert [p["product_id"] for p in body["low_stock"]] == [1, 2]
    assert body["alerts"][0]["alert_type"] == "payment_failure_spike"
    assert sum(h["orders"] for h in body["hourly"]) == 3
    assert 0 <= body["freshness_seconds"] < 60
    assert body["day"] == datetime.now(ZoneInfo("Europe/Paris")).date().isoformat()  # not the UTC date


def test_empty_stream_gives_zeroes_not_errors(dashboard):
    body = dashboard.get("/v1/dashboard/summary", headers=CAT).json()
    assert body["orders"] == 0 and body["avg_basket_cents"] == 0 and body["freshness_seconds"] is None


def test_warehouse_fill_and_saturation_status(dashboard, sql):
    sql("INSERT INTO analytics.warehouse_fill (warehouse_id, warehouse_name, stored_units, capacity_units, fill_rate, "
        "event_time, updated_at) VALUES (1, 'Paris-Nord', 9200, 10000, 0.92, now() - interval '2 s', now()), "
        "(2, 'Lyon-Est', 100, 5000, 0.02, now(), now())")
    rows = dashboard.get("/v1/dashboard/warehouses", headers=LOG).json()
    assert [r["status"] for r in rows] == ["near_saturation", "normal"]
    assert rows[0]["warehouse_name"] == "Paris-Nord" and 1500 <= rows[0]["latency_ms"] <= 3000


def test_rights_matrix(dashboard):
    assert dashboard.get("/v1/dashboard/summary").status_code == 401
    assert dashboard.get("/v1/dashboard/summary", headers=token("service_account")).status_code == 403
    assert dashboard.get("/v1/dashboard/warehouses", headers=CAT).status_code == 403
    assert dashboard.get("/v1/dashboard/alerts", headers=CAT).status_code == 200


def test_freshness_is_exported_to_prometheus(dashboard, windows):
    windows(0, "paid", 1, 100)
    metrics = dashboard.get("/metrics").text
    line = next(l for l in metrics.splitlines() if l.startswith("market_dashboard_data_freshness_seconds"))
    assert float(line.split()[-1]) < 60


def test_health_gauge_follows_the_health_check(dashboard):
    line = next(l for l in dashboard.get("/metrics").text.splitlines()
                if l.startswith('service_health{service="dashboard"}'))
    assert float(line.split()[-1]) == 1.0

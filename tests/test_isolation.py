"""Volet 1 rule: each service has its own PostgreSQL role and can never read another service's tables."""
import psycopg
import pytest

OWN = {"orders_svc": "orders.orders", "inventory_svc": "inventory.stock", "payments_svc": "payments.payments"}


@pytest.mark.parametrize("role", OWN)
def test_service_reads_only_its_schema(pg, role):
    with psycopg.connect(pg["role"](role), autocommit=True) as conn:
        conn.execute(f"SELECT 1 FROM {OWN[role]} LIMIT 1")
        for other_role, table in OWN.items():
            if other_role != role:
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    conn.execute(f"SELECT 1 FROM {table} LIMIT 1")


def test_analytics_is_written_by_streaming_and_read_only_for_dashboard(pg):
    insert = ("INSERT INTO analytics.order_windows (window_start, window_end, status, orders, amount_cents) "
              "VALUES (now(), now(), 'paid', 1, 100)")
    with psycopg.connect(pg["role"]("streaming_svc"), autocommit=True) as conn:
        conn.execute(insert)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("DELETE FROM analytics.order_windows")  # upsert only: history is never erased
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT 1 FROM orders.orders LIMIT 1")
    with psycopg.connect(pg["role"]("dashboard_svc"), autocommit=True) as conn:
        assert conn.execute("SELECT count(*) FROM analytics.order_windows").fetchone()[0] == 1
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(insert)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT 1 FROM inventory.stock LIMIT 1")
    with psycopg.connect(pg["role"]("orders_svc"), autocommit=True) as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT 1 FROM analytics.alerts LIMIT 1")

"""GET /v1/orders/stats/daily: orders and revenue per Paris business day, days without orders included."""
from conftest import token


def test_daily_stats_over_seven_days(make_orders, sql):
    orders, _ = make_orders()
    sql("INSERT INTO orders.customers (name, email) VALUES ('Nora', 'nora@client.test')")
    rows = [(0, "paid", 7490), (0, "payment_failed", 22470), (2, "delivered", 2990), (2, "delivered", 990),
            (6, "cancelled", 2490), (9, "delivered", 99999)]  # 9 days ago: outside the 7-day window
    for days_ago, status, cents in rows:
        sql("INSERT INTO orders.orders (customer_id, status, total_cents, created_at) "
            "VALUES (1, %s, %s, date_trunc('day', now() AT TIME ZONE 'Europe/Paris') AT TIME ZONE 'Europe/Paris' "
            "- make_interval(days => %s) + interval '12 hours')", (status, cents, days_ago))
    body = orders.get("/v1/orders/stats/daily?days=7", headers=token("analyst")).json()
    assert len(body) == 7 and body[0]["day"] < body[-1]["day"]
    today, two_days, six_days = body[-1], body[-3], body[0]
    assert (today["orders"], today["paid_orders"], today["failed_payments"], today["revenue_cents"]) == (2, 1, 1, 7490)
    assert (two_days["orders"], two_days["revenue_cents"]) == (2, 3980)
    assert (six_days["orders"], six_days["revenue_cents"]) == (1, 0)  # cancelled: counted, no revenue
    assert sum(d["orders"] for d in body) == 5 and body[-2]["orders"] == 0  # empty day returned with zeros


def test_daily_stats_rights(make_orders):
    orders, _ = make_orders()
    assert orders.get("/v1/orders/stats/daily").status_code == 401
    assert orders.get("/v1/orders/stats/daily", headers=token("catalog_manager")).status_code == 403
    assert orders.get("/v1/orders/stats/daily?days=500", headers=token("admin")).status_code == 422

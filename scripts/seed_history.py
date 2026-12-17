"""Realistic order history over the last N days, so the console, the lake and the jury see a living shop.

    python scripts/seed_history.py              # 90 days, ~2 500 orders (default)
    python scripts/seed_history.py --days 120   # longer history
    python scripts/seed_history.py --clean      # remove everything this script created

What it generates (reproducible with --seed):
- ~150 customers with French names; a few loyal regulars buy often, most buy once or twice.
- Daily volume with a slow growth trend, busier weekends, a Black Friday spike (x4) and Cyber Monday (x2.5),
  a pre-Christmas rush; orders peak at lunch time and in the evening.
- Baskets of 1-3 lines, popular products more often, prices read from the real catalog (GraphQL) at run time.
- Statuses that follow the platform's rules: a basket over 200 EUR is refused by the payments service
  (payment_failed), ~1.5 % are cancelled (out of stock, no payment), older orders are delivered, recent ones
  are paid or in preparation. Every paid or refused order has its payment row.

Past orders are written straight into PostgreSQL as the database owner (like the init scripts): the services
cannot create orders in the past. Today is left alone, so the real-time figures stay those of the live demo.
Every row is tagged (idempotency_key 'history-...', emails @client.test), so --clean removes exactly these.
"""
import argparse
import math
import random
import sys
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))
from demo import call, env, login  # noqa: E402

PARIS = ZoneInfo("Europe/Paris")
PAYMENT_LIMIT_CENTS = 20_000  # the payments service refuses above 200 EUR
FIRST = ["Léa", "Hugo", "Inès", "Lucas", "Chloé", "Nathan", "Manon", "Yanis", "Camille", "Adam", "Sarah", "Théo",
         "Jade", "Rayan", "Emma", "Louis", "Lina", "Gabriel", "Zoé", "Mehdi", "Clara", "Noah", "Amira", "Jules",
         "Anaïs", "Karim", "Julie", "Enzo", "Sofia", "Malik", "Laura", "Tom", "Nora", "Bilal", "Lucie", "Samuel"]
LAST = ["Martin", "Bernard", "Dubois", "Thomas", "Robert", "Richard", "Petit", "Durand", "Leroy", "Moreau",
        "Simon", "Laurent", "Lefebvre", "Michel", "Garcia", "David", "Bertrand", "Roux", "Vincent", "Fournier",
        "Morel", "Girard", "Andre", "Mercier", "Benali", "Haddad", "Nguyen", "Diallo", "Traoré", "Lopez"]
HOUR_WEIGHTS = [1, 0.5, 0.3, 0.2, 0.2, 0.3, 0.8, 1.6, 2.4, 2.6, 2.8, 3.4,
                4.6, 4.2, 3.0, 2.6, 2.8, 3.4, 4.4, 5.6, 6.2, 5.4, 3.6, 2.0]


def special_day_factor(d: date) -> float:
    nov_last_thursday = max(date(d.year, 11, day) for day in range(22, 29) if date(d.year, 11, day).weekday() == 3)
    black_friday = nov_last_thursday + timedelta(days=1)
    if d == black_friday:
        return 4.0
    if d == black_friday + timedelta(days=3):        # Cyber Monday
        return 2.5
    if black_friday - timedelta(days=3) <= d < black_friday + timedelta(days=3):
        return 1.5                                    # the week around Black Friday
    if date(d.year, 12, 10) <= d <= date(d.year, 12, 22):
        return 1.4                                    # Christmas gifts
    if d.month == 1 and d.day <= 15:
        return 1.6                                    # New Year's resolutions
    return 1.0


def daily_orders(d: date, start: date, days: int, rng: random.Random) -> int:
    trend = 16 + 12 * ((d - start).days / max(days, 1))          # ~16/day three months ago -> ~28/day now
    weekday = {0: 1.1, 4: 1.15, 5: 1.35, 6: 1.25}.get(d.weekday(), 1.0)
    mean = trend * weekday * special_day_factor(d)
    return max(0, round(rng.gauss(mean, math.sqrt(mean))))


def popularity(product: dict) -> float:
    text = f"{product['category']} {product['name']}".lower()
    for keys, weight in ((("whey", "protéin", "protein", "prot"), 6), (("créatine", "creatine"), 4),
                         (("barre", "snack", "bar"), 3.5), (("vitamin", "oméga", "omega", "multi"), 2.5),
                         (("pre-workout", "pré-entraînement", "booster"), 2.5), (("shaker", "accessoire"), 1.5)):
        if any(k in text for k in keys):
            return weight
    return 2.0


def products_from_catalog() -> list[dict]:
    token = login("admin")
    status, body = call("POST", "/api/catalog/graphql",
                        {"query": "{ products(limit: 200, status: active) { productId name category priceCents } }"}, token)
    products = (body or {}).get("data", {}).get("products") or []
    if status != 200 or not products:
        sys.exit("No active product in the catalog: run `python3 scripts/demo.py seed` first.")
    return products


def connect():
    return psycopg.connect(host="localhost", port=5432, dbname=env("POSTGRES_DB"), user=env("POSTGRES_USER"),
                           password=env("POSTGRES_PASSWORD"))


def clean(conn) -> None:
    with conn.transaction():
        ids = [r[0] for r in conn.execute("SELECT id FROM orders.orders WHERE idempotency_key LIKE 'history-%'")]
        conn.execute("DELETE FROM payments.payments WHERE order_id = ANY(%s)", (ids,))
        conn.execute("DELETE FROM orders.orders WHERE id = ANY(%s)", (ids,))  # lines go with ON DELETE CASCADE
        n = conn.execute("DELETE FROM orders.customers c WHERE email LIKE '%%@client.test' AND NOT EXISTS "
                         "(SELECT 1 FROM orders.orders o WHERE o.customer_id = c.id)").rowcount
    print(f"Removed {len(ids)} historical orders and {n} customers.")


def generate(conn, days: int, n_customers: int, rng: random.Random) -> None:
    products = products_from_catalog()
    weights = [popularity(p) for p in products]
    today = datetime.now(PARIS).date()
    start = today - timedelta(days=days)

    with conn.transaction():
        if conn.execute("SELECT 1 FROM orders.orders WHERE idempotency_key LIKE 'history-%' LIMIT 1").fetchone():
            sys.exit("History already present: run with --clean first.")
        names = set()
        while len(names) < n_customers:
            names.add((rng.choice(FIRST), rng.choice(LAST)))
        customer_ids, loyalty = [], []
        for first, last in sorted(names):
            email = f"{first}.{last}".lower().translate(str.maketrans("éèëïîôçâàü", "eeeiiocaau")) + "@client.test"
            cid = conn.execute("INSERT INTO orders.customers (name, email) VALUES (%s, %s) "
                               "ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name RETURNING id",
                               (f"{first} {last}", email)).fetchone()[0]
            customer_ids.append(cid)
            loyalty.append(rng.paretovariate(1.3))   # a few regulars, many occasional buyers

        n_orders = n_failed = n_cancelled = revenue = 0
        busiest = (None, 0)
        now = datetime.now(timezone.utc)
        for offset in range(days, 0, -1):                     # from `days` ago to yesterday, never today
            d = today - timedelta(days=offset)
            count = daily_orders(d, start, days, rng)
            if count > busiest[1]:
                busiest = (d, count)
            for _ in range(count):
                hour = rng.choices(range(24), HOUR_WEIGHTS)[0]
                created = datetime(d.year, d.month, d.day, hour, rng.randrange(60), rng.randrange(60),
                                   tzinfo=PARIS).astimezone(timezone.utc)
                lines = {}
                for _ in range(rng.choices((1, 2, 3), (60, 30, 10))[0]):
                    p = rng.choices(products, weights)[0]
                    qty = rng.choices((1, 2, 3), (75, 20, 5))[0]
                    lines[p["productId"]] = (lines.get(p["productId"], (0, p))[0] + qty, p)
                total = sum(q * p["priceCents"] for q, p in lines.values())
                age_days = (now - created).total_seconds() / 86400
                if total > PAYMENT_LIMIT_CENTS:
                    status = "payment_failed"
                elif rng.random() < 0.015:
                    status = "cancelled"
                elif age_days > 4:
                    status = "delivered" if rng.random() < 0.98 else "preparing"
                elif age_days > 1:
                    status = "preparing"
                else:
                    status = "paid"
                customer = rng.choices(customer_ids, loyalty)[0]
                oid = conn.execute(
                    "INSERT INTO orders.orders (customer_id, status, total_cents, created_at, idempotency_key) "
                    "VALUES (%s, %s, %s, %s, %s) RETURNING id",
                    (customer, status, total, created, f"history-{uuid.UUID(int=rng.getrandbits(128))}")).fetchone()[0]
                conn.cursor().executemany(
                    "INSERT INTO orders.order_items (order_id, product_id, quantity, unit_price_cents) VALUES (%s, %s, %s, %s)",
                    [(oid, pid, q, p["priceCents"]) for pid, (q, p) in lines.items()])
                if status != "cancelled":                      # cancelled = out of stock, before any payment
                    conn.execute("INSERT INTO payments.payments (order_id, amount_cents, status, created_at) "
                                 "VALUES (%s, %s, %s, %s)",
                                 (oid, total, "failed" if status == "payment_failed" else "succeeded",
                                  created + timedelta(seconds=rng.randint(1, 4))))
                n_orders += 1
                n_failed += status == "payment_failed"
                n_cancelled += status == "cancelled"
                revenue += 0 if status in ("payment_failed", "cancelled") else total

    print(f"Created {n_orders} orders over {days} days ({start} -> {today - timedelta(days=1)}) "
          f"for {len(customer_ids)} customers, from {len(products)} catalog products.")
    print(f"  revenue {revenue / 100:,.2f} EUR · {n_failed} refused payments (> 200 EUR) · {n_cancelled} cancelled")
    print(f"  busiest day: {busiest[0]} with {busiest[1]} orders")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--days", type=int, default=90)
    parser.add_argument("--customers", type=int, default=150)
    parser.add_argument("--seed", type=int, default=2026, help="same seed = same history")
    parser.add_argument("--clean", action="store_true", help="remove the generated history and stop")
    args = parser.parse_args()
    with connect() as conn:
        if args.clean:
            clean(conn)
        else:
            generate(conn, args.days, args.customers, random.Random(args.seed))


if __name__ == "__main__":
    main()

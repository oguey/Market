"""Couche de service du temps reel : ecriture des resultats du streaming dans PostgreSQL (schema analytics).

Toutes les ecritures sont des UPSERT : rejouer un micro-lot apres une panne reecrit les memes valeurs
(idempotence), ce qui donne l'exactly-once "en effet" sur ce que voit l'ecran. Les etats (entrepot, produit)
ne sont remplaces que par un evenement plus recent : un evenement en retard ne recule jamais l'affichage.
Le job se connecte avec le role streaming_svc (INSERT/UPDATE sur analytics uniquement).
"""
import os
from datetime import datetime, timezone

ORDER_WINDOWS = """
INSERT INTO analytics.order_windows (window_start, window_end, status, orders, amount_cents, updated_at)
VALUES (%(window_start)s, %(window_end)s, %(status)s, %(orders)s, %(amount_cents)s, now())
ON CONFLICT (window_start, status) DO UPDATE
   SET orders = EXCLUDED.orders, amount_cents = EXCLUDED.amount_cents, updated_at = now()"""

ALERTS = """
INSERT INTO analytics.alerts (alert_type, entity, window_start, value, threshold, detail)
VALUES (%(alert_type)s, %(entity)s, %(window_start)s, %(value)s, %(threshold)s, %(detail)s)
ON CONFLICT (alert_type, entity, window_start) DO UPDATE
   SET value = GREATEST(analytics.alerts.value, EXCLUDED.value), detail = EXCLUDED.detail"""

WAREHOUSE_FILL = """
INSERT INTO analytics.warehouse_fill
       (warehouse_id, warehouse_name, stored_units, capacity_units, fill_rate, event_time, updated_at)
VALUES (%(warehouse_id)s, %(warehouse_name)s, %(stored_units)s, %(capacity_units)s, %(fill_rate)s,
        %(occurred_at)s, now())
ON CONFLICT (warehouse_id) DO UPDATE
   SET warehouse_name = EXCLUDED.warehouse_name, stored_units = EXCLUDED.stored_units,
       capacity_units = EXCLUDED.capacity_units, fill_rate = EXCLUDED.fill_rate,
       event_time = EXCLUDED.event_time, updated_at = now()
 WHERE analytics.warehouse_fill.event_time <= EXCLUDED.event_time"""

PRODUCT_STOCK = """
INSERT INTO analytics.product_stock (product_id, product_total, event_time, updated_at)
VALUES (%(product_id)s, %(product_total)s, %(occurred_at)s, now())
ON CONFLICT (product_id) DO UPDATE
   SET product_total = EXCLUDED.product_total, event_time = EXCLUDED.event_time, updated_at = now()
 WHERE analytics.product_stock.event_time <= EXCLUDED.event_time"""


def dsn() -> str:
    from psycopg.conninfo import make_conninfo
    return make_conninfo(host=os.getenv("POSTGRES_HOST", "postgres"), port=os.getenv("POSTGRES_PORT", "5432"),
                         dbname=os.getenv("POSTGRES_DB", "market"), user="streaming_svc",
                         password=os.getenv("STREAMING_DB_PASSWORD", ""))


def _utc(row: dict) -> dict:
    """Spark rend des datetimes "naifs" exprimes en UTC (session en UTC) : on les rend explicites pour PostgreSQL."""
    return {k: v.replace(tzinfo=timezone.utc) if isinstance(v, datetime) and v.tzinfo is None else v
            for k, v in row.items()}


def write(statements: list[tuple[str, list[dict]]], conninfo: str | None = None) -> None:
    """Executes every upsert of one micro-batch in a single transaction (all or nothing)."""
    statements = [(sql, [_utc(r) for r in rows]) for sql, rows in statements if rows]
    if not statements:
        return
    import psycopg
    with psycopg.connect(conninfo or dsn(), connect_timeout=5) as conn, conn.transaction():
        with conn.cursor() as cur:
            for sql, rows in statements:
                cur.executemany(sql, rows)

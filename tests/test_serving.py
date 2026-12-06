"""Streaming -> PostgreSQL serving layer: replaying a micro-batch changes nothing, a late event never wins."""
import os
import sys
from datetime import datetime, timedelta

import psycopg
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lake", "spark"))
import serving  # noqa: E402

T0 = datetime(2026, 12, 4, 10, 0, 0)  # naive UTC, as Spark returns it


@pytest.fixture
def write(pg):
    return lambda statements: serving.write(statements, pg["role"]("streaming_svc"))


def window(status, orders, cents, start=T0):
    return {"window_start": start, "window_end": start + timedelta(minutes=1), "status": status,
            "orders": orders, "amount_cents": cents}


def test_replayed_batch_is_idempotent(write, sql):
    batch = [(serving.ORDER_WINDOWS, [window("paid", 2, 1000)]),
             (serving.ALERTS, [{"alert_type": "order_spike", "entity": "orders", "window_start": T0,
                                "value": 12, "threshold": 10, "detail": "x"}])]
    write(batch)
    write(batch)  # Spark replays the last batch after a crash
    assert sql("SELECT orders, amount_cents FROM analytics.order_windows") == [(2, 1000)]
    assert sql("SELECT count(*) FROM analytics.alerts") == [(1,)]


def test_update_mode_overwrites_the_window_with_the_new_aggregate(write, sql):
    write([(serving.ORDER_WINDOWS, [window("paid", 2, 1000)])])
    write([(serving.ORDER_WINDOWS, [window("paid", 3, 1500)])])
    assert sql("SELECT orders, amount_cents FROM analytics.order_windows") == [(3, 1500)]


def test_timestamps_are_stored_as_utc(write, sql):
    write([(serving.ORDER_WINDOWS, [window("paid", 1, 100)])])
    assert sql("SELECT to_char(window_start AT TIME ZONE 'UTC', 'HH24:MI') FROM analytics.order_windows") == [("10:00",)]


def wh(fill_units, at):
    return {"warehouse_id": 1, "warehouse_name": "Paris-Nord", "stored_units": fill_units,
            "capacity_units": 100, "fill_rate": fill_units / 100, "occurred_at": at}


def test_late_event_never_moves_the_state_back(write, sql):
    write([(serving.WAREHOUSE_FILL, [wh(95, T0 + timedelta(seconds=10))])])
    write([(serving.WAREHOUSE_FILL, [wh(40, T0)])])  # older event arriving late
    assert sql("SELECT stored_units FROM analytics.warehouse_fill") == [(95,)]
    write([(serving.PRODUCT_STOCK, [{"product_id": 7, "product_total": 3, "occurred_at": T0}])])
    write([(serving.PRODUCT_STOCK, [{"product_id": 7, "product_total": 0, "occurred_at": T0 + timedelta(1)}])])
    assert sql("SELECT product_total FROM analytics.product_stock") == [(0,)]


def test_one_batch_is_all_or_nothing(write, sql):
    bad = {**window("paid", 1, 100), "orders": -1}  # violates CHECK (orders >= 0)
    with pytest.raises(psycopg.errors.CheckViolation):
        write([(serving.ORDER_WINDOWS, [window("pending", 1, 100)]), (serving.ORDER_WINDOWS, [bad])])
    assert sql("SELECT count(*) FROM analytics.order_windows") == [(0,)]

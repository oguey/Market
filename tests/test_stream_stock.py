"""Stock stream logic (quality, compact state, alerts), tested with Spark on DataFrames (no Kafka, no Delta)."""
import json
import os
import sys
from datetime import datetime

import pytest

pytest.importorskip("pyspark")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lake", "spark"))

from pyspark.sql import SparkSession  # noqa: E402

import stream_stock as ss  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("t").config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def ev(i, wh, product, qty, total, stored, cap=100, ts="2026-12-04T10:00:00Z", name="A"):
    return {"event_id": f"e{i}", "event_type": "stock.changed", "reason": "set", "warehouse_id": wh,
            "warehouse_name": name, "product_id": product, "quantity": qty, "product_total": total,
            "stored_units": stored, "capacity_units": cap, "occurred_at": ts}


def frame(spark, payloads):
    return ss.parse_stock(spark.createDataFrame([(p if isinstance(p, bytes) else json.dumps(p).encode(),)
                                                 for p in payloads], ["value"]))


def test_quality_sets_bad_rows_aside_with_a_reason(spark):
    valid, rejected = ss.quality(frame(spark, [
        ev(1, 1, 1, 10, 10, 10), b"{not json", ev(2, 1, 2, -3, 0, 7), ev(3, None, 3, 1, 1, 1),
        ev(4, 2, None, 0, 0, 0)]))  # empty-warehouse snapshot: valid
    assert valid.count() == 2
    reasons = sorted(r["reject_reason"] for r in rejected.collect())
    assert reasons == ["json illisible ou event_id absent", "quantite invalide", "warehouse_id absent"]


def test_compact_state_keeps_the_latest_event_per_key(spark):
    valid, _ = ss.quality(frame(spark, [
        ev(1, 1, 1, 10, 10, 50, ts="2026-12-04T10:00:00Z"), ev(2, 1, 1, 4, 4, 92, ts="2026-12-04T10:00:05Z"),
        ev(3, 2, 2, 1, 1, 1, cap=10, ts="2026-12-04T10:00:01Z", name="B")]))
    whs = {w["warehouse_id"]: w for w in ss.warehouse_rows(valid)}
    assert whs[1]["stored_units"] == 92 and whs[1]["fill_rate"] == 0.92 and whs[2]["fill_rate"] == 0.1
    prods = {p["product_id"]: p["product_total"] for p in ss.product_rows(valid)}
    assert prods == {1: 4, 2: 1}


def test_alerts_saturation_low_and_out_of_stock():
    at = datetime(2026, 12, 4, 10, 17, 42)
    alerts = ss.stock_alerts(
        [{"warehouse_id": 1, "warehouse_name": "Paris-Nord", "fill_rate": 0.92, "occurred_at": at},
         {"warehouse_id": 2, "warehouse_name": "Lyon-Est", "fill_rate": 0.5, "occurred_at": at}],
        [{"product_id": 1, "product_total": 0, "occurred_at": at}, {"product_id": 2, "product_total": 3, "occurred_at": at},
         {"product_id": 3, "product_total": 40, "occurred_at": at}], saturation=0.9, low=5)
    assert [(a["alert_type"], a["entity"]) for a in alerts] == [
        ("warehouse_saturation", "warehouse:1"), ("out_of_stock", "product:1"), ("low_stock", "product:2")]
    assert alerts[0]["window_start"] == datetime(2026, 12, 4, 10, 10)  # one alert per object per 10 minutes

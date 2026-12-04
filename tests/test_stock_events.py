"""Inventory publishes the stock state on Kafka after every committed change (volet 4, logistics)."""
import pytest

from common import events
from conftest import token
from test_events import FakeProducer

SVC, LOG, ADMIN = token("service_account"), token("logistics"), token("admin")


@pytest.fixture
def producer():
    p = FakeProducer()
    events.set_producer(p)
    yield p
    events.set_producer(None)


@pytest.fixture
def warehouses(sql):
    sql("INSERT INTO inventory.warehouses (name, capacity_units) VALUES ('A', 100), ('B', 50)")


def stock_events(p):
    return [(key, ev) for topic, key, ev in p.sent if topic == "market.stock"]


def test_set_stock_publishes_absolute_state_keyed_by_warehouse(inventory, warehouses, producer):
    inventory.put("/v1/inventory/1", json={"warehouse_id": 1, "quantity": 30}, headers=LOG)
    inventory.put("/v1/inventory/1", json={"warehouse_id": 2, "quantity": 5}, headers=LOG)
    inventory.put("/v1/inventory/2", json={"warehouse_id": 1, "quantity": 60}, headers=LOG)
    key, ev = stock_events(producer)[-1]
    assert key == "1" and ev["event_type"] == "stock.changed" and ev["reason"] == "set"
    assert ev["warehouse_name"] == "A"
    assert (ev["product_id"], ev["quantity"], ev["product_total"]) == (2, 60, 60)
    assert (ev["stored_units"], ev["capacity_units"]) == (90, 100)  # 30 + 60 in warehouse A
    assert stock_events(producer)[1][1]["product_total"] == 35  # product 1: 30 (A) + 5 (B)


def test_reserve_and_release_publish_new_state(inventory, warehouses, producer):
    inventory.put("/v1/inventory/1", json={"warehouse_id": 1, "quantity": 10}, headers=LOG)
    inventory.post("/v1/reservations", json={"order_id": 7, "items": [{"product_id": 1, "quantity": 4}]},
                   headers=SVC)
    _, reserved = stock_events(producer)[-1]
    assert reserved["reason"] == "reserved" and reserved["quantity"] == 6 and reserved["stored_units"] == 6
    inventory.post("/v1/reservations/7/release", headers=SVC)
    _, released = stock_events(producer)[-1]
    assert released["reason"] == "released" and released["quantity"] == 10


def test_failed_reservation_publishes_nothing(inventory, warehouses, producer):
    inventory.put("/v1/inventory/1", json={"warehouse_id": 1, "quantity": 1}, headers=LOG)
    before = len(producer.sent)
    resp = inventory.post("/v1/reservations", json={"order_id": 8, "items": [{"product_id": 1, "quantity": 5}]},
                          headers=SVC)
    assert resp.status_code == 409 and len(producer.sent) == before


def test_snapshot_covers_empty_warehouses_and_is_admin_only(inventory, warehouses, producer):
    inventory.put("/v1/inventory/1", json={"warehouse_id": 1, "quantity": 10}, headers=LOG)
    assert inventory.post("/v1/inventory/snapshot", headers=LOG).status_code == 403
    producer.sent.clear()
    assert inventory.post("/v1/inventory/snapshot", headers=ADMIN).json() == {"published": 2}
    by_wh = {ev["warehouse_id"]: ev for _, ev in stock_events(producer)}
    assert by_wh[1]["reason"] == "snapshot" and by_wh[1]["product_id"] == 1
    assert by_wh[2]["product_id"] is None and by_wh[2]["stored_units"] == 0

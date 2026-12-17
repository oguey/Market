"""Measures the event -> screen latency of the logistics tab (indicator of the brief: p95 < 5 s).

For each sample: change the stock through the gateway (PUT /v1/inventory/{id}), then poll the API the screen
reads (GET /v1/dashboard/warehouses) until the warehouse shows the new value. Prints p50 / p95 / max.

    python scripts/measure_latency.py            # 20 samples
    python scripts/measure_latency.py 40 0.5     # 40 samples, 0.5 s pause between them

Needs: gateway, auth, inventory, dashboard, kafka, postgres, streaming (and `python scripts/demo.py seed` once).
"""
import statistics
import sys
import time

from demo import call, login

PRODUCT, WAREHOUSE = 4, 2      # "Shaker FitMarket 700 ml" in Lyon-Est (seeded by demo.py)
TIMEOUT_S = 60


def stored_units(token: str) -> int | None:
    status, rows = call("GET", "/api/dashboard/dashboard/warehouses", token=token)
    if status != 200:
        return None
    return next((r["stored_units"] for r in rows if r["warehouse_id"] == WAREHOUSE), None)


def main(samples: int = 20, pause: float = 1.0) -> None:
    token = login("logistics")
    status, stock = call("GET", f"/api/inventory/inventory/{PRODUCT}", token=token)
    others = sum(w["quantity"] for w in stock["warehouses"] if w["warehouse_id"] == WAREHOUSE) if status == 200 else 0
    base = stored_units(token) or 0
    latencies = []
    for i in range(samples):
        quantity = 100 + i
        expected = base - others + quantity
        t0 = time.perf_counter()
        call("PUT", f"/api/inventory/inventory/{PRODUCT}", {"warehouse_id": WAREHOUSE, "quantity": quantity}, token)
        while stored_units(token) != expected:
            if time.perf_counter() - t0 > TIMEOUT_S:
                sys.exit(f"sample {i}: value {expected} not visible after {TIMEOUT_S} s (is streaming running?)")
            time.sleep(0.1)
        latencies.append(time.perf_counter() - t0)
        base, others = expected, quantity
        print(f"  echantillon {i + 1:>2} : {latencies[-1]:.2f} s", flush=True)
        time.sleep(pause)
    latencies.sort()
    p95 = latencies[max(0, round(0.95 * len(latencies)) - 1)]
    print(f"\nLatence evenement -> ecran sur {len(latencies)} echantillons : "
          f"p50 {statistics.median(latencies):.2f} s · p95 {p95:.2f} s · max {latencies[-1]:.2f} s (cible p95 < 5 s)")


if __name__ == "__main__":
    main(*(int(sys.argv[1]),) if len(sys.argv) > 1 else (), *(float(sys.argv[2]),) if len(sys.argv) > 2 else ())

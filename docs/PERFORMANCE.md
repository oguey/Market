# Pipeline performance — measured before / after (ADR-017)

**Question.** How long does a stock change take to appear on the Logistics tab? The brief's target for the
logistics role is **p95 < 5 s**.

**Change measured.** The stock stream wrote the screen state *and* the lake (Delta) in the same micro-batch every
10 s. It is now split in two queries: a fast path that only upserts the screen state every 2 s, and a lake path
that writes Delta once a minute (`lake/spark/stream_stock.py`).

**Method.** Same machine, same containers, only the streaming image changes (before = commit before `3e61058`,
after = current code). `scripts/measure_latency.py` makes 20 stock changes through the API gateway and, for each,
polls the API the screen reads (`GET /v1/dashboard/warehouses`) until the new value is visible. Raw output:
[measurements/latency_before.txt](measurements/latency_before.txt), [measurements/latency_after.txt](measurements/latency_after.txt).

| Indicator (20 stock changes) | Before | After | Target |
|---|---:|---:|---:|
| Event → screen latency, p50 | 8.64 s | **2.97 s** | – |
| Event → screen latency, p95 | 9.60 s | **4.22 s** | < 5 s ✓ |
| Event → screen latency, max | 10.23 s | **4.62 s** | – |
| Stock micro-batch duration, median (max) | 3.7 s (10.5 s) | **1.3 s (2.8 s)** | – |
| Delta commits on `curated/stock_events` for these changes | 21 | **3** | fewer small files |

**Reading.** p95 drops from 9.6 s to 4.2 s (−56 %) and meets the target. Two effects: the screen no longer waits
up to 10 s for the next trigger (2 s now), and a batch no longer waits for Delta commits on S3. The lake keeps
every event but commits one batch a minute instead of one per change, so the table has 7× fewer versions and
small files.

**Reproduce.**

```bash
docker compose up -d postgres kafka kafka-init rustfs lake-init inventory auth dashboard streaming
docker compose up -d --no-deps frontend
python3 scripts/measure_latency.py 20 1
```

Measured on a 16 GB laptop (WSL 2, Docker Desktop), with only the containers above running.

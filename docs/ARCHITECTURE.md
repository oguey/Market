# Market — Architecture

Decisions and trade-offs are argued in [ADR.md](ADR.md). This page shows *what* is built and *where*.

## 1. Target architecture: five layers

```mermaid
flowchart LR
  subgraph SRC["1 · Sources"]
    UI["Web UI<br/>(5 tabs)"]
    SCRIPT["scripts/demo.py"]
  end
  subgraph API["4 · Services & API"]
    GW["NGINX gateway<br/>JWT check · rate limit · failover"]
    AUTH["auth<br/>REST · bcrypt · JWT"]
    ORD["orders<br/>REST · saga"]
    INV["inventory<br/>REST"]
    PAY["payments<br/>REST"]
    CAT["catalog ×2<br/>GraphQL"]
    DASH["dashboard<br/>REST · read-only"]
  end
  subgraph ING["2 · Ingestion & streaming"]
    K[("Kafka<br/>market.orders<br/>market.stock")]
    SS["Spark Structured Streaming<br/>orders · stock · stock_lake · raw_events"]
  end
  subgraph STO["3 · Storage"]
    PG[("PostgreSQL<br/>orders · inventory · payments<br/>auth · analytics")]
    MG[("MongoDB<br/>catalog")]
    LAKE[("RustFS (S3)<br/>raw · staging · curated · consumption<br/>Parquet + Delta")]
  end
  subgraph CONS["5 · Consumers"]
    GRAF["Grafana · Prometheus · Jaeger"]
    BI["BI / data catalog<br/>docs/DATA_CATALOG.md"]
  end

  UI --> GW --> AUTH & ORD & INV & PAY & CAT & DASH
  SCRIPT --> GW
  ORD -->|"price"| CAT
  ORD -->|"reserve / release"| INV
  ORD -->|"charge"| PAY
  AUTH & ORD & INV & PAY --> PG
  CAT --> MG
  ORD -- "order.status_changed" --> K
  INV -- "stock.changed" --> K
  K --> SS
  SS -- "upsert (serving layer)" --> PG
  SS -- "raw events · curated Delta · history" --> LAKE
  DASH -- "SELECT analytics" --> PG
  PG & MG -. "batch extract" .-> LAKE
  LAKE --> BI
  API & SS -. "metrics · traces" .-> GRAF
```

| Layer | Components | Volet |
|---|---|---|
| Sources | web UI, demo driver; business events produced by the services | – |
| Ingestion & streaming | Kafka (KRaft, 2 topics × 3 partitions), Spark Structured Streaming | 4 |
| Storage | PostgreSQL (one schema + one role per service), MongoDB, S3 lake (Delta) | 1, 2 |
| Services & API | 6 FastAPI services behind an NGINX gateway, REST + GraphQL, `/v1` | 3 |
| Consumers | Grafana, Prometheus, Jaeger, Kafka UI, the 5 tabs of the UI | 3, 4 |

## 2. One order (saga) — volet 1 + 3

```mermaid
sequenceDiagram
  participant UI as UI / gateway
  participant O as orders
  participant C as catalog
  participant I as inventory
  participant P as payments
  participant K as Kafka
  UI->>O: POST /v1/orders (JWT, Idempotency-Key)
  O->>C: GraphQL products(ids) — prices, active?
  O->>O: INSERT order + lines (1 transaction) — pending
  O-->>K: order.status_changed (pending)
  O->>I: POST /v1/reservations (idempotent on order_id)
  I-->>K: stock.changed (reserved)
  O->>P: POST /v1/payments (refused above 200 EUR)
  alt paid
    O->>I: POST /reservations/{id}/confirm
    O-->>K: order.status_changed (paid)
  else refused
    O->>I: POST /reservations/{id}/release (compensation)
    I-->>K: stock.changed (released)
    O-->>K: order.status_changed (payment_failed)
  end
```

Every outgoing call goes through bulkhead → circuit breaker → retry → timeout (`services/common/resilience.py`).

## 3. Real time — volet 4

```mermaid
flowchart LR
  O["orders"] -- "key = order_id" --> KO[("market.orders")]
  I["inventory"] -- "key = warehouse_id" --> KS[("market.stock")]
  KO --> Q1["query orders · every 10 s<br/>dedup by event_id (watermark 2 min)<br/>1-min windows per status"]
  KS --> Q2["query stock · every 2 s<br/>quality filter · latest state per key"]
  KS --> Q3["query stock_lake · every 1 min<br/>rejects + curated Delta"]
  KO & KS --> Q4["query raw_events · every 1 min<br/>Parquet file sink"]
  Q1 -- "upsert" --> A[("analytics.order_windows<br/>analytics.alerts")]
  Q2 -- "upsert" --> B[("analytics.warehouse_fill<br/>analytics.product_stock<br/>analytics.alerts")]
  Q1 --> D1[("consumption/streaming (Delta)")]
  Q3 --> D2[("staging/_rejected · curated/stock_events (Delta)")]
  Q4 --> D3[("raw/events (Parquet)")]
  A & B --> API["dashboard API → Overview & Logistics tabs"]
```

| Real-time alert | Rule | Raised by |
|---|---|---|
| `payment_failure_spike` | ≥ 3 refused payments in a 1-min window | query orders |
| `order_spike` | ≥ 10 orders created in a 1-min window | query orders |
| `warehouse_saturation` | fill rate ≥ 90 % | query stock |
| `low_stock` / `out_of_stock` | product total ≤ 5 / = 0 | query stock |

Guarantees: Kafka → Spark is at-least-once; checkpoints replay the last batch after a crash; dedup by
`event_id`, idempotent upserts and Delta `txnAppId/txnVersion` make the replay harmless (*exactly-once in effect*).

## 4. Data lake zones — volet 2

```mermaid
flowchart LR
  PG[("PostgreSQL")] & MG[("MongoDB")] -- "lake-extract (batch)" --> RAW
  K[("Kafka")] -- "raw_events (stream)" --> RAW
  RAW["raw<br/>faithful copy · Parquet<br/>by date · may hold PII<br/>restricted"] -- "lake-staging: dedup, normalise,<br/>bad rows → _rejected" --> STG
  STG["staging<br/>cleaned · PII still present<br/>restricted"] -- "lake-curated: email → salted SHA-256,<br/>name dropped, quality checks" --> CUR
  K -- "stock_lake (stream): quality" --> CUR
  CUR["curated<br/>trusted Delta tables<br/>no direct PII"] -- "lake-consumption: aggregates<br/>+ data catalog" --> CON
  CON["consumption<br/>sales_daily · sales_by_category<br/>stock_by_warehouse · streaming/*"]
```

| Moves to… | When |
|---|---|
| raw | every extraction (batch) or every minute (stream); nothing is changed |
| staging | types and formats normalised, duplicates removed; invalid rows set aside with a reason |
| curated | personal data pseudonymised **and** blocking quality checks pass (unique keys, valid references) |
| consumption | aggregated for a business question; documented in `docs/DATA_CATALOG.md` |

Delta history: `docker compose run --rm lake-time-travel curated/orders [--restore N]`.

## 5. Where each competence of the grid is shown

| Competence | What to show | Where |
|---|---|---|
| **C1.1** Relational DB | 3 service schemas + `auth` + `analytics`, one role each, FKs/CHECKs, transactions, EXPLAIN, partitions, backup/restore | `db/postgres/`, [VOLET1_PREUVES.md](VOLET1_PREUVES.md), ADR-001/002/009 |
| **C1.2** NoSQL | catalog documents with variable `attributes`, `$jsonSchema`, text index, explain, backup/restore | `db/mongo/`, `services/catalog/`, ADR-003 |
| **C1.3** Data lake | 4 zones on S3, Spark, Delta + time travel, quality report, pseudonymisation, data catalog, stream ingestion | `lake/`, `docs/DATA_CATALOG.md`, ADR-011 |
| **C1.4** Scalable & resilient | catalog ×2 + gateway failover, circuit breaker, saga, checkpoints, alerts < 10 s, bounded memory | ADR-004/005/016, `observability/` |
| **C2.1** API | REST (OpenAPI snapshots) + GraphQL (schema-first), `/v1`, gateway, JWT + RBAC (401/403), contracts tested | `services/*/openapi.json`, `services/catalog/schema.graphql`, ADR-006/007/010/012 |
| **C2.2** Streaming | Kafka partitions & keys, windows, watermark, state, checkpoint restart, exactly-once in effect, alerts on screen | `lake/spark/stream_*.py`, ADR-014/015 |
| **C2.3** Transformation | batch raw→consumption + stream raw/curated, rejects with reasons, quality checks, multi-source (PG + Mongo + Kafka) | `lake/spark/staging.py`, `curated.py`, `consumption.py`, `stream_stock.py` |
| **C2.4** Pipeline performance | serving path vs lake path, latency p95 measured before/after, lag, freshness, file count | ADR-017, `scripts/measure_latency.py`, Grafana "Temps reel" |

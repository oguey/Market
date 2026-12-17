# FitMarket — data platform for a sports nutrition retailer

FitMarket is a fictional online retailer of sports supplements (whey protein, creatine, pre-workout, protein bars,
vitamins, shakers). Each category has its own characteristics (protein per serving, capsules, shaker capacity…),
which is why the catalog lives in MongoDB.

End-to-end prototype for the Bloc 1 project (MS Data & Generative AI Engineering): transactional storage
(PostgreSQL + MongoDB), a lakehouse (S3 + Spark + Delta), microservices behind an API gateway (REST + GraphQL),
and a real-time pipeline (Kafka + Spark Structured Streaming) feeding a 5-tab operations console.

- **Architecture and diagrams:** [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) (with a table mapping each competence of the grid to the code)
- **Decisions (ADR-001 … 017):** [docs/ADR.md](docs/ADR.md)
- **Volet 1 proofs (EXPLAIN, partitions, backups):** [docs/VOLET1_PREUVES.md](docs/VOLET1_PREUVES.md)
- **Pipeline performance, measured before / after:** [docs/PERFORMANCE.md](docs/PERFORMANCE.md)
- **Data catalog (generated):** [docs/DATA_CATALOG.md](docs/DATA_CATALOG.md)

## Run it — one command

Requirements: Docker with **at least 6 GB of RAM** for Docker (8 GB machine). Memory is bounded per component
(Spark 1.5 GB, Kafka 512 MB, MongoDB cache 256 MB); run **one Spark batch job at a time**.

```bash
cp .env.exemple .env        # change every password, JWT_SECRET and PSEUDO_SALT
docker compose up -d --build
python3 scripts/demo.py seed   # 4 products with different attributes + stock in both warehouses
```

Then open **http://localhost:3000** and sign in with a seeded account (passwords are the `SEED_*` values of `.env`):

| Account | Role | Sees |
|---|---|---|
| `admin@market.test` | admin | everything, user and role management |
| `catalog@market.test` | catalog_manager | overview, catalog (create / edit / archive products) |
| `lea@market.test` | analyst | read-only: overview, orders, catalog, logistics, observability |
| `karim@market.test` | logistics | overview, orders, catalog, logistics (adjust stock) |

> Init scripts only run on an **empty** volume. After pulling schema changes: `docker compose down -v`.

### What runs where

| URL | What |
|---|---|
| http://localhost:3000 | Operations console + **API gateway** (`/api/<service>/…` → `/v1/…`, JWT checked, rate-limited) |
| http://localhost:3001 | Grafana — dashboards *Market - Vue d'ensemble* and *Market - Temps reel* |
| http://localhost:9090/alerts | Prometheus alert rules |
| http://localhost:16686 | Jaeger — one order = one trace across services |
| http://localhost:8090 | Kafka UI — topics `market.orders`, `market.stock` |
| http://localhost:9001 | RustFS console — buckets `raw`, `staging`, `curated`, `consumption` |
| http://localhost:8001…8006, 8011+ (catalog replicas) | services directly (`/docs` = Swagger), for development only |

| Service | Data | API | Calls |
|---|---|---|---|
| **orders** | PostgreSQL `orders` | REST `/v1/orders`, `/v1/customers` | catalog, inventory, payments; publishes `market.orders` |
| **inventory** | PostgreSQL `inventory` | REST `/v1/inventory`, `/v1/warehouses`, `/v1/reservations` | publishes `market.stock` |
| **payments** | PostgreSQL `payments` | REST `/v1/payments` (refuses > 200 €) | – |
| **catalog** ×2 | MongoDB `catalog` | GraphQL `/v1/graphql` | – |
| **auth** | PostgreSQL `auth` | REST `/v1/auth/login`, `/refresh`, `/me`, `/users`, `/users/{id}/roles` | – |
| **dashboard** | PostgreSQL `analytics` (read-only) | REST `/v1/dashboard/summary`, `/warehouses`, `/alerts` | – |
| **streaming** | Kafka → `analytics` + lake | Prometheus metrics on `:8008` | – |

Contracts: `services/<svc>/openapi.json` (REST, checked by tests) and `services/catalog/schema.graphql` (schema-first).

## Demo for the jury

Every step goes through the gateway, like the UI (`scripts/demo.py`, standard library only).

| # | Show | Command / action | Grid |
|---|---|---|---|
| 1 | Paid orders appear on the Overview (figures from Kafka → Spark) | `python3 scripts/demo.py orders 5` | C2.2 |
| 2 | Saga: refused payment, stock given back, then a payment-failure alert on screen | `python3 scripts/demo.py fail 3` | C2.1, C2.2 |
| 3 | Warehouse ≥ 90 %: *Saturation proche* + alert, low stock alert | `python3 scripts/demo.py saturate` · `lowstock` | C2.2, C1.3 |
| 4 | RBAC: 401 without token, 403 with the wrong role, 201 with the right one | `python3 scripts/demo.py rbac` | C2.1 |
| 5 | Catalog: create a product in the form (different attributes: a whey has `protein_per_serving_g`, a shaker `capacity_ml`), find it in GraphQL | UI → Catalogue → *Nouveau produit* | C1.2, C2.1 |
| 6 | Stream crash and restart without loss or double count | `docker compose stop streaming` → `demo.py fail 4` → `docker compose start streaming` | C2.2 |
| 7 | Circuit breaker opens, alert in Grafana < 10 s | `docker compose stop inventory` → `demo.py orders 3` → 503 then `circuit open` | C1.4 |
| 8 | Failover: stop one catalog replica, the catalog tab keeps working | `docker stop $(docker compose ps -q catalog \| head -1)` | C1.4 |
| 9 | Lake: 4 zones, quality report, data catalog, time travel | `docker compose run --rm lake-consumption` then `docker compose run --rm lake-time-travel curated/orders` | C1.3, C2.3 |
| 10 | Pipeline performance: p95 event → screen **9.60 s → 4.22 s** ([docs/PERFORMANCE.md](docs/PERFORMANCE.md)) | `python3 scripts/measure_latency.py` + Grafana *Temps reel* | C2.4 |

Idempotency: post the same order twice with the same `Idempotency-Key` → same order id, stock reserved once.

### Batch lake jobs (on demand)

```bash
docker compose run --rm lake-consumption     # runs extract -> staging -> curated -> consumption, then the catalog
docker compose run --rm lake-time-travel curated/orders --restore 0
```

## Rights matrix

L = read, E = write, – = 403. Enforced by each service (`require_roles`), GraphQL per resolver.

| Action | admin | catalog_manager | analyst | logistics | service_account |
|---|:-:|:-:|:-:|:-:|:-:|
| `GET /v1/orders` | L | – | L | L | L |
| `POST /v1/orders`, `POST /v1/customers` | E | – | – | – | E |
| `PATCH /v1/orders/{id}/status` | E | – | – | – | – |
| GraphQL catalog queries | L | L | L | L | L |
| GraphQL create / update / archive | E | E | – | – | – |
| GraphQL `deleteProduct` | E | – | – | – | – |
| `GET /v1/warehouses` | L | – | L | L | – |
| `GET /v1/inventory/{id}` | L | L | L | L | L |
| `PUT /v1/inventory/{id}` | E | – | – | E | E |
| `/v1/reservations*`, `/v1/payments*` | E | – | – | – | E |
| `GET /v1/dashboard/summary`, `/alerts` | L | L | L | L | – |
| `GET /v1/dashboard/warehouses` | L | – | L | L | – |
| `POST /v1/auth/users`, `PUT /v1/auth/users/{id}/roles` (brief: `/v1/admin/…`) | E | – | – | – | – |

## Tests

```bash
python3.12 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
pytest                     # services, saga, RBAC, isolation, contracts, serving layer, Mongo explain (no Docker)
```

The tests start a **real PostgreSQL 16 and MongoDB 7 in-process** and apply the real `db/` init scripts.
The Spark streaming tests run inside the Spark image (see `.github/workflows/ci.yml`, job `spark-tests`).
CI runs both on every push. After an API change: `python scripts/export_contracts.py`.

## Layout

```
services/       common/ (JWT + RBAC, resilience, observability, events), orders/, inventory/, payments/,
                catalog/ (schema.graphql), auth/, dashboard/ — one Dockerfile, --build-arg SERVICE=<name>
lake/           extract/ (PG + Mongo -> raw), spark/ (staging, curated, consumption, streaming, time travel)
db/             postgres/init, mongo/init (schemas, roles, seed) and volet1/ proofs
frontend/       operations console + NGINX gateway config
observability/  Prometheus (scrape + alert rules), Grafana (provisioned dashboards)
scripts/        demo.py, measure_latency.py, export_contracts.py
tests/          unit, API, end-to-end saga, isolation, contracts, streaming
docs/           ARCHITECTURE, ADR, VOLET1_PREUVES, DATA_CATALOG
```

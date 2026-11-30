# E-Commerce ELT Platform — Airflow + dbt + FastAPI

[![Live Demo](https://img.shields.io/badge/Live_Demo-coming_soon-lightgrey?style=for-the-badge)](#deployment)
[![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Airflow](https://img.shields.io/badge/Apache_Airflow-3.3-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![dbt](https://img.shields.io/badge/dbt-1.8-FF694B?logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.110+-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Docker](https://img.shields.io/badge/Docker_Compose-ready-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)

An end-to-end **ELT pipeline** that ingests e-commerce catalog data from a public REST API,
lands it in PostgreSQL, transforms it with **dbt**, orchestrates it with **Apache Airflow**,
and serves the modelled marts through a **FastAPI** service.

---

## Problem & Overview

Analytics teams need a repeatable path from raw API data to trustworthy, documented metrics.
Ad-hoc scripts break silently, transformations are untestable, and nobody knows whether a
dashboard is stale.

This project implements the **modern data stack** pattern:

1. **Extract & Load** — Airflow pulls products from the FakeStore API and performs an
   idempotent `UPSERT` into `raw_products`.
2. **Transform** — dbt builds a staging view (`staging_products`, filtered/typed) and a
   mart (`category_summary`) with schema tests for uniqueness and null-safety.
3. **Orchestrate** — a single DAG (`ecommerce_elt_pipeline`) runs extract → `dbt run` →
   `dbt test` → data-quality gate, on a daily schedule.
4. **Serve** — FastAPI exposes `/products`, `/products/{id}`, `/category-summary` and
   `/health` with 503s when the warehouse has not been populated yet.

Everything runs with **one `docker compose up`**: a dedicated analytics warehouse, an
Airflow metadata database, Redis, and the API.

---

## Architecture

```mermaid
flowchart LR
    API_SRC["FakeStore REST API"] -->|extract| DAG

    subgraph Airflow["Apache Airflow (CeleryExecutor)"]
        DAG["DAG: ecommerce_elt_pipeline"]
        DAG --> T1["extract_and_load"]
        T1 --> T2["dbt run + dbt test"]
        T2 --> T3["validate_data_quality"]
    end

    subgraph WH["PostgreSQL 16 — analytics warehouse"]
        RAW[("raw_products")]
        STG["staging_products (view)"]
        MART[("category_summary")]
        RAW --> STG --> MART
    end

    T1 --> RAW
    T2 --> STG
    T3 --> MART
    MART --> FASTAPI["FastAPI /products /category-summary"]
```

**Why a separate warehouse container?** Airflow's metadata DB and the analytics DB have
different lifecycles, retention and credentials. Keeping them apart mirrors production
and prevents a DAG retry from touching scheduler state.

---

## Tech Stack

| Concern | Tool |
| :--- | :--- |
| Orchestration | Apache Airflow 3.3 (CeleryExecutor, Redis broker) |
| Transformation | dbt-core + dbt-postgres (staging → marts) |
| Storage | PostgreSQL 16 |
| Extraction | Python, `requests`, `psycopg` (UPSERT) |
| Serving | FastAPI + Uvicorn + Pydantic v2 |
| Runtime | Docker Compose, custom Airflow image |

---

## Project Structure

```
ecommerce-elt-airflow-dbt/
├── dags/etl_dag.py            # Airflow DAG (extract → dbt → validate)
├── dbt/
│   ├── dbt_project.yml        # project: ecommerce_elt
│   ├── profiles.yml           # env-var driven connection
│   └── models/
│       ├── staging/           # staging_products + schema tests
│       └── marts/             # category_summary
├── extract.py                 # API → raw_products (idempotent)
├── api.py                     # FastAPI analytics service
├── scripts/
│   ├── run_pipeline.py        # run the whole pipeline without Docker
│   └── init_env.py            # create .env + generate FERNET_KEY
├── Dockerfile                 # API image
├── Dockerfile.airflow         # Airflow image + dbt + providers
├── docker-compose.yaml
└── render.yaml                # API-only deploy blueprint
```

---

## Local Setup

### Option A — Docker Compose (recommended)

```bash
git clone https://github.com/mohammedben10/ecommerce-elt-airflow-dbt.git
cd ecommerce-elt-airflow-dbt

python scripts/init_env.py        # creates .env with a real FERNET_KEY
docker compose build              # builds Airflow+dbt image (first run only)
docker compose up -d
```

| Service | URL |
| :--- | :--- |
| Airflow UI | http://localhost:8080 (`airflow` / `airflow`) |
| FastAPI | http://localhost:8000/docs |
| Warehouse | `postgresql://warehouse:warehouse@localhost:5433/analytics` |

Trigger the DAG (UI → **ecommerce_elt_pipeline** → ▶), or:

```bash
docker compose exec airflow-scheduler airflow dags trigger ecommerce_elt_pipeline
```

Then check the API:

```bash
curl http://localhost:8000/category-summary
```

**Tear down:** `docker compose down -v` (the `-v` drops both DB volumes).

### Option B — no Docker (fastest for API work)

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# point DB_* at any reachable Postgres (see .env.example), then:
python scripts/run_pipeline.py                     # extract + dbt (falls back to SQL)
uvicorn api:app --reload
```

### Run dbt on its own

```bash
cd dbt
dbt run  --profiles-dir .
dbt test --profiles-dir .
dbt docs generate && dbt docs serve --port 8081
```

---

## Pipeline Details

| Task | Type | What it does |
| :--- | :--- | :--- |
| `extract_and_load` | PythonOperator | Fetches `/products`, validates payload, UPSERTs into `raw_products` |
| `run_dbt` | BashOperator | `dbt run && dbt test` (staging view + mart table + schema tests) |
| `validate_data_quality` | PythonOperator | Fails the run if `category_summary` is empty |

dbt models:
- `staging_products` — view over `raw_products`, drops non-positive prices.
- `category_summary` — table with `avg_price` and `product_count` per category.
- Schema tests: `unique` / `not_null` on `id`, `category`, `price`, `product_count`.

---

## API Reference

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | API + warehouse connectivity |
| `GET` | `/products?category=&limit=&offset=` | Paginated catalog |
| `GET` | `/products/{id}` | Single product |
| `GET` | `/category-summary` | dbt mart output |

```bash
curl "http://localhost:8000/products?category=electronics&limit=5"
curl http://localhost:8000/category-summary
```

---

## Deployment

Airflow + Redis + Postgres is **not** a free-PaaS workload. Two supported paths:

**1. API only (Render + managed Postgres)** — recommended for a public demo URL.

```bash
gh repo create ecommerce-elt-airflow-dbt --public --source=. --remote=origin --push
```
Then create a managed Postgres (Neon/Supabase), run the pipeline against it from your
machine (`DB_HOST=... python scripts/run_pipeline.py`), and on Render:
**New → Blueprint → this repo** (reads `render.yaml`) → fill `DB_*` secrets → **Apply**.
Update the badge at the top with the resulting `https://<service>.onrender.com`.

**2. Full stack (VM / Docker host)** — any 4 GB+ Linux VM.

```bash
git clone <repo> && cd ecommerce-elt-airflow-dbt
python scripts/init_env.py
docker compose up -d --build
```

> ⚠️ Change the default Airflow admin password and `FERNET_KEY` before exposing port 8080.

---

## Tests

```bash
pip install -r requirements.txt
pytest -q
```

The suite mocks the API and Postgres, so it runs without any running services.

---

## Troubleshooting

| Symptom | Fix |
| :--- | :--- |
| Airflow init exits: `FERNET_KEY` blank | `python scripts/init_env.py`, then `docker compose up -d` |
| DAG import error for `extract` | The project root is mounted at `/opt/airflow/project`; keep the volume mapping |
| `/category-summary` returns 503 | The DAG has not run yet — trigger `ecommerce_elt_pipeline` |
| Port already in use | Airflow 8080, API 8000, warehouse 5433, Airflow Postgres 5432 |

## License

MIT

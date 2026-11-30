# dbt project — `ecommerce_elt`

Transforms raw e-commerce data landed by Airflow into analytics-ready models.

## Layout

```
models/
├── sources.yml              # declares raw.raw_products
├── staging/
│   ├── staging_products.sql # cleaned view (price > 0)
│   └── schema.yml           # unique / not_null tests
└── marts/
    └── category_summary.sql # revenue-style mart per category
```

## Run

Connection settings come from environment variables (see `profiles.yml`):

```bash
export DB_HOST=localhost DB_PORT=5433 DB_USER=warehouse \
       DB_PASSWORD=warehouse DB_NAME=analytics

dbt run  --profiles-dir .
dbt test --profiles-dir .
dbt docs generate && dbt docs serve --port 8081
```

Inside Docker Compose the DAG runs exactly these commands against the `warehouse`
service.

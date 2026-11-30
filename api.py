import os
import psycopg
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, status
from pydantic import BaseModel

load_dotenv()


def get_db_config() -> str:
    """Build PostgreSQL connection string from environment variables."""
    db_name = os.getenv("DB_NAME", "etl_platform")
    db_user = os.getenv("DB_USER", "postgres")
    db_password = os.getenv("DB_PASSWORD", "")
    db_host = os.getenv("DB_HOST", "localhost")
    db_port = os.getenv("DB_PORT", "5432")
    db_sslmode = os.getenv("DB_SSLMODE", "prefer")

    return make_conninfo(
        dbname=db_name,
        user=db_user,
        password=db_password,
        host=db_host,
        port=db_port,
        sslmode=db_sslmode,
    )


app = FastAPI(
    title="E-Commerce ELT Analytics API",
    description="REST API serving dbt-transformed e-commerce product metrics and category summaries.",
    version="1.0.0",
)


# --- Pydantic Response Schemas ---
class HealthResponse(BaseModel):
    status: str
    database: str


class CategorySummary(BaseModel):
    category: str
    avg_price: float
    product_count: int


class Product(BaseModel):
    id: int
    title: str
    price: float
    category: str
    rating_rate: float | None = None
    rating_count: int | None = None


# --- API Routes ---
@app.get("/health", response_model=HealthResponse, tags=["System"])
def health():
    """Verify API and database health status."""
    db_status = "connected"
    try:
        with psycopg.connect(get_db_config(), connect_timeout=3) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
    except Exception:
        db_status = "disconnected"

    return {"status": "ok", "database": db_status}


@app.get("/category-summary", response_model=list[CategorySummary], tags=["Analytics"])
def get_category_summary():
    """
    Retrieve aggregated analytics per product category.
    Data is produced by the dbt `category_summary` transformation.
    """
    try:
        with psycopg.connect(get_db_config(), row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT category, ROUND(avg_price::numeric, 2) as avg_price, product_count
                    FROM category_summary
                    ORDER BY product_count DESC;
                """)
                return cur.fetchall()
    except psycopg.errors.UndefinedTable:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="The 'category_summary' table/view does not exist yet. Run the dbt transformation first.",
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/products", response_model=list[Product], tags=["Catalog"])
def get_products(
    category: str | None = Query(None, description="Filter products by category name"),
    limit: int = Query(50, ge=1, le=100, description="Max products to return"),
    offset: int = Query(0, ge=0, description="Pagination offset"),
):
    """
    Retrieve clean products from the catalog with optional category filtering.
    Falls back from `staging_products` to `raw_products` if staging view is not yet built.
    """
    try:
        with psycopg.connect(get_db_config(), row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                # Check whether staging_products or raw_products is available
                table = "staging_products"
                try:
                    cur.execute("SELECT 1 FROM staging_products LIMIT 1;")
                except Exception:
                    conn.rollback()
                    table = "raw_products"

                query = f"SELECT id, title, price, category, rating_rate, rating_count FROM {table}"
                params = []

                if category:
                    query += " WHERE LOWER(category) = LOWER(%s)"
                    params.append(category)

                query += " ORDER BY id LIMIT %s OFFSET %s;"
                params.extend([limit, offset])

                cur.execute(query, params)
                return cur.fetchall()
    except psycopg.errors.UndefinedTable:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Product data not found. Run the extraction pipeline first.",
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/products/{product_id}", response_model=Product, tags=["Catalog"])
def get_product_by_id(product_id: int):
    """Retrieve details for a specific product by its ID."""
    try:
        with psycopg.connect(get_db_config(), row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, title, price, category, rating_rate, rating_count
                    FROM raw_products
                    WHERE id = %s;
                    """,
                    (product_id,),
                )
                product = cur.fetchone()
                if not product:
                    raise HTTPException(
                        status_code=status.HTTP_404_NOT_FOUND,
                        detail=f"Product with ID {product_id} not found.",
                    )
                return product
    except HTTPException:
        raise
    except psycopg.errors.UndefinedTable:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Product data not found. Run the extraction pipeline first.",
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
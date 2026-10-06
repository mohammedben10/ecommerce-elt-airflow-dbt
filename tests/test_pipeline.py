"""
Automated Pytest Suite for ETL Platform
=======================================
Tests API endpoints, Pydantic schemas, and extraction logic.
"""

from unittest.mock import patch, MagicMock
from fastapi.testclient import TestClient
from api import app, CategorySummary, Product
from extract import extract_and_load

client = TestClient(app)


def test_health_endpoint():
    """Test that the /health endpoint responds with status ok."""
    response = client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "ok"
    assert "database" in data


def test_pydantic_product_schema():
    """Test that Product Pydantic model validates correct data types."""
    sample_data = {
        "id": 1,
        "title": "Fjallraven Backpack",
        "price": 109.95,
        "category": "men's clothing",
        "rating_rate": 3.9,
        "rating_count": 120,
    }
    product = Product(**sample_data)
    assert product.id == 1
    assert product.price == 109.95
    assert product.category == "men's clothing"


def test_pydantic_category_summary_schema():
    """Test that CategorySummary Pydantic model validates aggregated metrics."""
    sample_data = {
        "category": "electronics",
        "avg_price": 245.50,
        "product_count": 6,
    }
    summary = CategorySummary(**sample_data)
    assert summary.category == "electronics"
    assert summary.avg_price == 245.50
    assert summary.product_count == 6


@patch("extract.requests.get")
@patch("extract.psycopg.connect")
def test_extract_and_load_mock(mock_connect, mock_get):
    """Test extract_and_load correctly extracts and commits records."""
    mock_response = MagicMock()
    mock_response.json.return_value = [
        {
            "id": 1,
            "title": "Test Product",
            "price": 29.99,
            "category": "test",
            "rating": {"rate": 4.5, "count": 10},
        }
    ]
    mock_get.return_value = mock_response

    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    mock_connect.return_value = mock_conn

    count = extract_and_load("https://fakestoreapi.com/products")
    assert count == 1
    assert mock_get.called
    assert mock_conn.commit.called


@patch("api.psycopg.connect")
def test_get_category_summary_success(mock_connect):
    """Test /category-summary endpoint returning mocked aggregated rows."""
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    mock_connect.return_value = mock_conn

    mock_cur.fetchall.return_value = [
        {"category": "electronics", "avg_price": 199.99, "product_count": 5},
        {"category": "jewelery", "avg_price": 49.50, "product_count": 4},
    ]

    response = client.get("/category-summary")
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 2
    assert data[0]["category"] == "electronics"
    assert data[0]["product_count"] == 5


@patch("api.psycopg.connect")
def test_get_products_list_success(mock_connect):
    """Test /products endpoint with pagination and category filtering."""
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    mock_connect.return_value = mock_conn

    mock_cur.fetchall.return_value = [
        {
            "id": 101,
            "title": "Hard Drive 1TB",
            "price": 64.00,
            "category": "electronics",
            "rating_rate": 4.2,
            "rating_count": 80,
        }
    ]

    response = client.get("/products?category=electronics&limit=10")
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 1
    assert data[0]["title"] == "Hard Drive 1TB"

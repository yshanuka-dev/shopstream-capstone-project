import re
import pytest
from fastapi.testclient import TestClient

from app.hbase_client import ServiceNotReadyError
from app.main import app, get_store


MONEY_RE = re.compile(r"^\d+\.\d{2}$")
client = TestClient(app)


class _UnpublishedStore:
    def get_health(self) -> str:
        raise ServiceNotReadyError("No active data generation has been published")

    def get_daily_sales(self, _sale_date: str):
        raise ServiceNotReadyError("No active data generation has been published")


def test_health_returns_published_generation():
    resp = client.get("/api/v1/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["data_generation"]


def test_daily_sales_200_and_decimal_string():
    resp = client.get("/api/v1/sales/daily", params={"date": "2026-01-01"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["date"] == "2026-01-01"
    assert isinstance(body["orders_count"], int) and body["orders_count"] > 0
    assert isinstance(body["units_sold"], int) and body["units_sold"] > 0
    assert isinstance(body["net_revenue"], str)
    assert MONEY_RE.match(body["net_revenue"])


def test_daily_sales_400_malformed_date():
    for bad in ("15-01-2026", "2026-02-30", "2026-1-1"):
        resp = client.get("/api/v1/sales/daily", params={"date": bad})
        assert resp.status_code == 400


def test_daily_sales_404_missing_date():
    resp = client.get("/api/v1/sales/daily", params={"date": "2099-01-01"})
    assert resp.status_code == 404


def test_customer_summary_200_and_decimal_string():
    resp = client.get("/api/v1/customers/C00001/summary")
    assert resp.status_code == 200
    body = resp.json()
    assert body["customer_id"] == "C00001"
    assert body["customer_name"] == "Customer 001"
    assert isinstance(body["orders_count"], int) and body["orders_count"] > 0
    assert isinstance(body["units_purchased"], int) and body["units_purchased"] > 0
    assert isinstance(body["lifetime_value"], str)
    assert MONEY_RE.match(body["lifetime_value"])


def test_customer_summary_400_and_404():
    assert client.get("/api/v1/customers/bad-id/summary").status_code == 400
    assert client.get("/api/v1/customers/C99999/summary").status_code == 404


def test_monthly_categories_200_and_400():
    resp = client.get("/api/v1/sales/categories", params={"month": "2026-01"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["month"] == "2026-01"
    assert len(body["categories"]) == 5
    for row in body["categories"]:
        assert isinstance(row["net_revenue"], str)

    for bad in ("2026-9", "2026-13", "01-2026"):
        assert client.get("/api/v1/sales/categories", params={"month": bad}).status_code == 400


def test_returns_503_when_no_generation_published():
    app.dependency_overrides[get_store] = lambda: _UnpublishedStore()
    try:
        assert client.get("/api/v1/health").status_code == 503
        assert client.get("/api/v1/sales/daily", params={"date": "2026-01-01"}).status_code == 503
    finally:
        app.dependency_overrides.clear()

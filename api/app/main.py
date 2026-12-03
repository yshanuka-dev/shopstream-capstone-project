from datetime import datetime
import re
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from app.hbase_client import HBaseStore, ServiceNotReadyError


DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
MONTH_PATTERN = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
CUSTOMER_PATTERN = re.compile(r"^C\d+$")

app = FastAPI(title="ShopStream Serving API", version="1.0.0")


def get_store() -> HBaseStore:
    return HBaseStore()


@app.exception_handler(RequestValidationError)
async def validation_error_as_400(_request: Request, exc: RequestValidationError) -> JSONResponse:
    """Normalize missing/malformed request parameters to HTTP 400 per API contract."""
    return JSONResponse(status_code=400, content={"detail": str(exc.errors())})


@app.exception_handler(ServiceNotReadyError)
async def service_unavailable_handler(_request: Request, exc: ServiceNotReadyError) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": str(exc)})


def _validate_iso_date(value: str) -> str:
    if not DATE_PATTERN.match(value):
        raise HTTPException(status_code=400, detail="Invalid date format; expected YYYY-MM-DD")
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid calendar date") from exc
    return value


def _validate_month(value: str) -> str:
    if not MONTH_PATTERN.match(value):
        raise HTTPException(status_code=400, detail="Invalid month format; expected YYYY-MM")
    return value


def _validate_customer_id(value: str) -> str:
    if not CUSTOMER_PATTERN.match(value):
        raise HTTPException(status_code=400, detail="Invalid customer_id format; expected C<digits>")
    return value


@app.get("/api/v1/health")
def health(store: HBaseStore = Depends(get_store)) -> dict:
    generation = store.get_health()
    return {"status": "ok", "data_generation": generation}


@app.get("/api/v1/sales/daily")
def daily_sales(
    date: str = Query(..., description="ISO date YYYY-MM-DD"),
    store: HBaseStore = Depends(get_store),
) -> dict:
    _validate_iso_date(date)
    result = store.get_daily_sales(date)
    if result is None:
        raise HTTPException(status_code=404, detail=f"No daily sales found for {date}")
    return result


@app.get("/api/v1/customers/{customer_id}/summary")
def customer_summary(
    customer_id: str,
    store: HBaseStore = Depends(get_store),
) -> dict:
    _validate_customer_id(customer_id)
    result = store.get_customer_summary(customer_id)
    if result is None:
        raise HTTPException(status_code=404, detail=f"Customer {customer_id} not found")
    return result


@app.get("/api/v1/sales/categories")
def monthly_categories(
    month: str = Query(..., description="Year-month YYYY-MM"),
    store: HBaseStore = Depends(get_store),
) -> dict:
    _validate_month(month)
    categories = store.get_monthly_categories(month)
    return {"month": month, "categories": categories}

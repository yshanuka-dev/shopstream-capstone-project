# ShopStream Serving REST API

FastAPI service reading published Hive mart generations from Apache HBase over Thrift (`port 9090`). It never executes Hive queries and resolves the active generation from `shopstream_meta` (`row = 'active'`) on every request.

## Prerequisites

- HBase Master, RegionServer, and ThriftServer running in `quickstart` with port `9090` published to `localhost:9090`
- An active generation published in `shopstream_meta`
- Python 3.11+ with dependencies installed:

```bash
cd api
pip install -r requirements.txt
```

## Configuration (Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `HBASE_THRIFT_HOST` | `localhost` | HBase Thrift hostname |
| `HBASE_THRIFT_PORT` | `9090` | HBase Thrift port |
| `HBASE_META_TABLE` | `shopstream_meta` | Metadata pointer table name |
| `HBASE_TIMEOUT_MS` | `5000` | Thrift socket timeout (ms) |

## Start the API

```bash
cd api
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## Run Tests

```bash
cd api
pytest -v
```

## Sample `curl` Requests

```bash
# Health + active generation
curl -i "http://localhost:8000/api/v1/health"

# Daily sales (200)
curl -i "http://localhost:8000/api/v1/sales/daily?date=2026-01-01"

# Daily sales (400 malformed, 404 missing)
curl -i "http://localhost:8000/api/v1/sales/daily?date=15-01-2026"
curl -i "http://localhost:8000/api/v1/sales/daily?date=2099-01-01"

# Customer summary (200, 404)
curl -i "http://localhost:8000/api/v1/customers/C00001/summary"
curl -i "http://localhost:8000/api/v1/customers/C99999/summary"

# Monthly category breakdown (200, 400)
curl -i "http://localhost:8000/api/v1/sales/categories?month=2026-01"
curl -i "http://localhost:8000/api/v1/sales/categories?month=2026-9"
```

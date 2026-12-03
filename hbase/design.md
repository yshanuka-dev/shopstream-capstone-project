# ShopStream HBase Serving Layer Design

**Environment:** Apache HBase `1.2.0-cdh5.7.0` (Cloudera QuickStart container `quickstart`)  
**Source of Truth:** Validated Hive mart database `shopstream_mart` (`daily_sales`, `customer_summary`, `monthly_category_sales`)  
**DDL Script:** [`create_tables.hbase`](./create_tables.hbase)

---

## 1. Source Hive Mart Schemas

From `schemas/06_mart_tables.sql`:

| Hive Mart Table | Columns & Types |
|---|---|
| `shopstream_mart.daily_sales` | `sale_date STRING`, `orders_count BIGINT`, `units_sold BIGINT`, `net_revenue DECIMAL(20,2)` |
| `shopstream_mart.customer_summary` | `customer_id STRING`, `customer_name STRING`, `orders_count BIGINT`, `units_purchased BIGINT`, `lifetime_value DECIMAL(20,2)` |
| `shopstream_mart.monthly_category_sales` | `sale_month STRING`, `category STRING`, `orders_count BIGINT`, `units_sold BIGINT`, `net_revenue DECIMAL(20,2)` |

---

## 2. Table Designs, Row Keys, and Access Patterns

### 2.1 `daily_sales_g001`
- **Source:** `shopstream_mart.daily_sales`
- **API Access Pattern:** `GET /api/v1/sales/daily?date=2026-01-15` (exact point `Get`)
- **Row Key:** `<sale_date>` in ISO `YYYY-MM-DD` format (e.g., `2026-01-15`).
  - Lexicographical sort order matches chronological order, enabling both O(1) point `Get` lookups and clean date-range `Scan` queries if needed later.
- **Column Family & Qualifiers:**
  - `m:orders_count`
  - `m:units_sold`
  - `m:net_revenue`
- **Pre-Split Regions (4 regions):** `SPLITS => ['2026-04', '2026-07', '2026-10']`
  - Splits the 2026 calendar year into four quarters (Q1 `< 2026-04`, Q2 `2026-04..2026-07`, Q3 `2026-07..2026-10`, Q4 `>= 2026-10`).
  - Avoids single-region hotspotting during bulk-load `HFileOutputFormat2` partitioning and aligns HFiles directly to quarterly region boundaries.

### 2.2 `customer_summary_g001`
- **Source:** `shopstream_mart.customer_summary`
- **API Access Pattern:** `GET /api/v1/customers/{customer_id}/summary` (exact point `Get`)
- **Row Key:** `<bucket>|<customer_id>` where `<bucket>` is a deterministic 1-digit modulo bucket (`0`–`3`, e.g., `int(customer_id[1:]) % 4`, producing `1|C00001`, `2|C00002`, etc.).
  - **Reasoning:** Raw `customer_id` values (`C00001`–`C00300`) share the constant prefix `C00`, which would cluster all keys into a single region unless split awkwardly on fine-grained IDs or salted. A deterministic 4-way salt prefix distributes keys evenly across all 4 regions while keeping point lookups O(1) (`Get` computes the bucket from `customer_id` with zero extra round trips).
- **Column Family & Qualifiers:**
  - `m:customer_name`
  - `m:orders_count`
  - `m:units_purchased`
  - `m:lifetime_value`
- **Pre-Split Regions (4 regions):** `SPLITS => ['1', '2', '3']`
  - Maps bucket `0` to `[, '1')`, bucket `1` to `['1', '2')`, bucket `2` to `['2', '3')`, and bucket `3` to `['3', )`.

### 2.3 `monthly_category_g001`
- **Source:** `shopstream_mart.monthly_category_sales`
- **API Access Pattern:** `GET /api/v1/sales/categories?month=2026-09` (prefix `Scan`)
- **Row Key:** `<sale_month>#<category>` (e.g., `2026-09#Electronics`).
  - **Reasoning:** Placing `YYYY-MM` first groups all categories for a given month contiguously in HBase key order, so the API serves all categories for a month in a single bounded prefix `Scan` (`startRow = '2026-09#'`, `stopRow = '2026-09$'`, or `PrefixFilter('2026-09#')`).
- **Column Family & Qualifiers:**
  - `m:orders_count`
  - `m:units_sold`
  - `m:net_revenue`
- **Pre-Split Regions (2 regions):** `SPLITS => ['2026-07']`
  - Splits the year into H1 (`< '2026-07'`) and H2 (`>= '2026-07'`). Because `monthly_category_sales` is small (50 rows in Batch 01), 2 regions balance bulk-load parallelism without over-fragmenting tiny HFiles.

---

## 3. Column Family & Encoding Decisions

### Single Column Family (`m`)
All three tables use a single compact column family `m` (`metrics` / mart payload) with `VERSIONS => 1` and `BLOOMFILTER => 'ROW'`:
- In HBase, each column family is stored in its own StoreFiles and flushed independently. When one family is small (e.g., a separate profile family holding only `customer_name`) and another is updated on every batch, uneven MemStore flushes create extra small HFiles.
- All columns in each mart row are written together during full-refresh HFile bulk loads and read together on every API request, so a single family `m` minimizes StoreFiles, compaction work, and read amplification.
- Short family name `m` keeps per-cell KeyValue overhead low (HBase repeats the CF name in every cell).
- `VERSIONS => 1` avoids retaining superseded batch values across full refreshes, and `BLOOMFILTER => 'ROW'` speeds up negative point lookups (404s on missing dates/customers).

### Value & Block Encoding
- **Cell value encoding:** UTF-8 ASCII strings for all values:
  - Counts (`orders_count`, `units_sold`, `units_purchased`) as plain decimal strings (parsed to JSON integers by the REST API).
  - Monetary totals (`net_revenue`, `lifetime_value`) as fixed-scale 2-decimal strings (e.g., `"1377037.23"`), preserving exact Hive `DECIMAL(20,2)` precision and matching the API contract's requirement for decimal-string monetary fields without binary float rounding.
  - `customer_name` as UTF-8 string.
- **Data block encoding & compression:** Currently set to `DATA_BLOCK_ENCODING => 'NONE'` and `COMPRESSION => 'NONE'` in the CDH 5.7 QuickStart environment for maximum compatibility across HBase shell, Thrift, and MapReduce `HFileOutputFormat2` bulk loads (where Snappy native libraries may vary). In a production cluster with native Snappy installed, `DATA_BLOCK_ENCODING => 'FAST_DIFF'` and `COMPRESSION => 'SNAPPY'` would reduce HFile disk footprint while keeping low read latency.

---

## 4. Verifying Regions in HBase 1.2 (CDH 5.7)

`list_regions` is an HBase 2.x shell command and is not available in HBase 1.2.0. To inspect regions from CLI or UI:

```bash
# Via hbase:meta in hbase shell
echo "scan 'hbase:meta', {COLUMNS => 'info:regioninfo', ROWPREFIXFILTER => 'daily_sales_g001,'}" | hbase shell -n
echo "scan 'hbase:meta', {COLUMNS => 'info:regioninfo', ROWPREFIXFILTER => 'customer_summary_g001,'}" | hbase shell -n
echo "scan 'hbase:meta', {COLUMNS => 'info:regioninfo', ROWPREFIXFILTER => 'monthly_category_g001,'}" | hbase shell -n
```

Or open the HBase Master Web UI at **`http://localhost:60010/master-status`**.

---

## 5. Generation Switching & Active Pointer (Defence Q7)

### Why Not Overwrite Tables In-Place?
Bulk loading directly into live serving tables creates two risks:
1. **Mixed generations during multi-table loads:** If `daily_sales` finishes loading Batch 02 while `customer_summary` fails mid-run, API consumers see inconsistent totals across endpoints.
2. **Stale/partial reads on failure:** Without version isolation, a failed or partial reload corrupts or leaves incomplete data in the live tables, with no instant rollback path.

### Versioned Tables + `shopstream_meta` Pointer Design
Each pipeline run uses a unique generation suffix derived from the run ID (e.g., `g001`, `g002`, or `g20261203a`), creating isolated tables:
- `daily_sales_<gen>`
- `customer_summary_<gen>`
- `monthly_category_<gen>`

A small single-row metadata table **`shopstream_meta`** (column family `m`, `VERSIONS => 5` to retain pointer history) stores the active serving pointer under row key **`active`**:
- `m:generation` — active generation label (e.g., `g001`), also returned by `GET /api/v1/health`
- `m:daily_sales_table` — e.g., `daily_sales_g001`
- `m:customer_summary_table` — e.g., `customer_summary_g001`
- `m:monthly_category_table` — e.g., `monthly_category_g001`
- `m:published_at` — UTC/local publication timestamp

### Publish-After-Validate Flow
1. **Load into new generation:** Create `*_g002` with pre-splits, generate HFiles, and run `LoadIncrementalHFiles` into `*_g002`. Live API traffic still reads `*_g001` via `shopstream_meta`.
2. **Reconcile new generation:** Verify HBase row counts (`280/280/50` for Batch 01; `289/287/50` for Batch 02) and sample values against Hive marts.
3. **Gate on failure:** If any stage or reconciliation check fails, abort **before** updating `shopstream_meta`. The API continues serving the intact `g001` generation, and `/api/v1/health` continues reporting `g001`.
4. **Atomic pointer flip:** Only after all three tables pass reconciliation, update row `'active'` in `shopstream_meta` to `g002`. The REST API reads `shopstream_meta` (`'active'`) on every request (returning `503` if no `'active'` row exists), so all endpoints switch cleanly to `g002` with zero downtime.
5. **Retain previous generation:** Keep `*_g001` intact until `g002` is verified in serving (and retain `N-1` for instant rollback by flipping `'active'` back to `g001` if needed).


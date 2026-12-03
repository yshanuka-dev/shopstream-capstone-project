# Production Limitations & Defence Preparation

## 1. Production Limitations & What Would Change

1. **Single-Node Development Cluster (Cloudera QuickStart CDH 5.7):**
   - Runs all Hadoop/Hive/HBase daemons in one container with MapReduce execution (`Hive 1.1`, `HBase 1.2`, `Java 7`).
   - *Production change:* Separate compute and storage across multi-node clusters (or managed cloud services) and upgrade Hive execution to **Tez** or **Spark SQL** to eliminate per-stage MapReduce JVM startup overhead.
2. **Full Snapshot Extracts & `INSERT OVERWRITE` Refreshes:**
   - Every run exports all rows from PostgreSQL and overwrites Bronze, Silver, Gold, Marts, and new HBase generation tables. This works cleanly for thousands of rows, but scales poorly at 100x+ volume.
   - *Production change:* Adopt **Change Data Capture (CDC)** (e.g., Debezium + Kafka) for incremental ingestion, date-partitioned Hive tables (`INSERT OVERWRITE PARTITION (...)`), and incremental HBase bulk loads or versioned partition swaps.
3. **No Slowly Changing Dimension (SCD Type 2) History:**
   - `dim_customer` and `dim_product` use `INSERT OVERWRITE` (Type 1). Updating a customer's city or product price overwrites historical attributes.
   - *Production change:* Track `effective_from`, `effective_to`, and `is_current` with surrogate keys (`SCD Type 2`) driven by source `updated_at` timestamps or CDC logs.
4. **Airflow `SequentialExecutor` + SQLite:**
   - Sufficient for a 9-task linear DAG on one laptop, but runs one task at a time without HA.
   - *Production change:* Run `LocalExecutor` or `KubernetesExecutor` backed by a dedicated HA PostgreSQL metadata database.
5. **HBase Generation Cleanup Policy:**
   - Retaining every historical generation table forever consumes HDFS space over time.
   - *Production change:* Keep active (`N`) and rollback (`N-1`) generations, and automatically disable/drop generations `<= N-2` via a post-publish retention job.

---

## 2. Defence Questions (Section 7)

### Q1. Why this ETL tool, and when would you switch?
**Apache Airflow** fits best because this pipeline is a multi-stage, dependency-gated batch workflow (`PostgreSQL → HDFS → Hive → HBase → API`) where downstream publication must be blocked (`trigger_rule="all_success"`) whenever any data quality or reconciliation gate fails, with per-stage run IDs, timings, retries, and logs.  
*When to switch:* Switch to **Apache NiFi** or **Kafka + Spark Structured Streaming / Flink** when ingesting continuous near-real-time event streams, IoT/CDC feeds, or dozens of heterogeneous sources requiring event-driven routing rather than scheduled batch DAGs.

### Q2. Why full export and replace, not append?
The supplied Hive SQL uses `INSERT OVERWRITE` across every layer (`Bronze → Silver → Gold → Marts`). If the extract appended snapshots into `/shopstream/landing/`, every rerun would duplicate rows in `shopstream_src` and `shopstream_bronze`. Full export + atomic staging swap (`extract.py` staging in `/shopstream/staging/<run_id>` then replacing `/shopstream/landing/<table>`) guarantees **idempotency** (reruns produce identical counts), prevents partial reads, and handles source deletes naturally.

### Q3. What happens if a customer's city is corrected in PostgreSQL?
Because `extract.py` pulls the full current snapshot and `03_load_dimensions.sql` runs `INSERT OVERWRITE TABLE shopstream_gold.dim_customer`, the corrected city immediately replaces the old city in `dim_customer` (**Type 1 overwrite**). All historical `fact_sales` rows joined to `dim_customer` will reflect the new city, meaning historical city attribution is lost. In production, **CDC or SCD Type 2** with effective date ranges and surrogate keys would preserve historical point-in-time city values.

### Q4. How are deleted rows and late-arriving orders handled?
- **Deleted rows:** Because each run exports a complete PostgreSQL snapshot (`REPEATABLE READ`) and overwrites landing/warehouse tables, any row deleted in PostgreSQL disappears cleanly on the next pipeline run.
- **Late-arriving orders:** Any order inserted after a run (like Batch 02's 200 new orders) is picked up in the next full snapshot; `03_load_dimensions.sql` rebuilds `dim_date` from `DISTINCT order_date` in `shopstream_silver.orders` **before** `04_load_facts.sql`, so new dates never produce orphan `date_key` references.

### Q5. Why use `DISTINCT` paid order IDs in the fact join?
Payments live at **order grain**, whereas `fact_sales` is at **order-item (line) grain**. If an order has 3 items and 2 `PAID` payment records, joining `order_items` directly to `payments` creates a $3 \times 2 = 6$ row fanout, doubling line counts and net revenue. Using `JOIN (SELECT DISTINCT order_id FROM shopstream_silver.payments WHERE payment_status='PAID')` collapses payments to an order-level filter before joining `order_items`. On Batch 01, `multiple_payments_per_order` is `0`, so both direct join and distinct-paid join gave `2173` rows / `1377037.23` (`fanout_demo.txt`); the `DISTINCT` subquery ensures correctness whenever an order has split or retried payments.

### Q6. Why HBase bulk loading instead of `put`s, and how did you prevent hotspots?
- **Why bulk load:** Row-by-row `Put` calls send RPCs per cell, write to the WAL, fill MemStores, and trigger flushes/compactions. `ShopStreamHFileLoader` uses MapReduce (`HFileOutputFormat2` + `TotalOrderPartitioner` + `KeyValueSortReducer`) to write pre-sorted HFiles matching region boundaries, then `LoadIncrementalHFiles` moves them directly into HDFS region directories—bypassing the write path completely.
- **Hotspot prevention:**
  - `daily_sales_<gen>`: Pre-split quarterly (`['2026-04', '2026-07', '2026-10']`) so `YYYY-MM-DD` keys distribute across 4 regions.
  - `customer_summary_<gen>`: Sequential IDs (`C00001`–`C00300`) share the `C00` prefix and would hit 1 region, so keys use a deterministic 4-way bucket prefix (`int(customer_id[1:]) % 4` → `1|C00001`) aligned with `SPLITS => ['1', '2', '3']` (4 regions, 75 customers each, O(1) deterministic `Get`).
  - `monthly_category_<gen>`: Keys `YYYY-MM#category` pre-split at `'2026-07'` (H1/H2) for fast month prefix scans.

### Q7. If a refresh fails mid-run, what does the REST API serve?
The API continues serving the **previous validated generation** with zero mixed or partial data. Each run bulk-loads into new generation-specific tables (`daily_sales_<gen>`, `customer_summary_<gen>`, `monthly_category_<gen>`). The API reads the 1-row pointer table **`shopstream_meta`** (`row = 'active'`) on every request (`get_daily_sales`, `get_customer_summary`, `get_monthly_categories`, `health`). Because Airflow enforces `trigger_rule="all_success"` and flips `shopstream_meta` only in the final task (`publish_and_api_checks`) **after** `reconcile.py --stage hbase` passes, any upstream failure skips publication and leaves `'active'` pointing to the last good generation.

### Q8. What breaks at 100x data volume, and how would you redesign it?
At 100x scale:
1. Single-node Cloudera QuickStart (limited YARN containers and memory) hits resource/timeout bottlenecks.
2. Full `COPY TO STDOUT` extracts and full `INSERT OVERWRITE` scans across all tables saturate I/O and run windows.
3. Unpartitioned Hive tables and single-mapper/few-reducer MapReduce jobs slow down dramatically.
*Redesign:* Move to a multi-node cluster or cloud lakehouse, replace full extracts with CDC/incremental watermarks, partition Hive Silver/Gold tables by `order_date`, execute Hive/HFile generation with **Spark** (`spark-submit` / `HFileOutputFormat2` at scale) or **Tez**, and increase HBase pre-split region counts proportionally.

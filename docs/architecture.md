# ShopStream Pipeline Architecture

## End-to-End Flow

```mermaid
flowchart LR
    CSV["CSV Fixtures (batch_01 / batch_02)"] -->|"psql \copy + ON CONFLICT upsert"| PG["PostgreSQL 16 (shopstream-pg)"]
    PG -->|"extract.py: REPEATABLE READ COPY TO STDOUT"| STG["HDFS /shopstream/staging/run_id"]
    STG -->|"Row count gate + atomic mv"| LND["HDFS /shopstream/landing/table"]
    LND -->|"Hive External Metadata"| SRC["Hive shopstream_src"]
    SRC -->|"01_bronze_load.sql (ORC)"| BRZ["Hive shopstream_bronze"]
    BRZ -->|"02_silver_transform.sql (Typed + Dedup)"| SLV["Hive shopstream_silver"]
    SLV -->|"03_load_dimensions.sql + 04_load_facts.sql"| GLD["Hive shopstream_gold (dims + fact_sales)"]
    GLD -->|"05_refresh_marts.sql + quality_checks.sql"| MRT["Hive shopstream_mart (3 marts)"]
    MRT -->|"export_marts.sh (TSV)"| EXP["HDFS /shopstream/export/mart"]
    EXP -->|"ShopStreamHFileLoader (HFileOutputFormat2)"| HFL["HDFS /shopstream/hfiles/gen"]
    HFL -->|"LoadIncrementalHFiles"| HBG["HBase Generation Tables (*_gen)"]
    HBG -->|"reconcile.py (--stage hbase)"| GATE{"All Counts Match?"}
    GATE -->|"Pass"| META["Flip shopstream_meta ('active' -> gen)"]
    GATE -->|"Fail"| KEEP["Abort (Keep Previous Generation Live)"]
    META -->|"Read pointer per request"| API["FastAPI + HappyBase (Port 8000 -> Thrift 9090)"]
```

## Orchestration & Gating (`shopstream_pipeline` DAG)

The Airflow DAG executes 9 sequential tasks with `trigger_rule="all_success"`:

1. `validate_postgres` — Verifies PostgreSQL PK/FK integrity (`0` violations) and records expected source counts.
2. `extract_postgres_to_hdfs` — Runs `extract.py` (`REPEATABLE READ` snapshot → HDFS staging → count gate → swap to `/shopstream/landing/`), then verifies HDFS line counts via `reconcile.py --stage hdfs`.
3. `hive_src_and_bronze` — Applies DDL (`schemas/01..06` if absent), runs `01_bronze_load.sql`, and gates on `reconcile.py --stage bronze`.
4. `hive_silver` — Runs `02_silver_transform.sql` and gates on `reconcile.py --stage silver`.
5. `hive_gold_dims_and_fact` — Runs `03_load_dimensions.sql` before `04_load_facts.sql` and gates on `reconcile.py --stage gold` (duplicates, orphan keys, status/paid rules, financial arithmetic, and exact PG revenue match).
6. `hive_marts_and_checks` — Runs `05_refresh_marts.sql` + `quality_checks.sql` and gates on `reconcile.py --stage marts`.
7. `export_and_hfile_bulk_load` — Runs `export_marts.sh` and `hfile_load.sh <gen_id>` to populate new pre-split generation tables (`*_<gen_id>`).
8. `hbase_reconcile` — Runs `reconcile.py --stage hbase --generation <gen_id>` to verify HBase row counts match Hive marts.
9. `publish_and_api_checks` — Atomically updates `shopstream_meta` row `'active'` to `<gen_id>`, verifies `/api/v1/health` and all 3 data endpoints return `200`, and records the structured JSON run log under `evidence/run_logs/`.

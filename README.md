# ShopStream Data Engineering Capstone — Student Submission

End-to-end automated data pipeline:  
**CSV Fixtures → PostgreSQL 16 → Airflow (`extract.py` `REPEATABLE READ`) → HDFS → Hive (`src → bronze → silver → gold → mart`) → HBase HFile Bulk Load (`ShopStreamHFileLoader` + `LoadIncrementalHFiles`) → Generation Pointer (`shopstream_meta`) → FastAPI Serving Layer.**

## Repository Structure

```text
shopstream-capstone-project/
├── airflow/
│   ├── Dockerfile                 # Airflow 2.9.3 + docker.io + psycopg2 + happybase + requests
│   ├── docker-compose.yml         # Standalone Airflow container on shopstream-net (port 8080)
│   └── dags/
│       └── shopstream_pipeline.py # 9-task dependency-gated DAG with run_logs
├── api/
│   ├── app/                       # FastAPI + HappyBase serving app (reads shopstream_meta per request)
│   ├── tests/                     # pytest + httpx endpoint & status-code tests
│   ├── requirements.txt
│   └── README.md                  # API startup & sample curl commands
├── docs/
│   ├── architecture.md            # End-to-end Mermaid diagram & 9-task DAG flow
│   ├── limitations_and_defence.md # Production limits, 100x scaling & 8 defence answers
│   ├── setup.md                   # Exact versions, ports & rebuild instructions
│   └── tool_rationale.md          # Tool selection & trade-off table
├── hbase/
│   ├── ShopStreamHFileLoader.java # MapReduce HFile generator (HFileOutputFormat2)
│   ├── create_tables.hbase        # Pre-split HBase tables + shopstream_meta DDL
│   └── design.md                  # Row-key, CF, encoding, region split & pointer design
├── scripts/
│   ├── extract.py                 # REPEATABLE READ PG -> HDFS staging -> verified landing swap
│   ├── reconcile.py               # Cross-layer automated gate (PG/HDFS/Hive/HBase)
│   ├── export_marts.sh            # Hive mart -> HDFS TSV export
│   ├── hfile_load.sh              # Generation table creation + HFile build + bulk load
│   ├── manual_extract.sh          # Stage 2 manual extract script
│   └── sql/                       # Minimal Hive 1.1 compatible copies (originals untouched)
├── evidence/                      # Batch 01, Batch 02, replay, failure recovery & run_logs
└── .env.example                   # Non-secret configuration template (.env is gitignored)
```

## Quick Links

- **Setup & Rebuild:** [docs/setup.md](docs/setup.md)
- **Architecture Diagram:** [docs/architecture.md](docs/architecture.md)
- **Tool Rationale:** [docs/tool_rationale.md](docs/tool_rationale.md)
- **HBase Design:** [hbase/design.md](hbase/design.md)
- **API Startup & Curl Samples:** [api/README.md](api/README.md)
- **Limitations & Defence Answers:** [docs/limitations_and_defence.md](docs/limitations_and_defence.md)

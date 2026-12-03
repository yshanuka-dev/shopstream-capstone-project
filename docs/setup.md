# Environment & Setup Guide

This guide documents the exact versions, containers, ports, and commands required to rebuild and operate the ShopStream pipeline from scratch.

## 1. Tested Versions & Network

- **Host OS:** Windows 11 (Git Bash / MINGW64; set `export MSYS_NO_PATHCONV=1` in Git Bash to prevent POSIX-to-Windows path rewriting on `/work` and HDFS paths)
- **Docker Network:** `shopstream-net` (bridge)
- **PostgreSQL Container (`shopstream-pg`):** `postgres:16` (port `5432`)
- **Hadoop / Hive / HBase Container (`quickstart`):** `ghcr.io/zuucrew/cloudera-quickstart:cdh5.7`
  - Hadoop `2.6.0-cdh5.7.0`
  - Apache Hive `1.1.0-cdh5.7.0`
  - Apache HBase `1.2.0-cdh5.7.0`
  - Java `1.7.0_67` (no Maven; compile MapReduce code directly via `javac -cp "$(hbase classpath)"`)
- **Orchestrator Container (`shopstream-airflow`):** `apache/airflow:2.9.3-python3.11` (`SequentialExecutor`, standalone mode, port `8080`, Docker socket mounted)
- **API Runtime (Host):** Python `3.11.9`, FastAPI, Uvicorn (port `8000`), HappyBase `>=1.2.0`, pytest, httpx

## 2. Service Ports

| Service | Container / Host | Port | Purpose |
|---|---|---|---|
| PostgreSQL | `shopstream-pg` | `5432` | Operational transactional database (`shopstream`) |
| HDFS NameNode | `quickstart` | `8020` / `50070` | HDFS RPC & Web UI |
| YARN ResourceManager | `quickstart` | `8088` | MapReduce job tracking UI |
| HiveServer2 (Beeline) | `quickstart` | `10000` | JDBC SQL execution (`jdbc:hive2://localhost:10000/default`) |
| ZooKeeper | `quickstart` | `2181` | HBase coordination |
| HBase Master UI | `quickstart` | `60010` | HBase tables & region boundaries UI |
| HBase ThriftServer | `quickstart` | `9090` | Low-latency HappyBase reads (`buffered` transport, `binary` protocol) |
| Apache Airflow UI | `shopstream-airflow` | `8080` | DAG orchestration & monitoring |
| FastAPI Serving API | Host (`uvicorn`) | `8000` | Public REST API (`/api/v1/*`) |

## 3. Step-by-Step Rebuild Instructions

### Step 1: Configuration & Network
1. Copy `.env.example` to `.env` inside `shopstream-capstone-project/` and set `PG_PASSWORD` (`.env` is gitignored).
2. Create the shared Docker network:
   ```bash
   docker network create shopstream-net
   ```

### Step 2: Start PostgreSQL & Load Batch 01
Run from the repository root (`shopstream-capstone/`):
```bash
export MSYS_NO_PATHCONV=1
docker run --name shopstream-pg -d --network shopstream-net -p 5432:5432 \
  -e POSTGRES_PASSWORD=postgres -v "$PWD":/work -w /work postgres:16

docker exec shopstream-pg psql -U postgres -X -v ON_ERROR_STOP=1 -d postgres -f /work/postgres/00_create_database.sql
docker exec shopstream-pg psql -U postgres -X -v ON_ERROR_STOP=1 -d shopstream -f /work/postgres/01_source_tables.sql
docker exec shopstream-pg psql -U postgres -X -v ON_ERROR_STOP=1 -d shopstream -f /work/postgres/02_load_batch_01.sql
docker exec shopstream-pg psql -U postgres -X -v ON_ERROR_STOP=1 -d shopstream -f /work/postgres/04_validate_source.sql
```

### Step 3: Start Cloudera QuickStart & Copy Pipeline Assets
```bash
export MSYS_NO_PATHCONV=1
docker run --name quickstart --hostname=quickstart.cloudera \
  --network shopstream-net --privileged=true -t -i -d \
  -p 8020:8020 -p 50070:50070 -p 50075:50075 -p 8088:8088 \
  -p 10000:10000 -p 2181:2181 -p 9090:9090 \
  -p 60010:60010 -p 60030:60030 -p 8888:8888 \
  ghcr.io/zuucrew/cloudera-quickstart:cdh5.7 /usr/bin/docker-quickstart
```
Copy instructor SQL and student scripts into `/home/cloudera/shopstream-capstone` inside `quickstart`:
```bash
docker cp schemas quickstart:/home/cloudera/shopstream-capstone/schemas
docker cp hive_queries quickstart:/home/cloudera/shopstream-capstone/hive_queries
docker cp validation quickstart:/home/cloudera/shopstream-capstone/validation
docker cp shopstream-capstone-project/scripts/. quickstart:/home/cloudera/shopstream-capstone/scripts/
docker cp shopstream-capstone-project/hbase/. quickstart:/home/cloudera/shopstream-capstone/hbase/
```
Inside `quickstart`, strip Windows CRLF line endings from `.sql` files and create HDFS roots:
```bash
sed -i 's/\r$//' /home/cloudera/shopstream-capstone/schemas/*.sql /home/cloudera/shopstream-capstone/hive_queries/*.sql
sudo -u hdfs hdfs dfs -mkdir -p /shopstream/landing/{customers,products,orders,order_items,payments} /shopstream/staging /shopstream/export /shopstream/hfiles
sudo -u hdfs hdfs dfs -chmod -R 777 /shopstream
```

### Step 4: Hive 1.1 Compatibility Notes
The instructor-supplied `hive_queries/` and `validation/` files are preserved unmodified. Because QuickStart runs **Hive 1.1.0-cdh5.7.0**, minimal compatible copies live under `shopstream-capstone-project/scripts/sql/`:
- `date_format(col, 'yyyyMMdd')` (added in Hive 1.2) → `regexp_replace(CAST(col AS STRING), '-', '')`
- `date_format(col, 'yyyy-MM')` → `substr(CAST(col AS STRING), 1, 7)`
- `UNION ALL` queries in `quality_checks.sql` include explicit `AS` column aliases on every `SELECT` branch.

### Step 5: Start the REST API
```bash
cd shopstream-capstone-project/api
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

### Step 6: Start Apache Airflow & Trigger the DAG
```bash
cd shopstream-capstone-project/airflow
docker compose up -d --build
# Retrieve generated standalone admin password:
docker exec shopstream-airflow cat /opt/airflow/standalone_admin_password.txt
```
Open `http://localhost:8080`, sign in as `admin`, and trigger `shopstream_pipeline`.

"""
ShopStream End-to-End 9-Task Pipeline DAG.

Sequence (all tasks use trigger_rule='all_success' so any failure blocks downstream
publication):
1. validate_postgres
2. extract_postgres_to_hdfs
3. hive_src_and_bronze
4. hive_silver
5. hive_gold_dims_and_fact
6. hive_marts_and_checks
7. export_and_hfile_bulk_load
8. hbase_reconcile
9. publish_and_api_checks
"""

from datetime import datetime, timedelta
import json
import os
import re
import subprocess
import time
from airflow import DAG
from airflow.operators.python import PythonOperator
import happybase
import requests


PROJECT_DIR = "/opt/airflow/project"
SCRIPTS_DIR = f"{PROJECT_DIR}/scripts"
EVIDENCE_DIR = f"{PROJECT_DIR}/evidence"
CONTAINER = os.getenv("QUICKSTART_CONTAINER", "quickstart")
CONTAINER_REPO = "/home/cloudera/shopstream-capstone"
API_BASE_URL = os.getenv("API_BASE_URL", "http://host.docker.internal:8000")


def generation_id_from_context(context) -> str:
    """Derive a valid HBase table suffix (e.g., g20261203_105500) from the DAG run."""
    run_id = context["dag_run"].run_id
    ts = re.sub(r"[^0-9]", "", run_id)[:14]
    if len(ts) >= 8:
        return f"g{ts}"
    clean = re.sub(r"[^a-zA-Z0-9_]", "_", run_id)[:24]
    return f"g_{clean}"


def record_stage_log(gen_id: str, run_id: str, stage: str, status: str, duration_s: float, output: str = "", error: str = "") -> None:
    log_dir = f"{EVIDENCE_DIR}/run_logs"
    os.makedirs(log_dir, exist_ok=True)
    log_path = f"{log_dir}/{gen_id}.json"

    if os.path.exists(log_path):
        with open(log_path, "r", encoding="utf-8") as f:
            payload = json.load(f)
    else:
        payload = {"run_id": run_id, "generation": gen_id, "stages": {}}

    payload["stages"][stage] = {
        "status": status,
        "duration_seconds": round(duration_s, 2),
        "updated_at": datetime.utcnow().isoformat() + "Z",
        "output_tail": output[-1500:] if output else "",
        "error": error[-1500:] if error else "",
    }
    payload["last_stage"] = stage
    payload["last_status"] = status

    with open(log_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)


def run_subprocess(cmd: list) -> str:
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"Command failed ({proc.returncode}): {' '.join(cmd)}\n{proc.stdout}")
    return proc.stdout


def exec_in_quickstart(bash_cmd: str) -> str:
    return run_subprocess(["docker", "exec", CONTAINER, "bash", "-lc", bash_cmd])


def run_reconcile(stage: str, gen_id: str = "") -> str:
    cmd = ["python3", f"{SCRIPTS_DIR}/reconcile.py", "--stage", stage]
    if gen_id:
        cmd.extend(["--generation", gen_id])
    return run_subprocess(cmd)


def run_with_logging(stage_name: str, fn, **context) -> str:
    gen_id = generation_id_from_context(context)
    run_id = context["dag_run"].run_id
    started = time.time()
    try:
        out = fn(gen_id, run_id, **context)
        record_stage_log(gen_id, run_id, stage_name, "SUCCESS", time.time() - started, output=out)
        return out
    except Exception as exc:
        record_stage_log(gen_id, run_id, stage_name, "FAILED", time.time() - started, error=str(exc))
        raise


def task_validate_postgres(**context):
    def _run(_gen_id, _run_id, **_ctx):
        return run_reconcile("postgres")
    return run_with_logging("validate_postgres", _run, **context)


def task_extract_postgres_to_hdfs(**context):
    def _run(gen_id, _run_id, **_ctx):
        out1 = run_subprocess([
            "python3", f"{SCRIPTS_DIR}/extract.py",
            "--run-id", gen_id,
            "--summary-out", f"{EVIDENCE_DIR}/run_logs/{gen_id}_extract.json",
        ])
        out2 = run_reconcile("hdfs")
        return f"{out1}\n{out2}"
    return run_with_logging("extract_postgres_to_hdfs", _run, **context)


def task_hive_src_and_bronze(**context):
    def _run(_gen_id, _run_id, **_ctx):
        run_subprocess(["docker", "cp", f"{SCRIPTS_DIR}/.", f"{CONTAINER}:{CONTAINER_REPO}/scripts/"])
        out1 = exec_in_quickstart(
            f"cd {CONTAINER_REPO} && "
            "for f in schemas/01_source_tables.sql schemas/02_bronze_tables.sql "
            "schemas/03_silver_tables.sql schemas/04_gold_dimensions.sql "
            "schemas/05_gold_facts.sql schemas/06_mart_tables.sql; do "
            "beeline -u 'jdbc:hive2://localhost:10000/default' -f \"$f\" || exit 1; "
            "done && "
            "beeline -u 'jdbc:hive2://localhost:10000/default' -f hive_queries/01_bronze_load.sql"
        )
        out2 = run_reconcile("bronze")
        return f"{out1}\n{out2}"
    return run_with_logging("hive_src_and_bronze", _run, **context)


def task_hive_silver(**context):
    def _run(_gen_id, _run_id, **_ctx):
        out1 = exec_in_quickstart(
            f"cd {CONTAINER_REPO} && "
            "beeline -u 'jdbc:hive2://localhost:10000/default' -f hive_queries/02_silver_transform.sql"
        )
        out2 = run_reconcile("silver")
        return f"{out1}\n{out2}"
    return run_with_logging("hive_silver", _run, **context)


def task_hive_gold_dims_and_fact(**context):
    def _run(_gen_id, _run_id, **_ctx):
        out1 = exec_in_quickstart(
            f"cd {CONTAINER_REPO} && "
            "beeline -u 'jdbc:hive2://localhost:10000/default' -f scripts/sql/03_load_dimensions.sql && "
            "beeline -u 'jdbc:hive2://localhost:10000/default' -f scripts/sql/04_load_facts.sql"
        )
        out2 = run_reconcile("gold")
        return f"{out1}\n{out2}"
    return run_with_logging("hive_gold_dims_and_fact", _run, **context)


def task_hive_marts_and_checks(**context):
    def _run(_gen_id, _run_id, **_ctx):
        out1 = exec_in_quickstart(
            f"cd {CONTAINER_REPO} && "
            "beeline -u 'jdbc:hive2://localhost:10000/default' -f scripts/sql/05_refresh_marts.sql && "
            "beeline -u 'jdbc:hive2://localhost:10000/default' -f scripts/sql/quality_checks.sql"
        )
        out2 = run_reconcile("marts")
        return f"{out1}\n{out2}"
    return run_with_logging("hive_marts_and_checks", _run, **context)


def task_export_and_hfile_bulk_load(**context):
    def _run(gen_id, _run_id, **_ctx):
        out1 = exec_in_quickstart(f"bash {CONTAINER_REPO}/scripts/export_marts.sh")
        out2 = exec_in_quickstart(f"bash {CONTAINER_REPO}/scripts/hfile_load.sh {gen_id}")
        return f"{out1}\n{out2}"
    return run_with_logging("export_and_hfile_bulk_load", _run, **context)


def task_hbase_reconcile(**context):
    def _run(gen_id, _run_id, **_ctx):
        return run_reconcile("hbase", gen_id=gen_id)
    return run_with_logging("hbase_reconcile", _run, **context)


def task_publish_and_api_checks(**context):
    def _run(gen_id, _run_id, **_ctx):
        host = os.getenv("HBASE_THRIFT_HOST", "quickstart")
        port = int(os.getenv("HBASE_THRIFT_PORT", "9090"))
        published_at = datetime.utcnow().isoformat() + "Z"

        # Atomic generation pointer flip (only reached after all upstream gates pass).
        conn = happybase.Connection(host=host, port=port, transport="buffered", protocol="binary", timeout=10000)
        try:
            conn.table("shopstream_meta").put(
                b"active",
                {
                    b"m:generation": gen_id.encode("utf-8"),
                    b"m:daily_sales_table": f"daily_sales_{gen_id}".encode("utf-8"),
                    b"m:customer_summary_table": f"customer_summary_{gen_id}".encode("utf-8"),
                    b"m:monthly_category_table": f"monthly_category_{gen_id}".encode("utf-8"),
                    b"m:published_at": published_at.encode("utf-8"),
                },
            )
        finally:
            conn.close()

        # Verify live REST API reflects the newly published generation.
        health = requests.get(f"{API_BASE_URL}/api/v1/health", timeout=10)
        if health.status_code != 200 or health.json().get("data_generation") != gen_id:
            raise RuntimeError(f"Health check failed: {health.status_code} {health.text}")

        daily = requests.get(f"{API_BASE_URL}/api/v1/sales/daily", params={"date": "2026-01-01"}, timeout=10)
        cust = requests.get(f"{API_BASE_URL}/api/v1/customers/C00001/summary", timeout=10)
        cats = requests.get(f"{API_BASE_URL}/api/v1/sales/categories", params={"month": "2026-01"}, timeout=10)

        for label, resp in (("daily", daily), ("customer", cust), ("categories", cats)):
            if resp.status_code != 200:
                raise RuntimeError(f"API {label} check failed: {resp.status_code} {resp.text}")

        return json.dumps({
            "published_generation": gen_id,
            "health": health.json(),
            "daily_sample": daily.json(),
            "customer_sample": cust.json(),
            "categories_count": len(cats.json().get("categories", [])),
        }, indent=2)

    return run_with_logging("publish_and_api_checks", _run, **context)


default_args = {
    "owner": "shopstream",
    "depends_on_past": False,
    "retries": 0,
    "retry_delay": timedelta(seconds=15),
    "trigger_rule": "all_success",
}

with DAG(
    dag_id="shopstream_pipeline",
    default_args=default_args,
    description="ShopStream end-to-end PostgreSQL -> HDFS -> Hive -> HBase HFile -> REST API pipeline",
    schedule_interval=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["shopstream", "capstone"],
) as dag:
    t1 = PythonOperator(task_id="validate_postgres", python_callable=task_validate_postgres)
    t2 = PythonOperator(task_id="extract_postgres_to_hdfs", python_callable=task_extract_postgres_to_hdfs, retries=2)
    t3 = PythonOperator(task_id="hive_src_and_bronze", python_callable=task_hive_src_and_bronze)
    t4 = PythonOperator(task_id="hive_silver", python_callable=task_hive_silver)
    t5 = PythonOperator(task_id="hive_gold_dims_and_fact", python_callable=task_hive_gold_dims_and_fact)
    t6 = PythonOperator(task_id="hive_marts_and_checks", python_callable=task_hive_marts_and_checks)
    t7 = PythonOperator(task_id="export_and_hfile_bulk_load", python_callable=task_export_and_hfile_bulk_load, retries=1)
    t8 = PythonOperator(task_id="hbase_reconcile", python_callable=task_hbase_reconcile)
    t9 = PythonOperator(task_id="publish_and_api_checks", python_callable=task_publish_and_api_checks)

    t1 >> t2 >> t3 >> t4 >> t5 >> t6 >> t7 >> t8 >> t9

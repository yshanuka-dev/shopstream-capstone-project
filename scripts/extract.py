#!/usr/bin/env python3
"""
Consistent PostgreSQL -> HDFS snapshot extractor.

Runs all five table exports inside a single REPEATABLE READ read-only transaction,
stages files in HDFS (/shopstream/staging/<run_id>/<table>), verifies row counts
against PostgreSQL, and atomically swaps into /shopstream/landing/<table> only when
all five tables succeed.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Dict, Tuple
import psycopg2


TABLES: Dict[str, str] = {
    "customers": "customer_id,customer_name,email,city,created_date",
    "products": "product_id,product_name,category,list_price,product_status",
    "orders": "order_id,customer_id,order_date,order_status",
    "order_items": "order_item_id,order_id,product_id,quantity,unit_price,discount_pct,net_amount",
    "payments": "payment_id,order_id,amount,payment_date,payment_status",
}


def run_cmd(cmd: list) -> str:
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if proc.returncode != 0:
        raise RuntimeError(
            f"Command failed ({proc.returncode}): {' '.join(cmd)}\n"
            f"STDOUT: {proc.stdout}\nSTDERR: {proc.stderr}"
        )
    return proc.stdout.strip()


def pg_connect():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "localhost"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DATABASE", "shopstream"),
        user=os.getenv("PG_USER", "postgres"),
        password=os.getenv("PG_PASSWORD", "postgres"),
    )


def export_snapshot(local_dir: str) -> Dict[str, Tuple[int, int]]:
    """Export all 5 tables in one REPEATABLE READ snapshot transaction."""
    stats: Dict[str, Tuple[int, int]] = {}
    conn = pg_connect()
    try:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
        with conn.cursor() as cur:
            for table, cols in TABLES.items():
                cur.execute(f"SELECT COUNT(*) FROM public.{table}")
                pg_count = int(cur.fetchone()[0])

                csv_path = os.path.join(local_dir, f"{table}.csv")
                copy_sql = (
                    f"COPY (SELECT {cols} FROM public.{table} ORDER BY 1) "
                    f"TO STDOUT WITH (FORMAT csv)"
                )
                with open(csv_path, "wb") as f:
                    cur.copy_expert(copy_sql, f)

                with open(csv_path, "rb") as f:
                    file_lines = sum(1 for _ in f)

                if file_lines != pg_count:
                    raise RuntimeError(
                        f"Local export mismatch for {table}: pg={pg_count}, csv={file_lines}"
                    )
                stats[table] = (pg_count, file_lines)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return stats


def stage_and_swap_hdfs(container: str, run_id: str, local_dir: str, pg_stats: Dict[str, Tuple[int, int]]) -> Dict[str, dict]:
    container_stage = f"/tmp/shopstream_stage_{run_id}"
    hdfs_stage = f"/shopstream/staging/{run_id}"
    results: Dict[str, dict] = {}

    try:
        run_cmd(["docker", "exec", container, "rm", "-rf", container_stage])
        run_cmd(["docker", "cp", local_dir, f"{container}:{container_stage}"])

        # Stage all 5 files into /shopstream/staging/<run_id>/<table>/ and verify counts.
        stage_script = [
            "set -euo pipefail",
            f"hdfs dfs -rm -r -f {hdfs_stage}",
            f"hdfs dfs -mkdir -p {hdfs_stage}",
        ]
        for table in TABLES:
            stage_script.extend([
                f"hdfs dfs -mkdir -p {hdfs_stage}/{table}",
                f"hdfs dfs -put -f {container_stage}/{table}.csv {hdfs_stage}/{table}/{table}.csv",
            ])
        run_cmd(["docker", "exec", container, "bash", "-c", " && ".join(stage_script)])

        # Verify every HDFS staged file line count against PostgreSQL before swapping.
        for table, (pg_count, _) in pg_stats.items():
            out = run_cmd([
                "docker", "exec", container, "bash", "-c",
                f"hdfs dfs -cat {hdfs_stage}/{table}/{table}.csv | wc -l",
            ])
            hdfs_count = int(out.strip())
            if hdfs_count != pg_count:
                raise RuntimeError(
                    f"HDFS staging count mismatch for {table}: pg={pg_count}, hdfs={hdfs_count}"
                )
            results[table] = {"pg_rows": pg_count, "hdfs_staged_rows": hdfs_count}

        # Atomic-style swap: only executed once all 5 tables verified in staging.
        swap_cmds = ["set -euo pipefail"]
        for table in TABLES:
            landing = f"/shopstream/landing/{table}"
            swap_cmds.extend([
                f"hdfs dfs -mkdir -p {landing}",
                f"hdfs dfs -rm -f -skipTrash {landing}/* || true",
                f"hdfs dfs -mv {hdfs_stage}/{table}/{table}.csv {landing}/{table}.csv",
            ])
        run_cmd(["docker", "exec", container, "bash", "-c", " ; ".join(swap_cmds)])
        run_cmd(["docker", "exec", container, "hdfs", "dfs", "-rm", "-r", "-f", hdfs_stage])
    finally:
        subprocess.run(
            ["docker", "exec", container, "rm", "-rf", container_stage],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="Extract ShopStream PostgreSQL snapshot to HDFS")
    parser.add_argument("--run-id", required=True, help="Unique run identifier for staging")
    parser.add_argument("--container", default=os.getenv("QUICKSTART_CONTAINER", "quickstart"))
    parser.add_argument("--summary-out", default="", help="Optional path to write JSON summary")
    args = parser.parse_args()

    started = time.time()
    tmp_dir = tempfile.mkdtemp(prefix=f"shopstream_extract_{args.run_id}_")
    try:
        pg_stats = export_snapshot(tmp_dir)
        hdfs_stats = stage_and_swap_hdfs(args.container, args.run_id, tmp_dir, pg_stats)
        elapsed = round(time.time() - started, 2)

        summary = {
            "run_id": args.run_id,
            "duration_seconds": elapsed,
            "tables": hdfs_stats,
        }
        print(json.dumps(summary, indent=2))
        if args.summary_out:
            os.makedirs(os.path.dirname(args.summary_out), exist_ok=True)
            with open(args.summary_out, "w", encoding="utf-8") as f:
                json.dump(summary, f, indent=2)
        return 0
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())

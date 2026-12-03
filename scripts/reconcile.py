#!/usr/bin/env python3
"""
Cross-layer reconciliation & automated quality gate for ShopStream.

Checks counts, relationship violations, financial consistency, mart reconciliation,
and HBase generation counts. Exits non-zero on any mismatch so Airflow gates fail fast.
"""

import argparse
from decimal import Decimal
import json
import os
import subprocess
import sys
from typing import Dict, List, Tuple
import happybase
import psycopg2


TABLES = ("customers", "products", "orders", "order_items", "payments")


def run_cmd(cmd: List[str]) -> str:
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if proc.returncode != 0:
        raise RuntimeError(
            f"Command failed ({proc.returncode}): {' '.join(cmd)}\n"
            f"STDOUT: {proc.stdout}\nSTDERR: {proc.stderr}"
        )
    return proc.stdout


def pg_connect():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "localhost"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DATABASE", "shopstream"),
        user=os.getenv("PG_USER", "postgres"),
        password=os.getenv("PG_PASSWORD", "postgres"),
    )


def get_postgres_metrics() -> dict:
    conn = pg_connect()
    try:
        with conn.cursor() as cur:
            counts: Dict[str, int] = {}
            for table in TABLES:
                cur.execute(f"SELECT COUNT(*) FROM public.{table}")
                counts[table] = int(cur.fetchone()[0])

            violation_queries = [
                ("customer_pk_duplicates", "SELECT COUNT(*) FROM (SELECT customer_id FROM public.customers GROUP BY customer_id HAVING COUNT(*) > 1) x"),
                ("product_pk_duplicates", "SELECT COUNT(*) FROM (SELECT product_id FROM public.products GROUP BY product_id HAVING COUNT(*) > 1) x"),
                ("order_pk_duplicates", "SELECT COUNT(*) FROM (SELECT order_id FROM public.orders GROUP BY order_id HAVING COUNT(*) > 1) x"),
                ("order_item_pk_duplicates", "SELECT COUNT(*) FROM (SELECT order_item_id FROM public.order_items GROUP BY order_item_id HAVING COUNT(*) > 1) x"),
                ("payment_pk_duplicates", "SELECT COUNT(*) FROM (SELECT payment_id FROM public.payments GROUP BY payment_id HAVING COUNT(*) > 1) x"),
                ("orders_without_customer", "SELECT COUNT(*) FROM public.orders o LEFT JOIN public.customers c ON o.customer_id=c.customer_id WHERE c.customer_id IS NULL"),
                ("items_without_order", "SELECT COUNT(*) FROM public.order_items i LEFT JOIN public.orders o ON i.order_id=o.order_id WHERE o.order_id IS NULL"),
                ("items_without_product", "SELECT COUNT(*) FROM public.order_items i LEFT JOIN public.products p ON i.product_id=p.product_id WHERE p.product_id IS NULL"),
                ("payments_without_order", "SELECT COUNT(*) FROM public.payments p LEFT JOIN public.orders o ON p.order_id=o.order_id WHERE o.order_id IS NULL"),
            ]
            violations: Dict[str, int] = {}
            for name, sql in violation_queries:
                cur.execute(sql)
                violations[name] = int(cur.fetchone()[0])

            cur.execute(
                """
                SELECT COUNT(DISTINCT o.order_id),
                       COUNT(*),
                       COALESCE(SUM(i.net_amount), 0)
                FROM public.order_items i
                JOIN public.orders o ON i.order_id = o.order_id
                WHERE o.order_status = 'COMPLETED'
                  AND EXISTS (
                      SELECT 1 FROM public.payments p
                      WHERE p.order_id = o.order_id AND p.payment_status = 'PAID'
                  )
                """
            )
            orders_cnt, fact_rows, net_rev = cur.fetchone()
            return {
                "counts": counts,
                "violations": violations,
                "completed_paid_orders": int(orders_cnt),
                "expected_fact_rows": int(fact_rows),
                "expected_net_revenue": Decimal(str(net_rev)).quantize(Decimal("0.01")),
            }
    finally:
        conn.close()


def beeline_tsv(container: str, sql: str) -> List[List[str]]:
    full_sql = f"SET hive.exec.parallel=true;\nSET hive.exec.parallel.thread.number=4;\n{sql}"
    out = run_cmd([
        "docker", "exec", container,
        "beeline", "-u", "jdbc:hive2://localhost:10000/default",
        "--silent=true", "--showHeader=false", "--outputformat=tsv2",
        "-e", full_sql,
    ])
    rows = []
    for line in out.splitlines():
        stripped = line.strip()
        if not stripped or "WARN" in stripped:
            continue
        rows.append(stripped.split("\t"))
    return rows


def get_hdfs_landing_counts(container: str) -> Dict[str, int]:
    script = "; ".join(
        f"echo {t}=$(hdfs dfs -cat /shopstream/landing/{t}/* | wc -l)"
        for t in TABLES
    )
    out = run_cmd(["docker", "exec", container, "bash", "-c", script])
    counts: Dict[str, int] = {}
    for line in out.splitlines():
        if "=" in line:
            k, v = line.strip().split("=", 1)
            counts[k] = int(v)
    return counts


def get_hive_layer_counts(container: str, schema: str) -> Dict[str, int]:
    sql = " UNION ALL ".join(
        f"SELECT '{t}' AS tbl, COUNT(*) AS cnt FROM {schema}.{t}" for t in TABLES
    )
    rows = beeline_tsv(container, sql)
    return {r[0]: int(r[1]) for r in rows}


def get_hive_gold_metrics(container: str) -> dict:
    rows = beeline_tsv(
        container,
        """
        SELECT 'fact_summary' AS k,
               CAST(COUNT(*) AS STRING) AS v1,
               CAST(COUNT(DISTINCT order_id) AS STRING) AS v2,
               CAST(COALESCE(CAST(SUM(net_amount) AS DECIMAL(20,2)), 0) AS STRING) AS v3
        FROM shopstream_gold.fact_sales
        UNION ALL
        SELECT 'dup_items' AS k, CAST(COUNT(*) AS STRING) AS v1, '0' AS v2, '0' AS v3
        FROM (SELECT order_item_id FROM shopstream_gold.fact_sales GROUP BY order_item_id HAVING COUNT(*) > 1) d
        UNION ALL
        SELECT 'orphan_cust' AS k, CAST(COUNT(*) AS STRING) AS v1, '0' AS v2, '0' AS v3
        FROM shopstream_gold.fact_sales f LEFT JOIN shopstream_gold.dim_customer c ON f.customer_key=c.customer_key WHERE c.customer_key IS NULL
        UNION ALL
        SELECT 'orphan_prod' AS k, CAST(COUNT(*) AS STRING) AS v1, '0' AS v2, '0' AS v3
        FROM shopstream_gold.fact_sales f LEFT JOIN shopstream_gold.dim_product p ON f.product_key=p.product_key WHERE p.product_key IS NULL
        UNION ALL
        SELECT 'orphan_date' AS k, CAST(COUNT(*) AS STRING) AS v1, '0' AS v2, '0' AS v3
        FROM shopstream_gold.fact_sales f LEFT JOIN shopstream_gold.dim_date d ON f.date_key=d.date_key WHERE d.date_key IS NULL
        UNION ALL
        SELECT 'invalid_status' AS k, CAST(COUNT(*) AS STRING) AS v1, '0' AS v2, '0' AS v3
        FROM shopstream_gold.fact_sales f JOIN shopstream_silver.orders o ON f.order_id=o.order_id WHERE o.order_status <> 'COMPLETED'
        UNION ALL
        SELECT 'unpaid_rows' AS k, CAST(COUNT(*) AS STRING) AS v1, '0' AS v2, '0' AS v3
        FROM shopstream_gold.fact_sales f WHERE NOT EXISTS (SELECT 1 FROM shopstream_silver.payments p WHERE p.order_id=f.order_id AND p.payment_status='PAID')
        UNION ALL
        SELECT 'wrong_amount' AS k, CAST(COUNT(*) AS STRING) AS v1, '0' AS v2, '0' AS v3
        FROM shopstream_gold.fact_sales f JOIN shopstream_silver.order_items i ON f.order_item_id=i.order_item_id
        WHERE ABS(CAST(i.quantity*i.unit_price*(100-i.discount_pct)/100 - f.net_amount AS DOUBLE)) > 0.01
        """,
    )
    by_key = {r[0]: r[1:] for r in rows}
    fact_rows, orders_cnt, net_rev = by_key["fact_summary"]
    return {
        "fact_rows": int(fact_rows),
        "orders": int(orders_cnt),
        "net_revenue": Decimal(net_rev).quantize(Decimal("0.01")),
        "checks": {k: int(by_key[k][0]) for k in (
            "dup_items", "orphan_cust", "orphan_prod", "orphan_date",
            "invalid_status", "unpaid_rows", "wrong_amount"
        )},
    }


def get_hive_mart_metrics(container: str) -> Dict[str, dict]:
    rows = beeline_tsv(
        container,
        """
        SELECT 'daily_sales' AS m, COUNT(*) AS cnt, COALESCE(CAST(SUM(net_revenue) AS DECIMAL(20,2)), 0) AS rev FROM shopstream_mart.daily_sales
        UNION ALL
        SELECT 'customer_summary' AS m, COUNT(*) AS cnt, COALESCE(CAST(SUM(lifetime_value) AS DECIMAL(20,2)), 0) AS rev FROM shopstream_mart.customer_summary
        UNION ALL
        SELECT 'monthly_category_sales' AS m, COUNT(*) AS cnt, COALESCE(CAST(SUM(net_revenue) AS DECIMAL(20,2)), 0) AS rev FROM shopstream_mart.monthly_category_sales
        """,
    )
    return {
        r[0]: {"rows": int(r[1]), "net_revenue": Decimal(r[2]).quantize(Decimal("0.01"))}
        for r in rows
    }


def get_hbase_counts(generation: str) -> Dict[str, int]:
    host = os.getenv("HBASE_THRIFT_HOST", "localhost")
    port = int(os.getenv("HBASE_THRIFT_PORT", "9090"))
    conn = happybase.Connection(host=host, port=port, transport="buffered", protocol="binary", timeout=10000)
    try:
        table_map = {
            "daily_sales": f"daily_sales_{generation}",
            "customer_summary": f"customer_summary_{generation}",
            "monthly_category_sales": f"monthly_category_{generation}",
        }
        counts: Dict[str, int] = {}
        for mart, hbase_table in table_map.items():
            tbl = conn.table(hbase_table)
            counts[mart] = sum(
                1 for _ in tbl.scan(filter=b"FirstKeyOnlyFilter() AND KeyOnlyFilter()")
            )
        return counts
    finally:
        conn.close()


def assert_eq(report: List[dict], layer: str, item: str, expected, actual) -> None:
    ok = expected == actual
    report.append({
        "layer": layer,
        "item": item,
        "expected": str(expected),
        "actual": str(actual),
        "status": "PASS" if ok else "FAIL",
    })


def main() -> int:
    parser = argparse.ArgumentParser(description="ShopStream Cross-Layer Reconciliation Gate")
    parser.add_argument(
        "--stage",
        required=True,
        choices=["postgres", "hdfs", "bronze", "silver", "gold", "marts", "hbase", "all"],
    )
    parser.add_argument("--container", default=os.getenv("QUICKSTART_CONTAINER", "quickstart"))
    parser.add_argument("--generation", default="", help="HBase generation ID (required for hbase/all)")
    parser.add_argument("--report-out", default="", help="Optional path for JSON report")
    args = parser.parse_args()

    report: List[dict] = []
    print("[reconcile] Querying PostgreSQL...", flush=True)
    pg = get_postgres_metrics()

    if args.stage in ("postgres", "all"):
        for check, val in pg["violations"].items():
            assert_eq(report, "postgres", check, 0, val)
        for table, cnt in pg["counts"].items():
            assert_eq(report, "postgres", f"{table}_rows", cnt, cnt)

    if args.stage in ("hdfs", "all"):
        print("[reconcile] Checking HDFS landing line counts...", flush=True)
        hdfs_counts = get_hdfs_landing_counts(args.container)
        for table in TABLES:
            assert_eq(report, "hdfs_landing", table, pg["counts"][table], hdfs_counts[table])

    if args.stage in ("bronze", "all"):
        print("[reconcile] Checking Hive src & bronze counts...", flush=True)
        src_counts = get_hive_layer_counts(args.container, "shopstream_src")
        bronze_counts = get_hive_layer_counts(args.container, "shopstream_bronze")
        for table in TABLES:
            assert_eq(report, "hive_src", table, pg["counts"][table], src_counts[table])
            assert_eq(report, "hive_bronze", table, pg["counts"][table], bronze_counts[table])

    if args.stage in ("silver", "all"):
        print("[reconcile] Checking Hive silver counts...", flush=True)
        silver_counts = get_hive_layer_counts(args.container, "shopstream_silver")
        for table in TABLES:
            assert_eq(report, "hive_silver", table, pg["counts"][table], silver_counts[table])

    if args.stage in ("gold", "all"):
        print("[reconcile] Checking Hive gold fact_sales & quality gates...", flush=True)
        gold = get_hive_gold_metrics(args.container)
        assert_eq(report, "hive_gold", "fact_sales_rows", pg["expected_fact_rows"], gold["fact_rows"])
        assert_eq(report, "hive_gold", "completed_paid_orders", pg["completed_paid_orders"], gold["orders"])
        assert_eq(report, "hive_gold", "fact_net_revenue", pg["expected_net_revenue"], gold["net_revenue"])
        for check, val in gold["checks"].items():
            assert_eq(report, "hive_gold", check, 0, val)

    marts = None
    if args.stage in ("marts", "all"):
        print("[reconcile] Checking Hive mart net revenues...", flush=True)
        marts = get_hive_mart_metrics(args.container)
        for mart_name, metrics in marts.items():
            assert_eq(report, "hive_mart", f"{mart_name}_net_revenue", pg["expected_net_revenue"], metrics["net_revenue"])

    if args.stage in ("hbase", "all"):
        if not args.generation:
            raise ValueError("--generation is required when --stage is hbase or all")
        print(f"[reconcile] Checking HBase generation {args.generation} counts...", flush=True)
        if marts is None:
            marts = get_hive_mart_metrics(args.container)
        hbase_counts = get_hbase_counts(args.generation)
        for mart_name in ("daily_sales", "customer_summary", "monthly_category_sales"):
            assert_eq(report, "hbase", f"{mart_name}_{args.generation}_rows", marts[mart_name]["rows"], hbase_counts[mart_name])

    print(f"{'LAYER':<14} {'CHECK':<32} {'EXPECTED':<14} {'ACTUAL':<14} {'STATUS'}")
    print("-" * 84)
    failures = 0
    for row in report:
        print(f"{row['layer']:<14} {row['item']:<32} {row['expected']:<14} {row['actual']:<14} {row['status']}")
        if row["status"] != "PASS":
            failures += 1

    if args.report_out:
        os.makedirs(os.path.dirname(args.report_out), exist_ok=True)
        with open(args.report_out, "w", encoding="utf-8") as f:
            json.dump({"stage": args.stage, "failures": failures, "checks": report}, f, indent=2)

    if failures > 0:
        print(f"\nRECONCILIATION FAILED: {failures} check(s) failed.", file=sys.stderr)
        return 1
    print(f"\nRECONCILIATION PASSED ({len(report)} checks).")
    return 0


if __name__ == "__main__":
    sys.exit(main())

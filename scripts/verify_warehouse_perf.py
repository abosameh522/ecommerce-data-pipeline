#!/usr/bin/env python3
"""Verify PostgreSQL 16 partition pruning and buffer efficiency via EXPLAIN (ANALYZE, BUFFERS).

Connects to a live PostgreSQL 16 warehouse, creates disposable unpartitioned baseline
copies of marts.fct_orders and marts.fct_order_items inside a temporary regular schema
(so shared_buffers behavior matches apples-to-apples), runs ANALYZE on both sets, and
compares EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) plans across representative queries.

Example:
    python scripts/verify_warehouse_perf.py --assert-pruning --assert-index-usage \
        --output reports/benchmark_results.json
"""

from __future__ import annotations

import argparse
import json
import os
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg
from dotenv import load_dotenv
from psycopg import sql

PROJECT_DIR = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_DIR / ".env", override=False)

RANGE_BOUND_RE = re.compile(
    r"FOR VALUES FROM \('(\d{4}-\d{2}-\d{2})'\) TO \('(\d{4}-\d{2}-\d{2})'\)",
    re.IGNORECASE,
)
MONTH_ARG_RE = re.compile(r"^(\d{4})-(\d{2})$")
INDEX_NODE_TYPES = frozenset({"Index Scan", "Index Only Scan", "Bitmap Index Scan"})
PARTITIONED_FACTS: tuple[str, ...] = ("fct_orders", "fct_order_items")


@dataclass(frozen=True)
class QuerySpec:
    name: str
    table: str
    description: str
    expect_pruning: bool
    expect_index: bool
    expected_partitions: list[str] | None
    partitioned_query: str
    baseline_query: str


def _next_month_start(month_start: date) -> date:
    if month_start.month == 12:
        return date(month_start.year + 1, 1, 1)
    return date(month_start.year, month_start.month + 1, 1)


def parse_month_arg(value: str) -> date:
    """Parse YYYY-MM into the first day of that month."""
    match = MONTH_ARG_RE.match(value.strip())
    if not match:
        raise ValueError(f"Expected --target-month in YYYY-MM format, got: {value!r}")
    year, month = int(match.group(1)), int(match.group(2))
    return date(year, month, 1)


def parse_partition_bounds(bound_expr: str) -> tuple[date, date] | None:
    """Parse a PostgreSQL RANGE partition bound expression into (start_date, end_date)."""
    match = RANGE_BOUND_RE.search(bound_expr or "")
    if not match:
        return None
    start = date.fromisoformat(match.group(1))
    end = date.fromisoformat(match.group(2))
    return start, end


def expected_partitions_for_range(
    partition_bounds: dict[str, tuple[date, date]],
    start_date: date,
    end_date_exclusive: date,
) -> list[str]:
    """Return sorted child partition names overlapping [start_date, end_date_exclusive)."""
    return sorted(
        name
        for name, (part_start, part_end) in partition_bounds.items()
        if part_start < end_date_exclusive and part_end > start_date
    )


def _walk_plan_node(
    node: dict[str, Any],
    *,
    scan_types: list[str],
    index_names: list[str],
    scanned_relations: list[str],
    subplans_removed: list[int],
) -> None:
    node_type = str(node.get("Node Type", ""))
    actual_loops = int(node.get("Actual Loops", 1))

    if node_type in {"Append", "MergeAppend"}:
        removed = node.get("Subplans Removed")
        if removed is not None:
            subplans_removed.append(int(removed))

    if actual_loops > 0:
        relation_name = node.get("Relation Name")
        index_name = node.get("Index Name")
        if "Scan" in node_type:
            if index_name:
                scan_types.append(f"{node_type}({index_name})")
                index_names.append(str(index_name))
            elif relation_name:
                scan_types.append(f"{node_type}({relation_name})")
            else:
                scan_types.append(node_type)
        if relation_name:
            scanned_relations.append(str(relation_name))

    for child in node.get("Plans", []):
        if isinstance(child, dict):
            _walk_plan_node(
                child,
                scan_types=scan_types,
                index_names=index_names,
                scanned_relations=scanned_relations,
                subplans_removed=subplans_removed,
            )


def extract_plan_metrics(
    explain_json: list[dict[str, Any]] | dict[str, Any],
    attached_partitions: set[str] | None = None,
) -> dict[str, Any]:
    """Extract timing, buffer usage, index usage, and scanned partitions from EXPLAIN JSON."""
    if isinstance(explain_json, list):
        if not explain_json:
            raise ValueError("EXPLAIN JSON output is empty")
        root = explain_json[0]
    else:
        root = explain_json

    plan = root.get("Plan")
    if not isinstance(plan, dict):
        raise ValueError("EXPLAIN JSON payload is missing root 'Plan' object")

    scan_types: list[str] = []
    index_names: list[str] = []
    scanned_relations: list[str] = []
    subplans_removed: list[int] = []
    _walk_plan_node(
        plan,
        scan_types=scan_types,
        index_names=index_names,
        scanned_relations=scanned_relations,
        subplans_removed=subplans_removed,
    )

    shared_hit = int(plan.get("Shared Hit Blocks", 0))
    shared_read = int(plan.get("Shared Read Blocks", 0))
    temp_read = int(plan.get("Temp Read Blocks", 0))
    temp_written = int(plan.get("Temp Written Blocks", 0))
    unique_relations = sorted(set(scanned_relations))
    unique_indexes = sorted(set(index_names))
    unique_scans = sorted(set(scan_types))
    scanned_partitions = (
        sorted(rel for rel in unique_relations if rel in attached_partitions)
        if attached_partitions is not None
        else []
    )
    uses_index = bool(unique_indexes) or any(
        scan.split("(", 1)[0] in INDEX_NODE_TYPES for scan in unique_scans
    )

    return {
        "execution_time_ms": round(float(root.get("Execution Time", 0.0)), 3),
        "planning_time_ms": round(float(root.get("Planning Time", 0.0)), 3),
        "shared_hit_blocks": shared_hit,
        "shared_read_blocks": shared_read,
        "total_shared_blocks": shared_hit + shared_read,
        "temp_read_blocks": temp_read,
        "temp_written_blocks": temp_written,
        "actual_rows": int(plan.get("Actual Rows", 0)),
        "subplans_removed": sum(subplans_removed),
        "scan_types": unique_scans,
        "index_names": unique_indexes,
        "uses_index": uses_index,
        "scanned_relations": unique_relations,
        "scanned_partitions": scanned_partitions,
    }


def summarize_runs(run_metrics: list[dict[str, Any]]) -> dict[str, Any]:
    """Select median execution-time run and record median planning/execution times."""
    if not run_metrics:
        raise ValueError("Cannot summarize an empty list of EXPLAIN runs")
    ordered_exec = sorted(run_metrics, key=lambda item: item["execution_time_ms"])
    ordered_plan = sorted(run_metrics, key=lambda item: item["planning_time_ms"])
    median_idx = len(ordered_exec) // 2
    representative = dict(ordered_exec[median_idx])
    representative["execution_time_ms"] = ordered_exec[median_idx]["execution_time_ms"]
    representative["planning_time_ms"] = ordered_plan[median_idx]["planning_time_ms"]
    representative["all_execution_times_ms"] = [r["execution_time_ms"] for r in run_metrics]
    return representative


def compute_comparison(
    partitioned: dict[str, Any],
    baseline: dict[str, Any],
    total_partitions: int,
    expected_partitions: list[str] | None,
) -> dict[str, Any]:
    """Compute speedup, buffer delta, and partition pruning counts vs baseline."""
    part_ms = max(float(partitioned["execution_time_ms"]), 0.001)
    base_ms = float(baseline["execution_time_ms"])
    part_blocks = int(partitioned["total_shared_blocks"])
    base_blocks = int(baseline["total_shared_blocks"])
    scanned_count = len(partitioned["scanned_partitions"])

    buffer_reduction_pct = (
        round(100.0 * (base_blocks - part_blocks) / base_blocks, 2) if base_blocks > 0 else 0.0
    )
    return {
        "speedup_x": round(base_ms / part_ms, 2),
        "buffer_reduction_blocks": base_blocks - part_blocks,
        "buffer_reduction_pct": buffer_reduction_pct,
        "scanned_partition_count": scanned_count,
        "total_partition_count": total_partitions,
        "pruned_partition_count": max(total_partitions - scanned_count, 0),
        "expected_partition_count": len(expected_partitions) if expected_partitions else None,
    }


def evaluate_query_assertions(
    *,
    query_name: str,
    partitioned: dict[str, Any],
    baseline: dict[str, Any],
    total_partitions: int,
    expected_partitions: list[str] | None,
    expect_pruning: bool,
    expect_index: bool,
    assert_pruning: bool,
    assert_index_usage: bool,
) -> list[str]:
    """Validate partition pruning, buffer reduction, and index usage assertions."""
    failures: list[str] = []
    scanned = partitioned["scanned_partitions"]
    part_blocks = int(partitioned["total_shared_blocks"])
    base_blocks = int(baseline["total_shared_blocks"])

    if assert_pruning and expect_pruning:
        if total_partitions < 2:
            failures.append(
                f"{query_name}: expected >= 2 attached partitions to verify pruning, found {total_partitions}"
            )
        if not expected_partitions:
            failures.append(
                f"{query_name}: no attached child partition overlaps the queried date range"
            )
        if not scanned:
            failures.append(
                f"{query_name}: no child partition appeared in executed plan "
                f"(relations={partitioned['scanned_relations']})"
            )
        elif len(scanned) >= total_partitions:
            failures.append(
                f"{query_name}: partition pruning did not eliminate any partition "
                f"(scanned {len(scanned)}/{total_partitions}: {scanned})"
            )
        if expected_partitions and scanned and set(scanned) != set(expected_partitions):
            failures.append(
                f"{query_name}: scanned partitions {scanned} do not match expected {expected_partitions}"
            )
        if base_blocks >= 2 and part_blocks >= base_blocks:
            failures.append(
                f"{query_name}: expected fewer shared buffer blocks than baseline "
                f"(partitioned={part_blocks}, baseline={base_blocks})"
            )

    if assert_index_usage and expect_index and not partitioned["uses_index"]:
        failures.append(
            f"{query_name}: expected an index scan, got scans={partitioned['scan_types']}"
        )

    return failures


def format_summary_table(results: list[dict[str, Any]]) -> str:
    """Render a concise plain-text summary table for terminal output."""
    headers = (
        "Query",
        "Table",
        "Parts",
        "Exec (ms)",
        "Speedup",
        "Shared Blks",
        "Buf Delta",
        "Index",
        "Status",
    )
    rows: list[tuple[str, ...]] = []
    for item in results:
        comp = item["comparison"]
        part = item["partitioned"]
        base = item["baseline"]
        parts_cell = (
            f"{comp['scanned_partition_count']}/{comp['total_partition_count']}"
            if item["expect_pruning"]
            else f"all({comp['scanned_partition_count']}/{comp['total_partition_count']})"
        )
        exec_cell = f"{base['execution_time_ms']:.2f}->{part['execution_time_ms']:.2f}"
        blks_cell = f"{base['total_shared_blocks']}->{part['total_shared_blocks']}"
        delta_cell = f"{comp['buffer_reduction_pct']:+.1f}%"
        index_cell = "yes" if part["uses_index"] else "no"
        status_cell = "PASS" if item["passed"] else "FAIL"
        rows.append(
            (
                item["query"],
                item["table"],
                parts_cell,
                exec_cell,
                f"{comp['speedup_x']:.2f}x",
                blks_cell,
                delta_cell,
                index_cell,
                status_cell,
            )
        )

    widths = [
        max(len(headers[i]), *(len(row[i]) for row in rows)) if rows else len(headers[i])
        for i in range(len(headers))
    ]
    fmt = "  ".join(f"{{:<{w}}}" for w in widths)
    sep = "  ".join("-" * w for w in widths)
    lines = [fmt.format(*headers), sep]
    lines.extend(fmt.format(*row) for row in rows)
    return "\n".join(lines)


def _open_connection(database_url: str | None) -> psycopg.Connection[Any]:
    if database_url:
        return psycopg.connect(database_url, autocommit=True, connect_timeout=10)

    env_url = os.getenv("DATABASE_URL")
    if env_url:
        return psycopg.connect(env_url, autocommit=True, connect_timeout=10)

    options: dict[str, Any] = {
        "host": os.getenv("DB_HOST", "localhost"),
        "port": os.getenv("DB_PORT", "5432"),
        "dbname": os.getenv("DB_NAME", "ecommerce_warehouse"),
        "user": os.getenv("DB_USER", os.getenv("USER", "postgres")),
        "autocommit": True,
        "connect_timeout": 10,
    }
    if os.getenv("DB_PASSWORD"):
        options["password"] = os.environ["DB_PASSWORD"]
    return psycopg.connect(**options)


def _inspect_partitioned_table(
    conn: psycopg.Connection[Any],
    schema: str,
    table: str,
) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.oid, c.relkind::text
            FROM pg_catalog.pg_class AS c
            JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
            WHERE n.nspname = %s AND c.relname = %s
            """,
            (schema, table),
        )
        row = cur.fetchone()
        if row is None:
            raise RuntimeError(f"Table {schema}.{table} does not exist")
        parent_oid, relkind = row[0], row[1]
        if relkind != "p":
            raise RuntimeError(
                f"Table {schema}.{table} is not declaratively partitioned (relkind={relkind!r})"
            )

        cur.execute(
            """
            SELECT
                child.relname,
                pg_catalog.pg_get_expr(child.relpartbound, child.oid) AS bound_expr,
                pg_catalog.pg_total_relation_size(child.oid) AS total_bytes
            FROM pg_catalog.pg_inherits AS inh
            JOIN pg_catalog.pg_class AS child ON child.oid = inh.inhrelid
            WHERE inh.inhparent = %s
            ORDER BY child.relname
            """,
            (parent_oid,),
        )
        attached: list[str] = []
        bounds: dict[str, tuple[date, date]] = {}
        bounds_str: dict[str, dict[str, str]] = {}
        partitioned_total_bytes = 0
        for child_name, bound_expr, total_bytes in cur.fetchall():
            attached.append(str(child_name))
            partitioned_total_bytes += int(total_bytes or 0)
            parsed = parse_partition_bounds(str(bound_expr or ""))
            if parsed is not None:
                bounds[str(child_name)] = parsed
                bounds_str[str(child_name)] = {
                    "from": parsed[0].isoformat(),
                    "to": parsed[1].isoformat(),
                }

        cur.execute(
            """
            SELECT indexname, indexdef
            FROM pg_catalog.pg_indexes
            WHERE schemaname = %s AND tablename = %s
            ORDER BY indexname
            """,
            (schema, table),
        )
        indexes = [{"name": str(r[0]), "definition": str(r[1])} for r in cur.fetchall()]

        cur.execute(
            sql.SQL("SELECT COUNT(*)::bigint FROM {}.{}").format(
                sql.Identifier(schema), sql.Identifier(table)
            )
        )
        total_rows = int(cur.fetchone()[0])

    return {
        "schema": schema,
        "table": table,
        "relkind": relkind,
        "total_rows": total_rows,
        "attached_partitions": attached,
        "partition_bounds": bounds,
        "partition_bounds_iso": bounds_str,
        "indexes": indexes,
        "partitioned_total_bytes": partitioned_total_bytes,
    }


def _choose_target_month(
    conn: psycopg.Connection[Any],
    schema: str,
    explicit_month: str | None,
) -> date:
    if explicit_month:
        return parse_month_arg(explicit_month)

    with conn.cursor() as cur:
        cur.execute(
            sql.SQL(
                """
                SELECT DATE_TRUNC('month', o.order_purchase_date)::date AS month_start,
                       COUNT(*)::bigint AS order_rows
                FROM {}.fct_orders AS o
                WHERE EXISTS (
                    SELECT 1
                    FROM {}.fct_order_items AS i
                    WHERE i.order_purchase_date >= DATE_TRUNC('month', o.order_purchase_date)::date
                      AND i.order_purchase_date < (
                          DATE_TRUNC('month', o.order_purchase_date)::date + INTERVAL '1 month'
                      )::date
                )
                GROUP BY 1
                ORDER BY 2 DESC, 1 ASC
                LIMIT 1
                """
            ).format(sql.Identifier(schema), sql.Identifier(schema))
        )
        row = cur.fetchone()
    if row is None:
        raise RuntimeError(
            f"Could not locate a populated month present in both {schema}.fct_orders and {schema}.fct_order_items"
        )
    return row[0]


def _pick_sample_values(
    conn: psycopg.Connection[Any],
    schema: str,
    month_start: date,
    month_end: date,
) -> dict[str, str]:
    with conn.cursor() as cur:
        # Choose a selective status inside the target month (prefer canceled/shipped/processing).
        cur.execute(
            sql.SQL(
                """
                SELECT order_status, COUNT(*)::bigint AS cnt
                FROM {}.fct_orders
                WHERE order_purchase_date >= %s
                  AND order_purchase_date < %s
                GROUP BY order_status
                ORDER BY
                    CASE
                        WHEN order_status = 'canceled' THEN 0
                        WHEN order_status = 'shipped' THEN 1
                        WHEN order_status = 'processing' THEN 2
                        ELSE 3
                    END,
                    cnt ASC,
                    order_status ASC
                LIMIT 1
                """
            ).format(sql.Identifier(schema)),
            (month_start, month_end),
        )
        status_row = cur.fetchone()
        if status_row is None:
            raise RuntimeError(
                f"No rows found in {schema}.fct_orders for month {month_start.isoformat()}"
            )

        # Pick a customer_sk present in fct_orders (prefer repeat customers when available).
        cur.execute(
            sql.SQL(
                """
                SELECT customer_sk
                FROM {}.fct_orders
                WHERE customer_sk IS NOT NULL
                GROUP BY customer_sk
                ORDER BY COUNT(*) DESC, customer_sk ASC
                LIMIT 1
                """
            ).format(sql.Identifier(schema))
        )
        cust_row = cur.fetchone()
        if cust_row is None:
            raise RuntimeError(f"No non-null customer_sk found in {schema}.fct_orders")

        # Pick a selective seller_sk active in the target month of fct_order_items.
        cur.execute(
            sql.SQL(
                """
                SELECT seller_sk
                FROM {}.fct_order_items
                WHERE seller_sk IS NOT NULL
                  AND order_purchase_date >= %s
                  AND order_purchase_date < %s
                GROUP BY seller_sk
                ORDER BY COUNT(*) ASC, seller_sk ASC
                LIMIT 1
                """
            ).format(sql.Identifier(schema)),
            (month_start, month_end),
        )
        seller_row = cur.fetchone()
        if seller_row is None:
            raise RuntimeError(
                f"No non-null seller_sk found in {schema}.fct_order_items for month {month_start.isoformat()}"
            )

    return {
        "order_status": str(status_row[0]),
        "customer_sk": str(cust_row[0]),
        "seller_sk": str(seller_row[0]),
    }


def _build_query_specs(
    *,
    schema: str,
    baseline_schema: str,
    month_start: date,
    samples: dict[str, str],
    table_meta: dict[str, dict[str, Any]],
) -> list[QuerySpec]:
    month_end = _next_month_start(month_start)
    submonth_end = min(month_start + timedelta(days=7), month_end)

    orders_expected = expected_partitions_for_range(
        table_meta["fct_orders"]["partition_bounds"], month_start, month_end
    )
    items_expected = expected_partitions_for_range(
        table_meta["fct_order_items"]["partition_bounds"], month_start, month_end
    )
    items_sub_expected = expected_partitions_for_range(
        table_meta["fct_order_items"]["partition_bounds"], month_start, submonth_end
    )

    def _fmt(template: str, target_schema: str, table_name: str, **params: Any) -> str:
        rendered = sql.SQL(template).format(
            target=sql.Identifier(target_schema, table_name),
            dim_customers=sql.Identifier(schema, "dim_customers"),
            dim_sellers=sql.Identifier(schema, "dim_sellers"),
            **{k: sql.Literal(v) for k, v in params.items()},
        )
        return rendered.as_string()

    single_month_tpl = """
        SELECT
            COUNT(*) AS orders,
            COALESCE(SUM(gross_order_value), 0) AS gmv,
            ROUND(AVG(delivery_days), 2) AS avg_delivery_days,
            COUNT(*) FILTER (WHERE is_late_delivery IS TRUE) AS late_orders
        FROM {target}
        WHERE order_purchase_date >= CAST({month_start} AS date)
          AND order_purchase_date < CAST({month_end} AS date)
    """
    status_month_tpl = """
        SELECT
            order_status,
            COUNT(*) AS orders,
            COALESCE(SUM(gross_order_value), 0) AS gmv
        FROM {target}
        WHERE order_status = {order_status}
          AND order_purchase_date >= CAST({month_start} AS date)
          AND order_purchase_date < CAST({month_end} AS date)
        GROUP BY order_status
    """
    customer_hist_tpl = """
        SELECT
            f.order_id,
            f.order_purchase_date,
            f.order_status,
            f.gross_order_value,
            c.customer_state
        FROM {target} AS f
        JOIN {dim_customers} AS c ON c.customer_sk = f.customer_sk
        WHERE f.customer_sk = {customer_sk}
        ORDER BY f.order_purchase_date DESC
    """
    seller_month_tpl = """
        SELECT
            COUNT(DISTINCT i.order_id) AS orders,
            COUNT(*) AS items_sold,
            COALESCE(SUM(i.gross_item_value), 0) AS gross_value,
            s.seller_state
        FROM {target} AS i
        JOIN {dim_sellers} AS s ON s.seller_sk = i.seller_sk
        WHERE i.seller_sk = {seller_sk}
          AND i.order_purchase_date >= CAST({month_start} AS date)
          AND i.order_purchase_date < CAST({month_end} AS date)
        GROUP BY s.seller_state
    """
    submonth_items_tpl = """
        SELECT
            COUNT(DISTINCT order_id) AS orders,
            COALESCE(SUM(unit_price), 0) AS item_revenue,
            COALESCE(SUM(freight_value), 0) AS freight_revenue
        FROM {target}
        WHERE order_purchase_date >= CAST({month_start} AS date)
          AND order_purchase_date < CAST({submonth_end} AS date)
    """

    ms = month_start.isoformat()
    me = month_end.isoformat()
    se = submonth_end.isoformat()

    return [
        QuerySpec(
            name="single_month_revenue_sla",
            table="fct_orders",
            description=f"Single-month revenue and SLA aggregation ({ms} to {me})",
            expect_pruning=True,
            expect_index=False,
            expected_partitions=orders_expected,
            partitioned_query=_fmt(
                single_month_tpl, schema, "fct_orders", month_start=ms, month_end=me
            ),
            baseline_query=_fmt(
                single_month_tpl, baseline_schema, "fct_orders", month_start=ms, month_end=me
            ),
        ),
        QuerySpec(
            name="status_in_month_aggregation",
            table="fct_orders",
            description=(f"Selective status ('{samples['order_status']}') aggregation in {ms[:7]}"),
            expect_pruning=True,
            expect_index=True,
            expected_partitions=orders_expected,
            partitioned_query=_fmt(
                status_month_tpl,
                schema,
                "fct_orders",
                order_status=samples["order_status"],
                month_start=ms,
                month_end=me,
            ),
            baseline_query=_fmt(
                status_month_tpl,
                baseline_schema,
                "fct_orders",
                order_status=samples["order_status"],
                month_start=ms,
                month_end=me,
            ),
        ),
        QuerySpec(
            name="customer_history_lookup",
            table="fct_orders",
            description="Customer order history lookup joined to dim_customers",
            expect_pruning=False,
            expect_index=True,
            expected_partitions=None,
            partitioned_query=_fmt(
                customer_hist_tpl, schema, "fct_orders", customer_sk=samples["customer_sk"]
            ),
            baseline_query=_fmt(
                customer_hist_tpl,
                baseline_schema,
                "fct_orders",
                customer_sk=samples["customer_sk"],
            ),
        ),
        QuerySpec(
            name="seller_in_month_lookup",
            table="fct_order_items",
            description=f"Seller point-in-time join in {ms[:7]}",
            expect_pruning=True,
            expect_index=True,
            expected_partitions=items_expected,
            partitioned_query=_fmt(
                seller_month_tpl,
                schema,
                "fct_order_items",
                seller_sk=samples["seller_sk"],
                month_start=ms,
                month_end=me,
            ),
            baseline_query=_fmt(
                seller_month_tpl,
                baseline_schema,
                "fct_order_items",
                seller_sk=samples["seller_sk"],
                month_start=ms,
                month_end=me,
            ),
        ),
        QuerySpec(
            name="submonth_items_window",
            table="fct_order_items",
            description=f"7-day item revenue window ({ms} to {se})",
            expect_pruning=True,
            expect_index=False,
            expected_partitions=items_sub_expected,
            partitioned_query=_fmt(
                submonth_items_tpl, schema, "fct_order_items", month_start=ms, submonth_end=se
            ),
            baseline_query=_fmt(
                submonth_items_tpl,
                baseline_schema,
                "fct_order_items",
                month_start=ms,
                submonth_end=se,
            ),
        ),
    ]


def _run_explain(
    conn: psycopg.Connection[Any],
    query: str,
    *,
    attached_partitions: set[str],
    warmup: int,
    runs: int,
) -> dict[str, Any]:
    explain_sql = f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {query}"
    with conn.cursor() as cur:
        for _ in range(warmup):
            cur.execute(explain_sql)
            cur.fetchone()

        collected: list[dict[str, Any]] = []
        for _ in range(runs):
            cur.execute(explain_sql)
            payload = cur.fetchone()[0]
            collected.append(extract_plan_metrics(payload, attached_partitions=attached_partitions))
    return summarize_runs(collected)


def run_verification(
    *,
    database_url: str | None = None,
    schema: str = "marts",
    target_month: str | None = None,
    runs: int = 3,
    warmup: int = 1,
    assert_pruning: bool = False,
    assert_index_usage: bool = False,
    baseline_schema: str | None = None,
    printer: Callable[[str], None] = print,
) -> dict[str, Any]:
    """Execute live PostgreSQL EXPLAIN (ANALYZE, BUFFERS) verification and return report dict."""
    if runs < 1:
        raise ValueError("--runs must be >= 1")
    if warmup < 0:
        raise ValueError("--warmup must be >= 0")

    temp_schema = baseline_schema or f"_perf_baseline_{uuid4().hex[:8]}"
    with _open_connection(database_url) as conn:
        pg_version = str(conn.execute("SHOW server_version").fetchone()[0])
        table_meta = {
            name: _inspect_partitioned_table(conn, schema, name) for name in PARTITIONED_FACTS
        }
        chosen_month = _choose_target_month(conn, schema, target_month)
        month_end = _next_month_start(chosen_month)
        samples = _pick_sample_values(conn, schema, chosen_month, month_end)

        try:
            conn.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(temp_schema))
            )
            conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(temp_schema)))

            for table_name in PARTITIONED_FACTS:
                # Build an unpartitioned, unindexed baseline copy in a regular schema so
                # PostgreSQL uses shared_buffers identically for both sides.
                conn.execute(
                    sql.SQL("CREATE TABLE {}.{} AS SELECT * FROM {}.{}").format(
                        sql.Identifier(temp_schema),
                        sql.Identifier(table_name),
                        sql.Identifier(schema),
                        sql.Identifier(table_name),
                    )
                )
                size_bytes = int(
                    conn.execute(
                        sql.SQL("SELECT pg_catalog.pg_total_relation_size({}::regclass)").format(
                            sql.Literal(f"{temp_schema}.{table_name}")
                        )
                    ).fetchone()[0]
                )
                table_meta[table_name]["baseline_total_bytes"] = size_bytes
                conn.execute(
                    sql.SQL("ANALYZE {}.{}").format(
                        sql.Identifier(temp_schema), sql.Identifier(table_name)
                    )
                )
                conn.execute(
                    sql.SQL("ANALYZE {}.{}").format(
                        sql.Identifier(schema), sql.Identifier(table_name)
                    )
                )

            specs = _build_query_specs(
                schema=schema,
                baseline_schema=temp_schema,
                month_start=chosen_month,
                samples=samples,
                table_meta=table_meta,
            )

            query_results: list[dict[str, Any]] = []
            all_failures: list[str] = []
            for spec in specs:
                attached_set = set(table_meta[spec.table]["attached_partitions"])
                total_partitions = len(attached_set)

                base_metrics = _run_explain(
                    conn,
                    spec.baseline_query,
                    attached_partitions=set(),
                    warmup=warmup,
                    runs=runs,
                )
                part_metrics = _run_explain(
                    conn,
                    spec.partitioned_query,
                    attached_partitions=attached_set,
                    warmup=warmup,
                    runs=runs,
                )
                comparison = compute_comparison(
                    part_metrics,
                    base_metrics,
                    total_partitions=total_partitions,
                    expected_partitions=spec.expected_partitions,
                )
                failures = evaluate_query_assertions(
                    query_name=spec.name,
                    partitioned=part_metrics,
                    baseline=base_metrics,
                    total_partitions=total_partitions,
                    expected_partitions=spec.expected_partitions,
                    expect_pruning=spec.expect_pruning,
                    expect_index=spec.expect_index,
                    assert_pruning=assert_pruning,
                    assert_index_usage=assert_index_usage,
                )
                all_failures.extend(failures)
                query_results.append(
                    {
                        "query": spec.name,
                        "table": spec.table,
                        "description": spec.description,
                        "expect_pruning": spec.expect_pruning,
                        "expect_index": spec.expect_index,
                        "expected_partitions": spec.expected_partitions,
                        "baseline": base_metrics,
                        "partitioned": part_metrics,
                        "comparison": comparison,
                        "passed": len(failures) == 0,
                        "failures": failures,
                    }
                )
        finally:
            conn.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(temp_schema))
            )

    serializable_tables = {
        name: {
            "schema": meta["schema"],
            "table": meta["table"],
            "relkind": meta["relkind"],
            "total_rows": meta["total_rows"],
            "attached_partition_count": len(meta["attached_partitions"]),
            "attached_partitions": meta["attached_partitions"],
            "partition_bounds": meta["partition_bounds_iso"],
            "indexes": meta["indexes"],
            "partitioned_total_bytes": meta["partitioned_total_bytes"],
            "baseline_total_bytes": meta.get("baseline_total_bytes", 0),
        }
        for name, meta in table_meta.items()
    }

    report: dict[str, Any] = {
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "postgresql_version": pg_version,
        "warehouse_schema": schema,
        "target_month": chosen_month.strftime("%Y-%m"),
        "samples": samples,
        "runs_per_query": runs,
        "warmup_runs": warmup,
        "assertions": {
            "assert_pruning": assert_pruning,
            "assert_index_usage": assert_index_usage,
        },
        "all_passed": len(all_failures) == 0,
        "failures": all_failures,
        "tables": serializable_tables,
        "queries": query_results,
    }

    printer(
        f"PostgreSQL {pg_version} | schema={schema} | target_month={report['target_month']} | "
        f"runs={runs} (warmup={warmup})"
    )
    printer(format_summary_table(query_results))
    if all_failures:
        printer("\nAssertion failures:")
        for msg in all_failures:
            printer(f"  - {msg}")
    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Compare EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) plans for partitioned marts "
            "fact tables against a disposable unpartitioned baseline."
        )
    )
    parser.add_argument(
        "--database-url",
        default=None,
        help="Optional PostgreSQL connection URL (defaults to DATABASE_URL or DB_* env vars).",
    )
    parser.add_argument(
        "--schema",
        default="marts",
        help="Warehouse schema containing fct_orders and fct_order_items (default: marts).",
    )
    parser.add_argument(
        "--target-month",
        default=None,
        help="Target month in YYYY-MM format (defaults to most populated shared month).",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=3,
        help="Timed EXPLAIN (ANALYZE, BUFFERS) iterations per query (default: 3).",
    )
    parser.add_argument(
        "--warmup",
        type=int,
        default=1,
        help="Warmup iterations per query before timing (default: 1).",
    )
    parser.add_argument(
        "--assert-pruning",
        action="store_true",
        help="Exit non-zero if partition pruning or shared buffer reductions fail.",
    )
    parser.add_argument(
        "--assert-index-usage",
        action="store_true",
        help="Exit non-zero if index-targeted queries do not use an index scan.",
    )
    parser.add_argument(
        "--baseline-schema",
        default=None,
        help="Optional disposable schema name for unpartitioned baseline tables.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional path to write machine-readable JSON report (e.g. reports/benchmark_results.json).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    report = run_verification(
        database_url=args.database_url,
        schema=args.schema,
        target_month=args.target_month,
        runs=args.runs,
        warmup=args.warmup,
        assert_pruning=args.assert_pruning,
        assert_index_usage=args.assert_index_usage,
        baseline_schema=args.baseline_schema,
    )
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(f"\nSaved verification report to {args.output}")
    return 0 if report["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

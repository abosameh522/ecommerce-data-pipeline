#!/usr/bin/env python3
"""Verify the live Docker Compose Airflow + dbt + PostgreSQL 16 backfill lifecycle.

Drives the headless Compose stack (postgres-warehouse, postgres-airflow, airflow-init,
airflow-scheduler) through deterministic Day 1 -> Day 2 -> Day 1 (x2) DAG runs plus
weekly warehouse maintenance, asserting idempotency, late-arriving state preservation,
SCD Type 2 history, Parquet quarantine accounting, Decimal/NUMERIC(18, 2) precision,
partition pruning, and headless RAM budget compliance.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
import pyarrow.parquet as pq
from dotenv import dotenv_values
from psycopg import sql

PROJECT_DIR = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from fetch_data import generate_e2e_fixture  # noqa: E402

HEADLESS_SERVICES: tuple[str, ...] = (
    "postgres-warehouse",
    "postgres-airflow",
    "airflow-init",
    "airflow-scheduler",
)
HEADLESS_CONTAINER_NAMES: tuple[str, ...] = (
    "ecommerce_postgres_warehouse",
    "ecommerce_postgres_airflow",
    "ecommerce_airflow_scheduler",
)
DEFAULT_MAX_MEMORY_MIB = 3584.0
MEMORY_SIZE_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([KMGT]?i?B)\s*$", re.IGNORECASE)
SIZE_MULTIPLIERS_MIB: dict[str, float] = {
    "b": 1.0 / (1024.0 * 1024.0),
    "kb": 1000.0 / (1024.0 * 1024.0),
    "kib": 1.0 / 1024.0,
    "mb": 1000.0 * 1000.0 / (1024.0 * 1024.0),
    "mib": 1.0,
    "gb": 1000.0 * 1000.0 * 1000.0 / (1024.0 * 1024.0),
    "gib": 1024.0,
    "tb": 1000.0**4 / (1024.0 * 1024.0),
    "tib": 1024.0 * 1024.0,
}

# Business-state columns compared across Day 2 -> Day 1 replay x2.
# Volatile run-tracking columns (ingested_at, dbt_updated_at, load_batch_id) are excluded
# because each ingestion replay assigns a fresh load_batch_id/timestamp.
RAW_PK_SPECS: dict[str, tuple[str, ...]] = {
    "customers": ("customer_id", "batch_date"),
    "sellers": ("seller_id", "batch_date"),
    "category_translations": ("product_category_name", "batch_date"),
    "products": ("product_id", "batch_date"),
    "orders": ("order_id", "batch_date"),
    "order_items": ("order_id", "order_item_id", "batch_date"),
    "order_payments": ("order_id", "payment_sequential", "batch_date"),
}

SNAPSHOT_TABLES: dict[str, tuple[str, ...]] = {
    "snap_customers": (
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
        "effective_batch_date",
        "attribute_effective_at",
        "last_batch_date",
        "dbt_scd_id",
        "dbt_valid_from",
        "dbt_valid_to",
    ),
    "snap_sellers": (
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
        "effective_batch_date",
        "attribute_effective_at",
        "last_batch_date",
        "dbt_scd_id",
        "dbt_valid_from",
        "dbt_valid_to",
    ),
}

MARTS_COMPARE_SPECS: dict[str, tuple[str, ...]] = {
    "dim_customers": (
        "customer_sk",
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
        "valid_from",
        "valid_to",
        "is_current",
    ),
    "dim_sellers": (
        "seller_sk",
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
        "valid_from",
        "valid_to",
        "is_current",
    ),
    "dim_products": (
        "product_sk",
        "product_id",
        "category_pt",
        "category_en",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
        "product_photos_qty",
        "last_batch_date",
    ),
    "fct_orders": (
        "order_id",
        "order_purchase_date",
        "customer_sk",
        "customer_id",
        "purchase_date_key",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "approval_hours",
        "delivery_days",
        "delay_vs_estimate_days",
        "is_delivered",
        "is_canceled",
        "is_late_delivery",
        "item_count",
        "item_subtotal",
        "freight_total",
        "gross_order_value",
        "total_payment_value",
        "payment_variance",
        "first_batch_date",
        "last_batch_date",
    ),
    "fct_order_items": (
        "order_id",
        "order_item_id",
        "order_purchase_date",
        "customer_sk",
        "seller_sk",
        "product_sk",
        "purchase_date_key",
        "quantity",
        "unit_price",
        "freight_value",
        "gross_item_value",
        "shipping_limit_date",
        "order_status",
        "is_late_delivery",
        "first_batch_date",
        "last_batch_date",
    ),
    "fct_payments": (
        "payment_sk",
        "order_id",
        "payment_sequential",
        "customer_sk",
        "purchase_date_key",
        "order_purchase_date",
        "payment_type",
        "payment_installments",
        "payment_value",
        "order_status",
        "first_batch_date",
        "last_batch_date",
    ),
    "mart_monthly_sales": (
        "order_month",
        "total_orders",
        "delivered_orders",
        "canceled_orders",
        "item_revenue",
        "freight_revenue",
        "gross_merchandise_value",
        "mom_gmv_growth_pct",
        "avg_delivery_days",
        "late_delivery_rate_pct",
    ),
}


def parse_memory_to_mib(raw: str) -> float:
    """Parse a docker stats memory string such as '256.5MiB' or '1.2GiB' into MiB."""
    match = MEMORY_SIZE_RE.match(raw)
    if not match:
        raise ValueError(f"Unrecognized docker memory size string: {raw!r}")
    value = float(match.group(1))
    unit = match.group(2).lower()
    if unit not in SIZE_MULTIPLIERS_MIB:
        raise ValueError(f"Unsupported docker memory unit: {unit!r}")
    return value * SIZE_MULTIPLIERS_MIB[unit]


def parse_docker_stats_output(
    stdout: str,
    *,
    container_filter: set[str] | None = None,
) -> dict[str, Any]:
    """Parse newline-delimited JSON lines from `docker stats --no-stream --format '{{json .}}'`."""
    containers: dict[str, dict[str, Any]] = {}
    total_mib = 0.0
    for line in stdout.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        payload = json.loads(stripped)
        name = str(payload.get("Name", "")).lstrip("/")
        if container_filter is not None and name not in container_filter:
            continue
        mem_usage_field = str(payload.get("MemUsage", ""))
        used_raw, _, limit_raw = mem_usage_field.partition("/")
        used_mib = parse_memory_to_mib(used_raw)
        limit_mib = parse_memory_to_mib(limit_raw) if limit_raw.strip() else 0.0
        containers[name] = {
            "used_raw": used_raw.strip(),
            "limit_raw": limit_raw.strip(),
            "used_mib": round(used_mib, 2),
            "limit_mib": round(limit_mib, 2),
            "mem_perc": str(payload.get("MemPerc", "")).strip(),
        }
        total_mib += used_mib

    return {
        "containers": containers,
        "total_used_mib": round(total_mib, 2),
    }


def _normalize_cell(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return f"{value:.2f}"
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat() if value.tzinfo else value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return value


def hash_table_rows(rows: list[tuple[Any, ...]]) -> dict[str, Any]:
    """Build a deterministic canonical row count + SHA-256 digest for table rows."""
    encoded = [json.dumps([_normalize_cell(cell) for cell in row], sort_keys=False) for row in rows]
    encoded.sort()
    digest = hashlib.sha256("\n".join(encoded).encode("utf-8")).hexdigest()
    return {"row_count": len(encoded), "sha256": digest}


def diff_warehouse_snapshots(
    baseline: dict[str, dict[str, Any]],
    candidate: dict[str, dict[str, Any]],
    *,
    label: str,
) -> list[str]:
    """Compare two canonical table-snapshot dictionaries and return human-readable mismatches."""
    failures: list[str] = []
    all_tables = sorted(set(baseline) | set(candidate))
    for table_name in all_tables:
        if table_name not in baseline:
            failures.append(f"{label}: unexpected table {table_name} present after replay")
            continue
        if table_name not in candidate:
            failures.append(f"{label}: missing table {table_name} after replay")
            continue
        base_entry = baseline[table_name]
        cand_entry = candidate[table_name]
        if base_entry != cand_entry:
            failures.append(
                f"{label}: {table_name} drifted after replay "
                f"(baseline rows={base_entry['row_count']} sha={base_entry['sha256'][:12]}, "
                f"after rows={cand_entry['row_count']} sha={cand_entry['sha256'][:12]})"
            )
    return failures


def validate_quarantine_histogram(
    reason_counts: dict[str, int],
    total_rows: int,
    *,
    expected_reasons: dict[str, int],
    expected_total: int,
    batch_date: str,
) -> list[str]:
    """Assert exact total and per-reason quarantine counts for a batch date."""
    failures: list[str] = []
    if total_rows != expected_total:
        failures.append(
            f"quarantine[{batch_date}]: expected {expected_total} rows, found {total_rows}"
        )
    if dict(sorted(reason_counts.items())) != dict(sorted(expected_reasons.items())):
        failures.append(
            f"quarantine[{batch_date}]: reason histogram mismatch "
            f"(expected={dict(sorted(expected_reasons.items()))}, "
            f"actual={dict(sorted(reason_counts.items()))})"
        )
    return failures


def validate_scd2_rows(
    rows: list[tuple[Any, ...]],
    *,
    entity_label: str,
    entity_id: str,
    expected_count: int,
    day1_date: str,
    day2_date: str,
) -> list[str]:
    """Validate SCD Type 2 rows (valid_from, valid_to, is_current, city, state, zip)."""
    failures: list[str] = []
    if len(rows) != expected_count:
        failures.append(
            f"scd2[{entity_label}={entity_id}]: expected {expected_count} rows, found {len(rows)}"
        )
        return failures

    ordered = sorted(rows, key=lambda r: r[0])
    expected_d1 = datetime.fromisoformat(f"{day1_date}T00:00:00+00:00")
    expected_d2 = datetime.fromisoformat(f"{day2_date}T00:00:00+00:00")

    for prev_row, next_row in zip(ordered, ordered[1:], strict=False):
        if prev_row[1] is None or prev_row[1] > next_row[0]:
            failures.append(
                f"scd2[{entity_label}={entity_id}]: overlapping validity windows "
                f"{prev_row[:2]} vs {next_row[:2]}"
            )

    if expected_count == 1:
        vf, vt, is_cur = ordered[0][:3]
        if vf != expected_d1 or vt is not None or is_cur is not True:
            failures.append(
                f"scd2[{entity_label}={entity_id}]: unchanged row mismatch "
                f"(valid_from={vf}, valid_to={vt}, is_current={is_cur})"
            )
    elif expected_count == 2:
        v1_from, v1_to, v1_cur, v1_city, v1_state, v1_zip = ordered[0]
        v2_from, v2_to, v2_cur, v2_city, v2_state, v2_zip = ordered[1]
        if v1_from != expected_d1 or v1_to != expected_d2 or v1_cur is not False:
            failures.append(
                f"scd2[{entity_label}={entity_id}]: historical v1 bounds mismatch "
                f"(valid_from={v1_from}, valid_to={v1_to}, is_current={v1_cur})"
            )
        if v2_from != expected_d2 or v2_to is not None or v2_cur is not True:
            failures.append(
                f"scd2[{entity_label}={entity_id}]: current v2 bounds mismatch "
                f"(valid_from={v2_from}, valid_to={v2_to}, is_current={v2_cur})"
            )
        if (v1_city, v1_state, v1_zip) == (v2_city, v2_state, v2_zip):
            failures.append(
                f"scd2[{entity_label}={entity_id}]: relocated entity attributes did not change"
            )
    return failures


def _load_compose_env(env_file: Path | None) -> dict[str, str]:
    merged = dict(os.environ)
    candidate_file = env_file if env_file is not None else PROJECT_DIR / ".env"
    if candidate_file.is_file():
        for key, value in dotenv_values(candidate_file).items():
            if value is not None and key not in merged:
                merged[key] = value
    if "AIRFLOW_UID" not in merged and hasattr(os, "getuid"):
        merged["AIRFLOW_UID"] = str(os.getuid())
    merged.setdefault("DB_HOST", "127.0.0.1")
    merged.setdefault("DB_PORT", "5432")
    merged.setdefault("DB_NAME", "ecommerce_warehouse")
    merged.setdefault("DB_USER", "pipeline_user")
    merged.setdefault("DB_PASSWORD", "pipeline_e2e_pw")
    merged.setdefault("AIRFLOW_DB_NAME", "airflow_meta")
    merged.setdefault("AIRFLOW_DB_USER", "airflow")
    merged.setdefault("AIRFLOW_DB_PASSWORD", "airflow_e2e_pw")
    merged.setdefault("AIRFLOW_ADMIN_USER", "admin")
    merged.setdefault("AIRFLOW_ADMIN_PASSWORD", "admin_e2e_pw")
    merged.setdefault("PIPELINE_PAYMENT_TOLERANCE", "0.05")
    merged.setdefault("PIPELINE_ALLOW_EMPTY_LANDING", "false")
    merged.setdefault("PIPELINE_INIT_SCHEMA", "false")
    return merged


def _run_cmd(
    args: list[str],
    *,
    env: dict[str, str],
    cwd: Path = PROJECT_DIR,
    capture: bool = False,
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        args,
        cwd=cwd,
        env=env,
        text=True,
        capture_output=capture,
        check=False,
    )
    if result.returncode != 0:
        detail = ""
        if capture:
            detail = f"\nSTDOUT:\n{result.stdout[-4000:]}\nSTDERR:\n{result.stderr[-4000:]}"
        raise RuntimeError(f"Command failed (exit {result.returncode}): {' '.join(args)}{detail}")
    return result


def _compose_cmd(compose_file: Path, *extra: str) -> list[str]:
    return ["docker", "compose", "-f", str(compose_file), *extra]


def _wait_for_stack_healthy(
    compose_file: Path,
    env: dict[str, str],
    *,
    timeout_seconds: int = 180,
) -> None:
    deadline = time.monotonic() + timeout_seconds
    required = ("postgres-warehouse", "postgres-airflow", "airflow-scheduler")
    while time.monotonic() < deadline:
        proc = subprocess.run(
            _compose_cmd(compose_file, "ps", "--format", "json"),
            cwd=PROJECT_DIR,
            env=env,
            text=True,
            capture_output=True,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            states: dict[str, str] = {}
            raw = proc.stdout.strip()
            try:
                parsed = json.loads(raw)
                items = parsed if isinstance(parsed, list) else [parsed]
            except json.JSONDecodeError:
                items = [json.loads(line) for line in raw.splitlines() if line.strip()]
            for item in items:
                svc = str(item.get("Service", ""))
                health = str(item.get("Health", ""))
                state = str(item.get("State", ""))
                states[svc] = health or state
            if all(states.get(svc) == "healthy" for svc in required):
                return
        time.sleep(3)
    raise TimeoutError(
        f"Headless Docker Compose stack did not reach healthy state within {timeout_seconds}s"
    )


def _open_warehouse_conn(env: dict[str, str]) -> psycopg.Connection[Any]:
    # Compose binds postgres-warehouse on 127.0.0.1:${DB_PORT}.
    host = env.get("DB_HOST", "127.0.0.1")
    if host == "postgres-warehouse":
        host = "127.0.0.1"
    return psycopg.connect(
        host=host,
        port=int(env.get("DB_PORT", "5432")),
        dbname=env.get("DB_NAME", "ecommerce_warehouse"),
        user=env.get("DB_USER", "pipeline_user"),
        password=env.get("DB_PASSWORD", ""),
        connect_timeout=10,
        autocommit=True,
    )


def _read_parquet_reasons(path: Path) -> tuple[int, dict[str, int]]:
    if not path.is_file():
        raise FileNotFoundError(f"Expected quarantine Parquet file missing: {path}")
    table = pq.read_table(path)
    reasons = table.column("rejection_reason").to_pylist()
    counts = Counter(str(r) for r in reasons)
    return table.num_rows, dict(sorted(counts.items()))


def _capture_warehouse_snapshot(conn: psycopg.Connection[Any]) -> dict[str, dict[str, Any]]:
    snapshot: dict[str, dict[str, Any]] = {}
    with conn.cursor() as cur:
        for table_name, cols in {
            "customers": (
                "customer_id",
                "customer_unique_id",
                "customer_zip_code_prefix",
                "customer_city",
                "customer_state",
                "batch_date",
            ),
            "sellers": (
                "seller_id",
                "seller_zip_code_prefix",
                "seller_city",
                "seller_state",
                "batch_date",
            ),
            "category_translations": (
                "product_category_name",
                "product_category_name_english",
                "batch_date",
            ),
            "products": (
                "product_id",
                "product_category_name",
                "product_name_length",
                "product_description_length",
                "product_photos_qty",
                "product_weight_g",
                "product_length_cm",
                "product_height_cm",
                "product_width_cm",
                "batch_date",
            ),
            "orders": (
                "order_id",
                "customer_id",
                "order_status",
                "order_purchase_timestamp",
                "order_approved_at",
                "order_delivered_carrier_date",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
                "batch_date",
            ),
            "order_items": (
                "order_id",
                "order_item_id",
                "product_id",
                "seller_id",
                "shipping_limit_date",
                "price",
                "freight_value",
                "batch_date",
            ),
            "order_payments": (
                "order_id",
                "payment_sequential",
                "payment_type",
                "payment_installments",
                "payment_value",
                "batch_date",
            ),
        }.items():
            cur.execute(
                sql.SQL("SELECT {} FROM raw.{}").format(
                    sql.SQL(", ").join(sql.Identifier(c) for c in cols),
                    sql.Identifier(table_name),
                )
            )
            snapshot[f"raw.{table_name}"] = hash_table_rows(cur.fetchall())

        for snap_name, cols in SNAPSHOT_TABLES.items():
            cur.execute(
                sql.SQL("SELECT {} FROM snapshots.{}").format(
                    sql.SQL(", ").join(sql.Identifier(c) for c in cols),
                    sql.Identifier(snap_name),
                )
            )
            snapshot[f"snapshots.{snap_name}"] = hash_table_rows(cur.fetchall())

        for mart_name, cols in MARTS_COMPARE_SPECS.items():
            cur.execute(
                sql.SQL("SELECT {} FROM marts.{}").format(
                    sql.SQL(", ").join(sql.Identifier(c) for c in cols),
                    sql.Identifier(mart_name),
                )
            )
            snapshot[f"marts.{mart_name}"] = hash_table_rows(cur.fetchall())

    return snapshot


def _fetch_late_order_states(
    conn: psycopg.Connection[Any], order_ids: list[str]
) -> dict[str, dict[str, Any]]:
    states: dict[str, dict[str, Any]] = {}
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                order_id,
                order_status,
                order_delivered_carrier_date,
                order_delivered_customer_date,
                first_batch_date,
                last_batch_date,
                load_batch_id
            FROM marts.fct_orders
            WHERE order_id = ANY(%s)
            ORDER BY order_id
            """,
            (order_ids,),
        )
        for row in cur.fetchall():
            states[str(row[0])] = {
                "order_status": str(row[1]),
                "order_delivered_carrier_date": _normalize_cell(row[2]),
                "order_delivered_customer_date": _normalize_cell(row[3]),
                "first_batch_date": _normalize_cell(row[4]),
                "last_batch_date": _normalize_cell(row[5]),
                "load_batch_id": str(row[6]),
            }
    return states


def _assert_zero_duplicates(conn: psycopg.Connection[Any]) -> dict[str, int]:
    checks: list[tuple[str, str]] = []
    for tbl, pk_cols in RAW_PK_SPECS.items():
        cols_expr = ", ".join(pk_cols)
        checks.append(
            (
                f"raw.{tbl}",
                f"SELECT COUNT(*)::integer FROM ("
                f"SELECT 1 FROM raw.{tbl} GROUP BY {cols_expr} HAVING COUNT(*) > 1) AS d",
            )
        )
    checks.extend(
        [
            (
                "snapshots.snap_customers (version key)",
                "SELECT COUNT(*)::integer FROM ("
                "SELECT 1 FROM snapshots.snap_customers "
                "GROUP BY customer_id, dbt_valid_from HAVING COUNT(*) > 1) AS d",
            ),
            (
                "snapshots.snap_customers (open current)",
                "SELECT COUNT(*)::integer FROM ("
                "SELECT 1 FROM snapshots.snap_customers WHERE dbt_valid_to IS NULL "
                "GROUP BY customer_id HAVING COUNT(*) > 1) AS d",
            ),
            (
                "snapshots.snap_sellers (version key)",
                "SELECT COUNT(*)::integer FROM ("
                "SELECT 1 FROM snapshots.snap_sellers "
                "GROUP BY seller_id, dbt_valid_from HAVING COUNT(*) > 1) AS d",
            ),
            (
                "snapshots.snap_sellers (open current)",
                "SELECT COUNT(*)::integer FROM ("
                "SELECT 1 FROM snapshots.snap_sellers WHERE dbt_valid_to IS NULL "
                "GROUP BY seller_id HAVING COUNT(*) > 1) AS d",
            ),
            (
                "marts.fct_orders",
                "SELECT COUNT(*)::integer FROM ("
                "SELECT 1 FROM marts.fct_orders GROUP BY order_id HAVING COUNT(*) > 1) AS d",
            ),
            (
                "marts.fct_order_items",
                "SELECT COUNT(*)::integer FROM ("
                "SELECT 1 FROM marts.fct_order_items "
                "GROUP BY order_id, order_item_id HAVING COUNT(*) > 1) AS d",
            ),
            (
                "marts.fct_payments",
                "SELECT COUNT(*)::integer FROM ("
                "SELECT 1 FROM marts.fct_payments "
                "GROUP BY order_id, payment_sequential HAVING COUNT(*) > 1) AS d",
            ),
            (
                "audit.dq_audit_log",
                "SELECT COUNT(*)::integer FROM ("
                "SELECT 1 FROM audit.dq_audit_log "
                "GROUP BY batch_date, check_name, source_table HAVING COUNT(*) > 1) AS d",
            ),
        ]
    )
    results: dict[str, int] = {}
    with conn.cursor() as cur:
        for label, query in checks:
            dup_count = int(cur.execute(query).fetchone()[0])
            results[label] = dup_count
            if dup_count != 0:
                raise AssertionError(f"Duplicate keys detected in {label}: {dup_count}")
    return results


def _assert_scd2_and_point_in_time(
    conn: psycopg.Connection[Any],
    manifest: dict[str, Any],
) -> dict[str, Any]:
    day1 = manifest["day1_date"]
    day2 = manifest["day2_date"]
    failures: list[str] = []

    with conn.cursor() as cur:
        # Global overlap checks across dim_customers and dim_sellers.
        for table, key_col in (("dim_customers", "customer_id"), ("dim_sellers", "seller_id")):
            overlap_count = int(
                cur.execute(
                    sql.SQL(
                        """
                        SELECT COUNT(*)::integer
                        FROM marts.{tbl} AS a
                        JOIN marts.{tbl} AS b
                          ON a.{key} = b.{key}
                         AND a.valid_from < b.valid_from
                         AND (a.valid_to IS NULL OR a.valid_to > b.valid_from)
                        """
                    ).format(tbl=sql.Identifier(table), key=sql.Identifier(key_col))
                ).fetchone()[0]
            )
            if overlap_count != 0:
                failures.append(f"marts.{table}: found {overlap_count} overlapping SCD2 windows")

        for cid in manifest["relocated_customers"]:
            rows = cur.execute(
                """
                SELECT dbt_valid_from, dbt_valid_to, (dbt_valid_to IS NULL),
                       customer_city, customer_state, customer_zip_code_prefix
                FROM snapshots.snap_customers
                WHERE customer_id = %s
                ORDER BY dbt_valid_from
                """,
                (cid,),
            ).fetchall()
            failures.extend(
                validate_scd2_rows(
                    rows,
                    entity_label="customer",
                    entity_id=cid,
                    expected_count=2,
                    day1_date=day1,
                    day2_date=day2,
                )
            )
        for cid in manifest["unchanged_customers"]:
            rows = cur.execute(
                """
                SELECT dbt_valid_from, dbt_valid_to, (dbt_valid_to IS NULL),
                       customer_city, customer_state, customer_zip_code_prefix
                FROM snapshots.snap_customers
                WHERE customer_id = %s
                ORDER BY dbt_valid_from
                """,
                (cid,),
            ).fetchall()
            failures.extend(
                validate_scd2_rows(
                    rows,
                    entity_label="customer",
                    entity_id=cid,
                    expected_count=1,
                    day1_date=day1,
                    day2_date=day2,
                )
            )
        for sid in manifest["relocated_sellers"]:
            rows = cur.execute(
                """
                SELECT dbt_valid_from, dbt_valid_to, (dbt_valid_to IS NULL),
                       seller_city, seller_state, seller_zip_code_prefix
                FROM snapshots.snap_sellers
                WHERE seller_id = %s
                ORDER BY dbt_valid_from
                """,
                (sid,),
            ).fetchall()
            failures.extend(
                validate_scd2_rows(
                    rows,
                    entity_label="seller",
                    entity_id=sid,
                    expected_count=2,
                    day1_date=day1,
                    day2_date=day2,
                )
            )
        for sid in manifest["unchanged_sellers"]:
            rows = cur.execute(
                """
                SELECT dbt_valid_from, dbt_valid_to, (dbt_valid_to IS NULL),
                       seller_city, seller_state, seller_zip_code_prefix
                FROM snapshots.snap_sellers
                WHERE seller_id = %s
                ORDER BY dbt_valid_from
                """,
                (sid,),
            ).fetchall()
            failures.extend(
                validate_scd2_rows(
                    rows,
                    entity_label="seller",
                    entity_id=sid,
                    expected_count=1,
                    day1_date=day1,
                    day2_date=day2,
                )
            )

        # Point-in-time join assertions: Day 1 orders/items resolve to historical closed SK,
        # while Day 2 new orders/items resolve to current open SK.
        cust_pit = cur.execute(
            """
            SELECT f.first_batch_date::text, c.is_current, COUNT(*)::integer
            FROM marts.fct_orders AS f
            JOIN marts.dim_customers AS c ON c.customer_sk = f.customer_sk
            WHERE f.customer_id = ANY(%s)
            GROUP BY 1, 2
            ORDER BY 1, 2
            """,
            (manifest["relocated_customers"],),
        ).fetchall()
        cust_pit_map = {(r[0], bool(r[1])): int(r[2]) for r in cust_pit}
        if cust_pit_map.get((day1, False), 0) < 1 or cust_pit_map.get((day1, True), 0) != 0:
            failures.append(
                f"Point-in-time customer join failed for Day 1 relocated customers: {cust_pit_map}"
            )
        if cust_pit_map.get((day2, True), 0) < 1 or cust_pit_map.get((day2, False), 0) != 0:
            failures.append(
                f"Point-in-time customer join failed for Day 2 relocated customers: {cust_pit_map}"
            )

        seller_pit = cur.execute(
            """
            SELECT i.first_batch_date::text, s.is_current, COUNT(*)::integer
            FROM marts.fct_order_items AS i
            JOIN marts.dim_sellers AS s ON s.seller_sk = i.seller_sk
            WHERE s.seller_id = ANY(%s)
            GROUP BY 1, 2
            ORDER BY 1, 2
            """,
            (manifest["relocated_sellers"],),
        ).fetchall()
        seller_pit_map = {(r[0], bool(r[1])): int(r[2]) for r in seller_pit}
        if seller_pit_map.get((day1, False), 0) < 1 or seller_pit_map.get((day1, True), 0) != 0:
            failures.append(
                f"Point-in-time seller join failed for Day 1 relocated sellers: {seller_pit_map}"
            )
        if seller_pit_map.get((day2, True), 0) < 1 or seller_pit_map.get((day2, False), 0) != 0:
            failures.append(
                f"Point-in-time seller join failed for Day 2 relocated sellers: {seller_pit_map}"
            )

    if failures:
        raise AssertionError("SCD2 / point-in-time failures:\n  - " + "\n  - ".join(failures))
    return {
        "relocated_customer_pit": {f"{k[0]}|current={k[1]}": v for k, v in cust_pit_map.items()},
        "relocated_seller_pit": {f"{k[0]}|current={k[1]}": v for k, v in seller_pit_map.items()},
    }


def _assert_quarantine_and_audit(
    conn: psycopg.Connection[Any],
    quarantine_dir: Path,
    manifest: dict[str, Any],
) -> dict[str, Any]:
    day1 = manifest["day1_date"]
    day2 = manifest["day2_date"]
    failures: list[str] = []

    d1_path = quarantine_dir / f"batch_date={day1}" / "rejected_rows.parquet"
    d2_path = quarantine_dir / f"batch_date={day2}" / "rejected_rows.parquet"
    d1_total, d1_reasons = _read_parquet_reasons(d1_path)
    d2_total, d2_reasons = _read_parquet_reasons(d2_path)

    failures.extend(
        validate_quarantine_histogram(
            d1_reasons,
            d1_total,
            expected_reasons={},
            expected_total=0,
            batch_date=day1,
        )
    )
    failures.extend(
        validate_quarantine_histogram(
            d2_reasons,
            d2_total,
            expected_reasons=manifest["expected_day2_quarantine_reasons"],
            expected_total=manifest["expected_day2_quarantine_total"],
            batch_date=day2,
        )
    )

    with conn.cursor() as cur:
        audit_quarantine = dict(
            cur.execute(
                """
                SELECT batch_date::text, COALESCE(SUM(quarantined_rows), 0)::integer
                FROM audit.dq_audit_log
                WHERE check_name = 'quarantine_row_count'
                GROUP BY batch_date
                """
            ).fetchall()
        )
        if audit_quarantine.get(day1) != 0:
            failures.append(
                f"audit.dq_audit_log quarantine sum for {day1}: "
                f"expected 0, found {audit_quarantine.get(day1)}"
            )
        if audit_quarantine.get(day2) != manifest["expected_day2_quarantine_total"]:
            failures.append(
                f"audit.dq_audit_log quarantine sum for {day2}: "
                f"expected {manifest['expected_day2_quarantine_total']}, "
                f"found {audit_quarantine.get(day2)}"
            )

        for check_name in ("partition_health", "payment_reconciliation_variance"):
            statuses = cur.execute(
                """
                SELECT batch_date::text, source_table, check_status
                FROM audit.dq_audit_log
                WHERE check_name = %s
                ORDER BY batch_date, source_table
                """,
                (check_name,),
            ).fetchall()
            seen_dates = {r[0] for r in statuses}
            if day1 not in seen_dates or day2 not in seen_dates:
                failures.append(
                    f"audit.dq_audit_log missing {check_name} rows for {day1}/{day2}: {statuses}"
                )
            bad = [r for r in statuses if r[2] != "pass"]
            if bad:
                failures.append(f"audit.dq_audit_log non-pass {check_name}: {bad}")

        # Ensure intentional corrupt IDs never landed in raw or marts.
        corrupt_order_ids = [f"f{i:031x}" for i in (1, 2, 3)]
        corrupt_seller_id = f"e{999:031x}"
        raw_bad_orders = int(
            cur.execute(
                "SELECT COUNT(*)::integer FROM raw.orders WHERE order_id = ANY(%s)",
                (corrupt_order_ids,),
            ).fetchone()[0]
        )
        mart_bad_orders = int(
            cur.execute(
                "SELECT COUNT(*)::integer FROM marts.fct_orders WHERE order_id = ANY(%s)",
                (corrupt_order_ids,),
            ).fetchone()[0]
        )
        raw_bad_seller = int(
            cur.execute(
                "SELECT COUNT(*)::integer FROM raw.sellers WHERE seller_id = %s",
                (corrupt_seller_id,),
            ).fetchone()[0]
        )
        if raw_bad_orders or mart_bad_orders or raw_bad_seller:
            failures.append(
                f"Corrupt rows leaked into warehouse "
                f"(raw_bad_orders={raw_bad_orders}, mart_bad_orders={mart_bad_orders}, "
                f"raw_bad_seller={raw_bad_seller})"
            )

    if failures:
        raise AssertionError("Quarantine / audit failures:\n  - " + "\n  - ".join(failures))
    return {
        "day1_quarantined": d1_total,
        "day2_quarantined": d2_total,
        "day2_reasons": d2_reasons,
        "audit_quarantine_sums": audit_quarantine,
    }


def _assert_monetary_precision_and_reconciliation(
    conn: psycopg.Connection[Any],
) -> dict[str, str]:
    with conn.cursor() as cur:
        float_cols = cur.execute(
            """
            SELECT table_schema, table_name, column_name, data_type
            FROM information_schema.columns
            WHERE table_schema IN ('raw', 'staging', 'intermediate', 'marts')
              AND data_type IN ('real', 'double precision')
            ORDER BY table_schema, table_name, column_name
            """
        ).fetchall()
        if float_cols:
            raise AssertionError(f"Floating-point columns found in warehouse: {float_cols}")

        bad_numeric = cur.execute(
            """
            SELECT table_name, column_name, data_type, numeric_precision, numeric_scale
            FROM information_schema.columns
            WHERE table_schema = 'marts'
              AND (
                  column_name LIKE '%price%'
                  OR column_name LIKE '%freight%'
                  OR column_name LIKE '%payment_value%'
                  OR column_name LIKE '%revenue%'
                  OR column_name LIKE '%subtotal%'
                  OR column_name LIKE '%gross_%value%'
                  OR column_name = 'payment_variance'
              )
              AND NOT (data_type = 'numeric' AND numeric_precision = 18 AND numeric_scale = 2)
            ORDER BY table_name, column_name
            """
        ).fetchall()
        if bad_numeric:
            raise AssertionError(f"Non-NUMERIC(18,2) monetary columns in marts: {bad_numeric}")

        max_var, ord_gross, ord_pay = cur.execute(
            """
            SELECT
                COALESCE(MAX(ABS(payment_variance)), 0.00)::numeric(18, 2),
                COALESCE(SUM(gross_order_value), 0.00)::numeric(18, 2),
                COALESCE(SUM(total_payment_value), 0.00)::numeric(18, 2)
            FROM marts.fct_orders
            """
        ).fetchone()
        items_gross = cur.execute(
            "SELECT COALESCE(SUM(gross_item_value), 0.00)::numeric(18, 2) FROM marts.fct_order_items"
        ).fetchone()[0]
        payments_total = cur.execute(
            "SELECT COALESCE(SUM(payment_value), 0.00)::numeric(18, 2) FROM marts.fct_payments"
        ).fetchone()[0]

    ord_item_diff = ord_gross - items_gross
    ord_pay_diff = ord_pay - payments_total
    if (
        max_var != Decimal("0.00")
        or ord_item_diff != Decimal("0.00")
        or ord_pay_diff != Decimal("0.00")
    ):
        raise AssertionError(
            f"Monetary reconciliation variance detected: "
            f"max_abs_payment_variance={max_var}, "
            f"orders_minus_items={ord_item_diff}, orders_minus_payments={ord_pay_diff}"
        )
    return {
        "max_abs_payment_variance": f"{max_var:.2f}",
        "orders_gross_total": f"{ord_gross:.2f}",
        "items_gross_total": f"{items_gross:.2f}",
        "payments_total": f"{payments_total:.2f}",
        "orders_minus_items": f"{ord_item_diff:.2f}",
        "orders_minus_payments": f"{ord_pay_diff:.2f}",
    }


def _assert_maintenance_partitions(
    conn: psycopg.Connection[Any],
    day2_date: str,
) -> dict[str, Any]:
    results: dict[str, Any] = {}
    with conn.cursor() as cur:
        for table_name in ("fct_orders", "fct_order_items"):
            children = [
                str(r[0])
                for r in cur.execute(
                    """
                    SELECT child.relname
                    FROM pg_catalog.pg_inherits AS inh
                    JOIN pg_catalog.pg_class AS parent ON parent.oid = inh.inhparent
                    JOIN pg_catalog.pg_namespace AS pn ON pn.oid = parent.relnamespace
                    JOIN pg_catalog.pg_class AS child ON child.oid = inh.inhrelid
                    WHERE pn.nspname = 'marts' AND parent.relname = %s
                    ORDER BY child.relname
                    """,
                    (table_name,),
                ).fetchall()
            ]
            expected_upcoming = [f"{table_name}_y2024m07", f"{table_name}_y2024m08"]
            missing = [name for name in expected_upcoming if name not in children]
            if len(children) < 8 or missing:
                raise AssertionError(
                    f"marts.{table_name}: expected >= 8 partitions including {expected_upcoming}, "
                    f"found {children}"
                )
            audit_status = cur.execute(
                """
                SELECT check_status
                FROM audit.dq_audit_log
                WHERE batch_date = %s
                  AND source_table = %s
                  AND check_name = 'maintenance_partition_audit'
                """,
                (day2_date, f"marts.{table_name}"),
            ).fetchone()
            if audit_status is None or audit_status[0] != "pass":
                raise AssertionError(
                    f"Missing passing maintenance_partition_audit for marts.{table_name} on {day2_date}"
                )
            results[table_name] = {"attached_count": len(children), "partitions": children}
    return results


def _assert_order_counts(
    conn: psycopg.Connection[Any],
    manifest: dict[str, Any],
) -> dict[str, int]:
    expected_orders = manifest["day1_clean_orders"] + manifest["day2_new_clean_orders"]
    with conn.cursor() as cur:
        fct_orders_count = int(
            cur.execute("SELECT COUNT(*)::integer FROM marts.fct_orders").fetchone()[0]
        )
        if fct_orders_count != expected_orders:
            raise AssertionError(
                f"marts.fct_orders row count mismatch: expected {expected_orders}, found {fct_orders_count}"
            )
        status_counts = {
            str(r[0]): int(r[1])
            for r in cur.execute(
                "SELECT order_status, COUNT(*)::integer FROM marts.fct_orders "
                "GROUP BY order_status ORDER BY order_status"
            ).fetchall()
        }
    return {"fct_orders": fct_orders_count, "by_status": status_counts}


def _collect_memory_stats(
    env: dict[str, str],
    max_memory_mib: float,
) -> dict[str, Any]:
    proc = _run_cmd(
        ["docker", "stats", "--no-stream", "--format", "{{json .}}", *HEADLESS_CONTAINER_NAMES],
        env=env,
        capture=True,
    )
    stats = parse_docker_stats_output(
        proc.stdout,
        container_filter=set(HEADLESS_CONTAINER_NAMES),
    )
    stats["budget_mib"] = max_memory_mib
    stats["within_budget"] = stats["total_used_mib"] <= max_memory_mib
    if not stats["within_budget"]:
        raise AssertionError(
            f"Headless Docker stack RAM {stats['total_used_mib']:.2f} MiB exceeds budget "
            f"{max_memory_mib:.2f} MiB: {stats['containers']}"
        )
    return stats


def _clean_fixture_dirs(
    landing_dir: Path,
    quarantine_dir: Path,
    day1_date: str,
    day2_date: str,
) -> None:
    for d in (day1_date, day2_date):
        shutil.rmtree(landing_dir / f"ds={d}", ignore_errors=True)
        shutil.rmtree(quarantine_dir / f"batch_date={d}", ignore_errors=True)


def run_e2e_verification(
    *,
    compose_file: Path = PROJECT_DIR / "docker-compose.yml",
    env_file: Path | None = None,
    landing_dir: Path = PROJECT_DIR / "data/landing",
    quarantine_dir: Path = PROJECT_DIR / "data/quarantine",
    day1_date: str = "2024-06-01",
    day2_date: str = "2024-06-02",
    orders_per_month: int = 30,
    max_memory_mib: float = DEFAULT_MAX_MEMORY_MIB,
    skip_build: bool = False,
    skip_up: bool = False,
    keep_up: bool = False,
    perf_runs: int = 3,
    perf_output: Path | None = None,
    printer: Callable[[str], None] = print,
) -> dict[str, Any]:
    """Run the full live Docker Compose Airflow E2E backfill verification suite."""
    env = _load_compose_env(env_file)
    report: dict[str, Any] = {
        "started_at_utc": datetime.now(UTC).isoformat(),
        "day1_date": day1_date,
        "day2_date": day2_date,
        "all_passed": False,
    }
    started_stack = False

    try:
        # 1. Stage deterministic multi-month Day 1 & Day 2 landing fixtures.
        printer(f"[1/7] Staging E2E fixture ({day1_date}, {day2_date}, {orders_per_month}/mo)...")
        _clean_fixture_dirs(landing_dir, quarantine_dir, day1_date, day2_date)
        manifest = generate_e2e_fixture(
            landing_dir,
            day1_date=day1_date,
            day2_date=day2_date,
            orders_per_month=orders_per_month,
        )
        manifest_path = landing_dir / "fixture_manifest.json"
        if not manifest_path.is_file():
            raise FileNotFoundError(f"fixture_manifest.json was not written to {manifest_path}")
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        report["fixture_manifest"] = {
            "day1_clean_orders": manifest["day1_clean_orders"],
            "day2_new_clean_orders": manifest["day2_new_clean_orders"],
            "expected_day2_quarantine_total": manifest["expected_day2_quarantine_total"],
        }

        # 2. Boot headless Docker Compose stack.
        if not skip_up:
            up_args = _compose_cmd(compose_file, "up", "-d")
            if not skip_build:
                up_args.append("--build")
            up_args.extend(HEADLESS_SERVICES)
            printer(f"[2/7] Starting headless stack: {' '.join(HEADLESS_SERVICES)}...")
            _run_cmd(up_args, env=env)
            started_stack = True
        else:
            printer("[2/7] Reusing running headless stack (--skip-up)...")
        _wait_for_stack_healthy(compose_file, env)

        def _dag_test(dag_id: str, exec_date: str) -> None:
            printer(f"      -> airflow dags test {dag_id} {exec_date}")
            _run_cmd(
                _compose_cmd(
                    compose_file,
                    "exec",
                    "-T",
                    "airflow-scheduler",
                    "airflow",
                    "dags",
                    "test",
                    dag_id,
                    exec_date,
                ),
                env=env,
            )

        # 3. Execute live Day 1 -> Day 2 -> Day 1 (x2) lifecycle through Airflow.
        printer("[3/7] Running live Airflow DAG sequence (Day 1 -> Day 2 -> Day 1 x2)...")
        _dag_test("olist_daily_elt", day1_date)
        _dag_test("olist_daily_elt", day2_date)

        with _open_warehouse_conn(env) as conn:
            post_day2_snapshot = _capture_warehouse_snapshot(conn)
            post_day2_late = _fetch_late_order_states(
                conn,
                manifest["late_shipped_to_delivered"] + manifest["late_approved_to_canceled"],
            )
            audit_rows_after_day2 = int(
                conn.execute("SELECT COUNT(*)::integer FROM audit.dq_audit_log").fetchone()[0]
            )

        _dag_test("olist_daily_elt", day1_date)
        with _open_warehouse_conn(env) as conn:
            post_replay1_snapshot = _capture_warehouse_snapshot(conn)
            replay1_diffs = diff_warehouse_snapshots(
                post_day2_snapshot, post_replay1_snapshot, label="post_replay_1"
            )
            if replay1_diffs:
                raise AssertionError(
                    "Backfill replay #1 drifted:\n  - " + "\n  - ".join(replay1_diffs)
                )

        _dag_test("olist_daily_elt", day1_date)
        with _open_warehouse_conn(env) as conn:
            post_replay2_snapshot = _capture_warehouse_snapshot(conn)
            replay2_diffs = diff_warehouse_snapshots(
                post_day2_snapshot, post_replay2_snapshot, label="post_replay_2"
            )
            if replay2_diffs:
                raise AssertionError(
                    "Backfill replay #2 drifted:\n  - " + "\n  - ".join(replay2_diffs)
                )

            audit_rows_after_replays = int(
                conn.execute("SELECT COUNT(*)::integer FROM audit.dq_audit_log").fetchone()[0]
            )
            if audit_rows_after_replays != audit_rows_after_day2:
                raise AssertionError(
                    f"audit.dq_audit_log row count changed across replays "
                    f"(after Day 2={audit_rows_after_day2}, after replays={audit_rows_after_replays})"
                )

            post_replay_late = _fetch_late_order_states(
                conn,
                manifest["late_shipped_to_delivered"] + manifest["late_approved_to_canceled"],
            )
            if post_replay_late != post_day2_late:
                raise AssertionError(
                    f"Late-arriving order state regressed on replay:\n"
                    f"  before={post_day2_late}\n  after={post_replay_late}"
                )
            for oid in manifest["late_shipped_to_delivered"]:
                st = post_replay_late[oid]
                if (
                    st["order_status"] != "delivered"
                    or st["order_delivered_customer_date"] is None
                    or st["first_batch_date"] != day1_date
                    or st["last_batch_date"] != day2_date
                ):
                    raise AssertionError(f"Late shipped->delivered order mismatch for {oid}: {st}")
            for oid in manifest["late_approved_to_canceled"]:
                st = post_replay_late[oid]
                if (
                    st["order_status"] != "canceled"
                    or st["order_delivered_carrier_date"] is not None
                    or st["order_delivered_customer_date"] is not None
                    or st["first_batch_date"] != day1_date
                    or st["last_batch_date"] != day2_date
                ):
                    raise AssertionError(f"Late approved->canceled order mismatch for {oid}: {st}")

            report["idempotency"] = {
                "tables_verified": len(post_day2_snapshot),
                "audit_rows_after_day2": audit_rows_after_day2,
                "audit_rows_after_replays": audit_rows_after_replays,
                "late_orders_preserved": len(post_replay_late),
            }

        # 4. Run maintenance DAG (partition pre-provisioning, ANALYZE, audit).
        printer("[4/7] Running warehouse_maintenance DAG...")
        _dag_test("warehouse_maintenance", day2_date)

        # 5. Run strict warehouse integrity assertions.
        printer("[5/7] Running warehouse, SCD2, quarantine, audit, and monetary assertions...")
        with _open_warehouse_conn(env) as conn:
            report["duplicates"] = _assert_zero_duplicates(conn)
            report["order_counts"] = _assert_order_counts(conn, manifest)
            report["scd2"] = _assert_scd2_and_point_in_time(conn, manifest)
            report["quarantine_and_audit"] = _assert_quarantine_and_audit(
                conn, quarantine_dir, manifest
            )
            report["monetary"] = _assert_monetary_precision_and_reconciliation(conn)
            report["maintenance"] = _assert_maintenance_partitions(conn, day2_date)

        # 6. Verify partition pruning via EXPLAIN (ANALYZE, BUFFERS).
        printer(
            "[6/7] Verifying partition pruning via verify_warehouse_perf.py --assert-pruning..."
        )
        perf_cmd = [
            sys.executable,
            str(SCRIPTS_DIR / "verify_warehouse_perf.py"),
            "--assert-pruning",
            "--runs",
            str(perf_runs),
        ]
        if perf_output is not None:
            perf_cmd.extend(["--output", str(perf_output)])
        perf_env = dict(env)
        if perf_env.get("DB_HOST") == "postgres-warehouse":
            perf_env["DB_HOST"] = "127.0.0.1"
        perf_proc = _run_cmd(perf_cmd, env=perf_env, capture=True)
        printer(perf_proc.stdout.rstrip())
        report["partition_pruning_passed"] = True

        # 7. Check Docker RSS memory budget.
        printer(f"[7/7] Checking headless stack memory budget (<= {max_memory_mib:.0f} MiB)...")
        report["memory"] = _collect_memory_stats(env, max_memory_mib)
        printer(
            f"      Total headless RSS: {report['memory']['total_used_mib']:.2f} MiB / "
            f"{max_memory_mib:.0f} MiB"
        )

        report["all_passed"] = True
        report["finished_at_utc"] = datetime.now(UTC).isoformat()
        printer("\nE2E backfill verification PASSED.")
        return report
    finally:
        if started_stack and not keep_up:
            printer("Tearing down Docker Compose stack and volumes...")
            subprocess.run(
                _compose_cmd(compose_file, "down", "-v", "--remove-orphans"),
                cwd=PROJECT_DIR,
                env=env,
                check=False,
            )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run live Docker Compose Airflow E2E backfill verification "
            "(Day 1 -> Day 2 -> Day 1 replay x2 -> maintenance -> pruning -> RAM check)."
        )
    )
    parser.add_argument(
        "--compose-file",
        type=Path,
        default=PROJECT_DIR / "docker-compose.yml",
        help="Path to docker-compose.yml.",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Optional .env file with DB_* and AIRFLOW_* settings.",
    )
    parser.add_argument(
        "--landing-dir",
        type=Path,
        default=PROJECT_DIR / "data/landing",
        help="Landing root mounted into Airflow at /app/data/landing.",
    )
    parser.add_argument(
        "--quarantine-dir",
        type=Path,
        default=PROJECT_DIR / "data/quarantine",
        help="Quarantine root mounted into Airflow at /app/data/quarantine.",
    )
    parser.add_argument("--day1-date", default="2024-06-01", help="Day 1 logical date.")
    parser.add_argument("--day2-date", default="2024-06-02", help="Day 2 logical date.")
    parser.add_argument(
        "--orders-per-month",
        type=int,
        default=30,
        help="Orders per month generated in Day 1 fixture (default: 30).",
    )
    parser.add_argument(
        "--max-memory-mib",
        type=float,
        default=DEFAULT_MAX_MEMORY_MIB,
        help=f"Maximum allowed combined headless container RSS in MiB (default: {DEFAULT_MAX_MEMORY_MIB:.0f}).",
    )
    parser.add_argument(
        "--perf-runs",
        type=int,
        default=3,
        help="Timed EXPLAIN iterations passed to verify_warehouse_perf.py.",
    )
    parser.add_argument(
        "--perf-output",
        type=Path,
        default=None,
        help="Optional JSON output path for verify_warehouse_perf.py.",
    )
    parser.add_argument(
        "--skip-build",
        action="store_true",
        help="Do not pass --build when starting the Compose stack.",
    )
    parser.add_argument(
        "--skip-up",
        action="store_true",
        help="Reuse an already-running healthy headless Compose stack.",
    )
    parser.add_argument(
        "--keep-up",
        action="store_true",
        help="Leave the Compose stack running after verification completes.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional JSON path to write the E2E verification report.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    report = run_e2e_verification(
        compose_file=args.compose_file,
        env_file=args.env_file,
        landing_dir=args.landing_dir,
        quarantine_dir=args.quarantine_dir,
        day1_date=args.day1_date,
        day2_date=args.day2_date,
        orders_per_month=args.orders_per_month,
        max_memory_mib=args.max_memory_mib,
        skip_build=args.skip_build,
        skip_up=args.skip_up,
        keep_up=args.keep_up,
        perf_runs=args.perf_runs,
        perf_output=args.perf_output,
    )
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(f"Saved E2E report to {args.output}")
    return 0 if report["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

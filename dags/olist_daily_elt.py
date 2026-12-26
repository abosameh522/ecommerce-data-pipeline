"""Daily date-partitioned Olist ELT DAG backed by ecommerce-ingest and isolated dbt."""

from __future__ import annotations

import json
import logging
import os
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

EXPECTED_FILES: tuple[str, ...] = (
    "olist_customers_dataset.csv",
    "olist_sellers_dataset.csv",
    "olist_products_dataset.csv",
    "product_category_name_translation.csv",
    "olist_orders_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
)

PARTITIONED_FACTS: tuple[str, ...] = ("fct_orders", "fct_order_items")


def _log_task_failure(context: dict[str, Any]) -> None:
    ti = context.get("task_instance")
    exc = context.get("exception")
    logger.error(
        "DAG task failed: dag=%s task=%s logical_date=%s try=%s error=%s",
        context.get("dag").dag_id if context.get("dag") else "unknown",
        ti.task_id if ti else "unknown",
        context.get("ds"),
        ti.try_number if ti else "unknown",
        exc,
    )


def _log_sla_miss(
    dag: DAG,
    task_list: str,
    blocking_task_list: str,
    slas: list[Any],
    blocking_tis: list[Any],
) -> None:
    logger.warning(
        "SLA missed: dag=%s tasks=%s blocking_tasks=%s sla_count=%d blocking_ti_count=%d",
        dag.dag_id,
        task_list,
        blocking_task_list,
        len(slas),
        len(blocking_tis),
    )


def _is_truthy(value: str | None) -> bool:
    return (value or "").strip().lower() in {"1", "true", "yes", "y"}


def verify_landing_partition(ds: str) -> dict[str, Any]:
    """Validate that ds=YYYY-MM-DD landing folder contains all 7 Olist CSV files."""
    landing_root = Path(os.getenv("PIPELINE_LANDING_DIR", "/app/data/landing"))
    partition_dir = landing_root / f"ds={ds}"
    allow_empty = _is_truthy(os.getenv("PIPELINE_ALLOW_EMPTY_LANDING", "false"))

    if not partition_dir.is_dir():
        if allow_empty:
            logger.info("No landing partition for ds=%s and empty days are allowed.", ds)
            raise AirflowSkipException(f"No landing drop at {partition_dir}")
        raise FileNotFoundError(f"Landing partition directory not found: {partition_dir}")

    missing = [name for name in EXPECTED_FILES if not (partition_dir / name).is_file()]
    if missing:
        raise FileNotFoundError(
            f"Incomplete landing partition for ds={ds} at {partition_dir}; "
            f"missing: {', '.join(missing)}"
        )

    sizes = {name: (partition_dir / name).stat().st_size for name in EXPECTED_FILES}
    logger.info("Verified landing partition ds=%s (%d files)", ds, len(sizes))
    return {"batch_date": ds, "partition_dir": str(partition_dir), "file_sizes": sizes}


def verify_partition_health(ds: str) -> dict[str, Any]:
    """Verify attached monthly partitions and reconciliation variance, then upsert audit log."""
    import psycopg
    from psycopg import sql

    tolerance = Decimal(os.getenv("PIPELINE_PAYMENT_TOLERANCE", "0.05"))
    conn = psycopg.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "ecommerce_warehouse"),
        user=os.getenv("DB_USER", "pipeline_user"),
        password=os.getenv("DB_PASSWORD", ""),
        connect_timeout=10,
    )
    batch_id = f"health_{ds}"
    summary: dict[str, Any] = {"batch_date": ds, "tables": {}}

    try:
        with conn.transaction():
            with conn.cursor() as cur:
                for table_name in PARTITIONED_FACTS:
                    cur.execute(
                        """
                        SELECT c.relkind::text, COUNT(i.inhrelid)::integer
                        FROM pg_catalog.pg_class AS c
                        JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
                        LEFT JOIN pg_catalog.pg_inherits AS i ON i.inhparent = c.oid
                        WHERE n.nspname = 'marts' AND c.relname = %s
                        GROUP BY c.relkind
                        """,
                        (table_name,),
                    )
                    row = cur.fetchone()
                    relkind = row[0] if row else None
                    child_count = int(row[1]) if row else 0
                    if relkind != "p" or child_count < 1:
                        raise RuntimeError(
                            f"marts.{table_name} failed partition health check "
                            f"(relkind={relkind!r}, attached_partitions={child_count})"
                        )

                    cur.execute(
                        sql.SQL("SELECT COUNT(*)::integer FROM {}.{}").format(
                            sql.Identifier("marts"), sql.Identifier(table_name)
                        )
                    )
                    total_rows = int(cur.fetchone()[0])

                    metadata: dict[str, Any] = {
                        "relkind": relkind,
                        "attached_partitions": child_count,
                        "total_rows": total_rows,
                    }
                    cur.execute(
                        """
                        INSERT INTO audit.dq_audit_log (
                            batch_date,
                            load_batch_id,
                            source_table,
                            check_name,
                            check_status,
                            records_checked,
                            records_failed,
                            quarantined_rows,
                            error_message,
                            check_metadata
                        )
                        VALUES (%s, %s, %s, %s, 'pass', %s, 0, 0, NULL, %s::jsonb)
                        ON CONFLICT (batch_date, check_name, source_table) DO UPDATE SET
                            load_batch_id = EXCLUDED.load_batch_id,
                            check_status = EXCLUDED.check_status,
                            records_checked = EXCLUDED.records_checked,
                            records_failed = EXCLUDED.records_failed,
                            quarantined_rows = EXCLUDED.quarantined_rows,
                            error_message = EXCLUDED.error_message,
                            check_metadata = EXCLUDED.check_metadata,
                            recorded_at = CURRENT_TIMESTAMP
                        """,
                        (
                            ds,
                            batch_id,
                            f"marts.{table_name}",
                            "partition_health",
                            total_rows,
                            json.dumps(metadata),
                        ),
                    )
                    summary["tables"][table_name] = metadata

                cur.execute(
                    """
                    SELECT
                        COUNT(*)::integer,
                        COALESCE(
                            MAX(ABS(f.payment_variance)) FILTER (
                                WHERE f.item_count > 0
                                  AND EXISTS (
                                      SELECT 1
                                      FROM marts.fct_payments AS p
                                      WHERE p.order_id = f.order_id
                                  )
                            ),
                            0.00
                        )::numeric(18, 2),
                        COUNT(*) FILTER (
                            WHERE f.item_count > 0
                              AND EXISTS (
                                  SELECT 1
                                  FROM marts.fct_payments AS p
                                  WHERE p.order_id = f.order_id
                              )
                              AND ABS(f.payment_variance) > %s
                        )::integer
                    FROM marts.fct_orders AS f
                    """,
                    (tolerance,),
                )
                orders_checked, max_variance, variance_failures = cur.fetchone()
                status = "pass" if variance_failures == 0 else "fail"
                recon_meta = {
                    "max_abs_payment_variance": str(max_variance),
                    "tolerance": str(tolerance),
                }
                cur.execute(
                    """
                    INSERT INTO audit.dq_audit_log (
                        batch_date,
                        load_batch_id,
                        source_table,
                        check_name,
                        check_status,
                        records_checked,
                        records_failed,
                        quarantined_rows,
                        error_message,
                        check_metadata
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, 0, %s, %s::jsonb)
                    ON CONFLICT (batch_date, check_name, source_table) DO UPDATE SET
                        load_batch_id = EXCLUDED.load_batch_id,
                        check_status = EXCLUDED.check_status,
                        records_checked = EXCLUDED.records_checked,
                        records_failed = EXCLUDED.records_failed,
                        quarantined_rows = EXCLUDED.quarantined_rows,
                        error_message = EXCLUDED.error_message,
                        check_metadata = EXCLUDED.check_metadata,
                        recorded_at = CURRENT_TIMESTAMP
                    """,
                    (
                        ds,
                        batch_id,
                        "marts.fct_orders",
                        "payment_reconciliation_variance",
                        status,
                        int(orders_checked),
                        int(variance_failures),
                        None
                        if variance_failures == 0
                        else f"{variance_failures} orders exceeded variance tolerance {tolerance}",
                        json.dumps(recon_meta),
                    ),
                )
                summary["payment_reconciliation"] = recon_meta
                if variance_failures > 0:
                    raise RuntimeError(
                        f"Payment reconciliation check failed: {variance_failures} orders "
                        f"exceeded tolerance {tolerance} (max variance={max_variance})"
                    )
    finally:
        conn.close()

    logger.info("Partition health check passed for ds=%s: %s", ds, summary)
    return summary


def _build_dbt_env() -> dict[str, str]:
    return {
        "DBT_BIN": os.getenv("DBT_BIN", "/opt/dbt-venv/bin/dbt"),
        "DBT_PROJECT_DIR": os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt"),
        "DBT_PROFILES_DIR": os.getenv("DBT_PROFILES_DIR", "/opt/airflow/dbt"),
        "DBT_TARGET_PATH": os.getenv("DBT_TARGET_PATH", "/tmp/dbt-target"),
        "DBT_LOG_PATH": os.getenv("DBT_LOG_PATH", "/tmp/dbt-logs"),
        "DBT_THREADS": os.getenv("DBT_THREADS", "2"),
        "PIPELINE_PAYMENT_TOLERANCE": os.getenv("PIPELINE_PAYMENT_TOLERANCE", "0.05"),
    }


def _dbt_bash(subcommand: str) -> str:
    return (
        "set -euo pipefail\n"
        'mkdir -p "${DBT_TARGET_PATH}" "${DBT_LOG_PATH}"\n'
        '"${DBT_BIN}" '
        f"{subcommand} "
        '--project-dir "${DBT_PROJECT_DIR}" '
        '--profiles-dir "${DBT_PROFILES_DIR}" '
        '--target-path "${DBT_TARGET_PATH}" '
        '--log-path "${DBT_LOG_PATH}"'
    )


DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=20),
    "sla": timedelta(minutes=30),
    "on_failure_callback": _log_task_failure,
}

with DAG(
    dag_id="olist_daily_elt",
    description="Date-partitioned daily Olist ELT using ecommerce-ingest and isolated dbt.",
    schedule="@daily",
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    sla_miss_callback=_log_sla_miss,
    tags=["olist", "elt", "dbt", "postgres"],
) as dag:
    verify_landing_task = PythonOperator(
        task_id="verify_landing_partition",
        python_callable=verify_landing_partition,
    )

    ingest_raw_task = BashOperator(
        task_id="validate_and_stage_raw",
        append_env=True,
        env={
            "PIPELINE_LANDING_DIR": os.getenv("PIPELINE_LANDING_DIR", "/app/data/landing"),
            "PIPELINE_QUARANTINE_DIR": os.getenv("PIPELINE_QUARANTINE_DIR", "/app/data/quarantine"),
            "PIPELINE_PAYMENT_TOLERANCE": os.getenv("PIPELINE_PAYMENT_TOLERANCE", "0.05"),
            "PIPELINE_INIT_SCHEMA": os.getenv("PIPELINE_INIT_SCHEMA", "false"),
        },
        bash_command=(
            "set -euo pipefail\n"
            'INIT_FLAG=""\n'
            'if [ "${PIPELINE_INIT_SCHEMA}" = "true" ] || [ "${PIPELINE_INIT_SCHEMA}" = "1" ]; then\n'
            '  INIT_FLAG="--init-schema"\n'
            "fi\n"
            "ecommerce-ingest "
            '--batch-date "{{ ds }}" '
            '--landing-dir "${PIPELINE_LANDING_DIR}" '
            '--quarantine-dir "${PIPELINE_QUARANTINE_DIR}" '
            '--payment-tolerance "${PIPELINE_PAYMENT_TOLERANCE}" '
            "--load-method copy "
            "${INIT_FLAG}"
        ),
    )

    dbt_env = _build_dbt_env()

    dbt_source_freshness_task = BashOperator(
        task_id="dbt_source_freshness",
        append_env=True,
        env=dbt_env,
        bash_command=_dbt_bash("source freshness"),
    )

    dbt_run_stg_int_task = BashOperator(
        task_id="dbt_run_staging_intermediate",
        append_env=True,
        env=dbt_env,
        bash_command=_dbt_bash(
            'run --select staging intermediate --vars \'{"batch_date": "{{ ds }}"}\''
        ),
    )

    dbt_snapshot_task = BashOperator(
        task_id="dbt_snapshot",
        append_env=True,
        env=dbt_env,
        bash_command=_dbt_bash("snapshot"),
    )

    dbt_run_marts_task = BashOperator(
        task_id="dbt_run_marts",
        append_env=True,
        env=dbt_env,
        bash_command=_dbt_bash('run --select marts --vars \'{"batch_date": "{{ ds }}"}\''),
    )

    dbt_test_task = BashOperator(
        task_id="dbt_test_warehouse",
        append_env=True,
        env=dbt_env,
        bash_command=_dbt_bash(
            'test --vars "{\\"batch_date\\": \\"{{ ds }}\\", '
            '\\"payment_reconciliation_tolerance\\": ${PIPELINE_PAYMENT_TOLERANCE:-0.05}}"'
        ),
    )

    verify_partition_health_task = PythonOperator(
        task_id="verify_partition_health",
        python_callable=verify_partition_health,
    )

    (
        verify_landing_task
        >> ingest_raw_task
        >> dbt_source_freshness_task
        >> dbt_run_stg_int_task
        >> dbt_snapshot_task
        >> dbt_run_marts_task
        >> dbt_test_task
        >> verify_partition_health_task
    )

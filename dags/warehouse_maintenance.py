"""Weekly PostgreSQL warehouse maintenance DAG for partitioned fact tables."""

from __future__ import annotations

import json
import logging
import os
from datetime import UTC, date, datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

PARTITIONED_FACTS: tuple[str, ...] = ("fct_orders", "fct_order_items")
ANALYZE_TARGETS: tuple[str, ...] = ("fct_orders", "fct_order_items", "fct_payments")
PREPROVISION_MONTHS_AHEAD = 2


def _log_task_failure(context: dict[str, Any]) -> None:
    ti = context.get("task_instance")
    logger.error(
        "Maintenance task failed: dag=%s task=%s logical_date=%s error=%s",
        context.get("dag").dag_id if context.get("dag") else "unknown",
        ti.task_id if ti else "unknown",
        context.get("ds"),
        context.get("exception"),
    )


def _open_connection(*, autocommit: bool = False) -> Any:
    import psycopg

    return psycopg.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "ecommerce_warehouse"),
        user=os.getenv("DB_USER", "pipeline_user"),
        password=os.getenv("DB_PASSWORD", ""),
        connect_timeout=10,
        autocommit=autocommit,
    )


def _month_bounds(anchor: date, offset_months: int) -> tuple[str, date, date]:
    total_month_index = (anchor.year * 12 + (anchor.month - 1)) + offset_months
    year, month_zero = divmod(total_month_index, 12)
    month = month_zero + 1
    start = date(year, month, 1)
    next_year, next_month_zero = divmod(total_month_index + 1, 12)
    end = date(next_year, next_month_zero + 1, 1)
    return f"y{year:04d}m{month:02d}", start, end


def ensure_upcoming_partitions(ds: str) -> dict[str, list[str]]:
    """Pre-create monthly child partitions for the active and upcoming months."""
    from psycopg import sql

    anchor = date.fromisoformat(ds)
    created: dict[str, list[str]] = {}
    conn = _open_connection()
    try:
        with conn.transaction():
            with conn.cursor() as cur:
                for table_name in PARTITIONED_FACTS:
                    cur.execute(
                        """
                        SELECT c.relkind::text
                        FROM pg_catalog.pg_class AS c
                        JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
                        WHERE n.nspname = 'marts' AND c.relname = %s
                        """,
                        (table_name,),
                    )
                    row = cur.fetchone()
                    if row is None or row[0] != "p":
                        logger.warning(
                            "Skipping partition pre-provisioning for marts.%s (relkind=%s)",
                            table_name,
                            row[0] if row else None,
                        )
                        created[table_name] = []
                        continue

                    ensured_names: list[str] = []
                    for offset in range(PREPROVISION_MONTHS_AHEAD + 1):
                        suffix, month_start, month_end = _month_bounds(anchor, offset)
                        child_name = f"{table_name}_{suffix}"
                        cur.execute(
                            sql.SQL(
                                "CREATE TABLE IF NOT EXISTS {}.{} PARTITION OF {}.{} "
                                "FOR VALUES FROM ({}) TO ({})"
                            ).format(
                                sql.Identifier("marts"),
                                sql.Identifier(child_name),
                                sql.Identifier("marts"),
                                sql.Identifier(table_name),
                                sql.Literal(month_start.isoformat()),
                                sql.Literal(month_end.isoformat()),
                            )
                        )
                        ensured_names.append(child_name)
                    created[table_name] = ensured_names
    finally:
        conn.close()

    logger.info("Ensured upcoming monthly partitions for ds=%s: %s", ds, created)
    return created


def analyze_partitioned_facts(ds: str) -> dict[str, Any]:
    """Run ANALYZE on fact tables so PostgreSQL planner statistics stay current."""
    from psycopg import sql

    analyzed: list[str] = []
    skipped: list[str] = []
    conn = _open_connection(autocommit=True)
    try:
        with conn.cursor() as cur:
            for table_name in ANALYZE_TARGETS:
                cur.execute(
                    """
                    SELECT 1
                    FROM pg_catalog.pg_class AS c
                    JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'marts' AND c.relname = %s
                    """,
                    (table_name,),
                )
                if cur.fetchone() is None:
                    skipped.append(table_name)
                    continue
                cur.execute(
                    sql.SQL("ANALYZE {}.{}").format(
                        sql.Identifier("marts"), sql.Identifier(table_name)
                    )
                )
                analyzed.append(f"marts.{table_name}")
    finally:
        conn.close()

    logger.info("ANALYZE finished for ds=%s: analyzed=%s skipped=%s", ds, analyzed, skipped)
    return {"batch_date": ds, "analyzed": analyzed, "skipped": skipped}


def audit_partition_health(ds: str) -> dict[str, Any]:
    """Record partition attachment counts and planner stats in audit.dq_audit_log."""
    batch_id = f"maint_{ds}"
    results: dict[str, Any] = {}
    conn = _open_connection()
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

                    cur.execute(
                        """
                        SELECT COALESCE(SUM(st.n_live_tup), 0)::bigint,
                               MAX(st.last_analyze)
                        FROM pg_catalog.pg_inherits AS i
                        JOIN pg_catalog.pg_class AS child ON child.oid = i.inhrelid
                        JOIN pg_catalog.pg_namespace AS cn ON cn.oid = child.relnamespace
                        JOIN pg_catalog.pg_class AS parent ON parent.oid = i.inhparent
                        JOIN pg_catalog.pg_namespace AS pn ON pn.oid = parent.relnamespace
                        LEFT JOIN pg_catalog.pg_stat_user_tables AS st
                            ON st.schemaname = cn.nspname AND st.relname = child.relname
                        WHERE pn.nspname = 'marts' AND parent.relname = %s
                        """,
                        (table_name,),
                    )
                    stat_row = cur.fetchone()
                    live_rows = int(stat_row[0]) if stat_row and stat_row[0] is not None else 0
                    last_analyze = stat_row[1].isoformat() if stat_row and stat_row[1] else None

                    status = "pass" if (relkind == "p" and child_count >= 1) else "warn"
                    error_msg = (
                        None
                        if status == "pass"
                        else f"marts.{table_name} missing partitioned table or child partitions"
                    )
                    metadata = {
                        "relkind": relkind,
                        "attached_partitions": child_count,
                        "estimated_live_rows": live_rows,
                        "last_analyze": last_analyze,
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
                            f"marts.{table_name}",
                            "maintenance_partition_audit",
                            status,
                            child_count,
                            0 if status == "pass" else 1,
                            error_msg,
                            json.dumps(metadata),
                        ),
                    )
                    results[table_name] = metadata
    finally:
        conn.close()

    logger.info("Maintenance partition audit complete for ds=%s: %s", ds, results)
    return results


DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=15),
    "on_failure_callback": _log_task_failure,
}

with DAG(
    dag_id="warehouse_maintenance",
    description="Weekly partition pre-provisioning, ANALYZE, and audit checks for marts facts.",
    schedule="@weekly",
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["olist", "maintenance", "postgres"],
) as dag:
    preprovision_task = PythonOperator(
        task_id="ensure_upcoming_partitions",
        python_callable=ensure_upcoming_partitions,
    )

    analyze_task = PythonOperator(
        task_id="analyze_partitioned_facts",
        python_callable=analyze_partitioned_facts,
    )

    audit_task = PythonOperator(
        task_id="audit_partition_health",
        python_callable=audit_partition_health,
    )

    preprovision_task >> analyze_task >> audit_task

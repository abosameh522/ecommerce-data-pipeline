"""DAG integrity, wiring, retry policy, and static contract tests."""

from __future__ import annotations

import ast
import importlib.util
from pathlib import Path

import pytest

PROJECT_DIR = Path(__file__).resolve().parents[1]
DAGS_DIR = PROJECT_DIR / "dags"
HAS_AIRFLOW = importlib.util.find_spec("airflow") is not None


class TestDagStaticContracts:
    """Checks that run in minimal unit environments without apache-airflow installed."""

    @pytest.mark.parametrize("filename", ["olist_daily_elt.py", "warehouse_maintenance.py"])
    def test_dag_file_parses_and_has_no_runtime_pip_install(self, filename: str) -> None:
        source_path = DAGS_DIR / filename
        assert source_path.is_file(), f"Missing DAG file: {source_path}"
        source = source_path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=filename)
        assert tree.body
        assert "pip install" not in source.lower()
        assert "python_callable" in source

    def test_olist_daily_elt_references_expected_runtime_binaries(self) -> None:
        source = (DAGS_DIR / "olist_daily_elt.py").read_text(encoding="utf-8")
        assert 'dag_id="olist_daily_elt"' in source
        assert 'schedule="@daily"' in source
        assert "catchup=False" in source
        assert "max_active_runs=1" in source
        assert "ecommerce-ingest" in source
        assert "/opt/dbt-venv/bin/dbt" in source
        assert "DBT_PROFILES_DIR" in source
        assert "DBT_PROJECT_DIR" in source
        assert "append_env=True" in source
        assert "source freshness" in source
        assert "staging intermediate" in source
        assert '"snapshot"' in source
        assert "run --select marts" in source
        assert "verify_partition_health" in source

    def test_warehouse_maintenance_references_expected_tasks(self) -> None:
        source = (DAGS_DIR / "warehouse_maintenance.py").read_text(encoding="utf-8")
        assert 'dag_id="warehouse_maintenance"' in source
        assert 'schedule="@weekly"' in source
        assert "catchup=False" in source
        assert "max_active_runs=1" in source
        assert "ensure_upcoming_partitions" in source
        assert "analyze_partitioned_facts" in source
        assert "audit_partition_health" in source


@pytest.mark.skipif(not HAS_AIRFLOW, reason="apache-airflow is not installed in this environment")
class TestAirflowDagBag:
    """Full DagBag validation executed inside the Airflow image or Airflow-enabled CI."""

    @pytest.fixture(scope="class")
    def dagbag(self):
        from airflow.models import DagBag

        return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)

    def test_zero_import_errors_and_expected_dag_ids(self, dagbag) -> None:
        assert dagbag.import_errors == {}, f"DAG import errors: {dagbag.import_errors}"
        assert {"olist_daily_elt", "warehouse_maintenance"}.issubset(set(dagbag.dag_ids))

    def test_olist_daily_elt_config_and_graph(self, dagbag) -> None:
        from datetime import timedelta

        dag = dagbag.get_dag("olist_daily_elt")
        assert dag is not None
        assert dag.schedule_interval == "@daily"
        assert dag.catchup is False
        assert dag.max_active_runs == 1
        assert dag.sla_miss_callback is not None

        expected_order = [
            "verify_landing_partition",
            "validate_and_stage_raw",
            "dbt_source_freshness",
            "dbt_run_staging_intermediate",
            "dbt_snapshot",
            "dbt_run_marts",
            "dbt_test_warehouse",
            "verify_partition_health",
        ]
        assert set(dag.task_ids) == set(expected_order)

        for upstream_id, downstream_id in zip(expected_order, expected_order[1:], strict=False):
            upstream = dag.get_task(upstream_id)
            assert downstream_id in upstream.downstream_task_ids

        for task in dag.tasks:
            assert task.retries == 2
            assert task.retry_exponential_backoff is True
            assert task.retry_delay == timedelta(minutes=2)
            assert task.execution_timeout == timedelta(minutes=20)
            assert task.sla == timedelta(minutes=30)
            assert task.on_failure_callback is not None

        ingest_task = dag.get_task("validate_and_stage_raw")
        assert "ecommerce-ingest" in ingest_task.bash_command
        assert "{{ ds }}" in ingest_task.bash_command
        assert ingest_task.append_env is True

        for dbt_task_id in (
            "dbt_source_freshness",
            "dbt_run_staging_intermediate",
            "dbt_snapshot",
            "dbt_run_marts",
            "dbt_test_warehouse",
        ):
            dbt_task = dag.get_task(dbt_task_id)
            assert dbt_task.append_env is True
            assert dbt_task.env["DBT_BIN"] == "/opt/dbt-venv/bin/dbt"
            assert dbt_task.env["DBT_PROFILES_DIR"]

        # Cycle check via topological traversal
        dag.topological_sort()

    def test_warehouse_maintenance_config_and_graph(self, dagbag) -> None:
        from datetime import timedelta

        dag = dagbag.get_dag("warehouse_maintenance")
        assert dag is not None
        assert dag.schedule_interval == "@weekly"
        assert dag.catchup is False
        assert dag.max_active_runs == 1

        expected_order = [
            "ensure_upcoming_partitions",
            "analyze_partitioned_facts",
            "audit_partition_health",
        ]
        assert set(dag.task_ids) == set(expected_order)

        for upstream_id, downstream_id in zip(expected_order, expected_order[1:], strict=False):
            upstream = dag.get_task(upstream_id)
            assert downstream_id in upstream.downstream_task_ids

        for task in dag.tasks:
            assert task.retries == 2
            assert task.retry_exponential_backoff is True
            assert task.execution_timeout == timedelta(minutes=15)
            assert task.on_failure_callback is not None

        dag.topological_sort()

    def test_verify_landing_partition_behavior(self, tmp_path: Path, monkeypatch) -> None:
        import sys

        from airflow.exceptions import AirflowSkipException

        sys.path.insert(0, str(DAGS_DIR))
        import olist_daily_elt

        landing_dir = tmp_path / "landing"
        monkeypatch.setenv("PIPELINE_LANDING_DIR", str(landing_dir))
        monkeypatch.setenv("PIPELINE_ALLOW_EMPTY_LANDING", "false")

        with pytest.raises(FileNotFoundError):
            olist_daily_elt.verify_landing_partition("2024-06-01")

        monkeypatch.setenv("PIPELINE_ALLOW_EMPTY_LANDING", "true")
        with pytest.raises(AirflowSkipException):
            olist_daily_elt.verify_landing_partition("2024-06-01")

        part_dir = landing_dir / "ds=2024-06-01"
        part_dir.mkdir(parents=True)
        (part_dir / olist_daily_elt.EXPECTED_FILES[0]).write_text("col\nval\n", encoding="utf-8")
        with pytest.raises(FileNotFoundError, match="Incomplete landing partition"):
            olist_daily_elt.verify_landing_partition("2024-06-01")

        for fname in olist_daily_elt.EXPECTED_FILES:
            (part_dir / fname).write_text("col\nval\n", encoding="utf-8")
        result = olist_daily_elt.verify_landing_partition("2024-06-01")
        assert result["batch_date"] == "2024-06-01"
        assert len(result["file_sizes"]) == 7

    def test_maintenance_month_bounds_handles_year_rollover(self) -> None:
        import sys
        from datetime import date

        sys.path.insert(0, str(DAGS_DIR))
        import warehouse_maintenance

        suffix, start, end = warehouse_maintenance._month_bounds(date(2024, 11, 15), 2)
        assert suffix == "y2025m01"
        assert start == date(2025, 1, 1)
        assert end == date(2025, 2, 1)

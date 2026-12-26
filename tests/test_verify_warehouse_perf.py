"""Unit tests for EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) parsing and assertions."""

from __future__ import annotations

import importlib.util
import sys
from datetime import date
from pathlib import Path

import pytest

SCRIPT_PATH = Path(__file__).resolve().parents[1] / "scripts" / "verify_warehouse_perf.py"


def _load_verifier():
    spec = importlib.util.spec_from_file_location("verify_warehouse_perf", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["verify_warehouse_perf"] = module
    spec.loader.exec_module(module)
    return module


verifier = _load_verifier()


class TestBoundsAndMonthParsing:
    def test_parse_month_arg_valid(self) -> None:
        assert verifier.parse_month_arg("2024-06") == date(2024, 6, 1)
        assert verifier.parse_month_arg(" 2023-12 ") == date(2023, 12, 1)

    @pytest.mark.parametrize("bad_value", ["2024-6", "2024-06-01", "2024/06", "not-a-month"])
    def test_parse_month_arg_invalid(self, bad_value: str) -> None:
        with pytest.raises(ValueError, match="YYYY-MM"):
            verifier.parse_month_arg(bad_value)

    def test_parse_partition_bounds(self) -> None:
        parsed = verifier.parse_partition_bounds("FOR VALUES FROM ('2024-03-01') TO ('2024-04-01')")
        assert parsed == (date(2024, 3, 1), date(2024, 4, 1))
        assert verifier.parse_partition_bounds("DEFAULT") is None
        assert verifier.parse_partition_bounds("") is None

    def test_expected_partitions_for_range_exclusive_end(self) -> None:
        bounds = {
            "fct_orders_y2024m01": (date(2024, 1, 1), date(2024, 2, 1)),
            "fct_orders_y2024m02": (date(2024, 2, 1), date(2024, 3, 1)),
            "fct_orders_y2024m03": (date(2024, 3, 1), date(2024, 4, 1)),
        }
        assert verifier.expected_partitions_for_range(
            bounds, date(2024, 2, 1), date(2024, 3, 1)
        ) == ["fct_orders_y2024m02"]
        assert verifier.expected_partitions_for_range(
            bounds, date(2024, 1, 15), date(2024, 2, 10)
        ) == ["fct_orders_y2024m01", "fct_orders_y2024m02"]
        assert (
            verifier.expected_partitions_for_range(bounds, date(2024, 6, 1), date(2024, 7, 1)) == []
        )


class TestPlanParser:
    def test_single_collapsed_partition_seq_scan(self) -> None:
        payload = [
            {
                "Plan": {
                    "Node Type": "Aggregate",
                    "Actual Rows": 1,
                    "Actual Loops": 1,
                    "Shared Hit Blocks": 42,
                    "Shared Read Blocks": 3,
                    "Plans": [
                        {
                            "Node Type": "Seq Scan",
                            "Relation Name": "fct_orders_y2024m03",
                            "Actual Loops": 1,
                            "Shared Hit Blocks": 42,
                            "Shared Read Blocks": 3,
                        }
                    ],
                },
                "Planning Time": 0.412,
                "Execution Time": 1.258,
            }
        ]
        attached = {
            "fct_orders_y2024m01",
            "fct_orders_y2024m02",
            "fct_orders_y2024m03",
        }
        metrics = verifier.extract_plan_metrics(payload, attached_partitions=attached)
        assert metrics["execution_time_ms"] == 1.258
        assert metrics["planning_time_ms"] == 0.412
        assert metrics["shared_hit_blocks"] == 42
        assert metrics["shared_read_blocks"] == 3
        assert metrics["total_shared_blocks"] == 45
        assert metrics["scanned_partitions"] == ["fct_orders_y2024m03"]
        assert metrics["uses_index"] is False
        assert metrics["subplans_removed"] == 0
        assert metrics["scan_types"] == ["Seq Scan(fct_orders_y2024m03)"]

    def test_append_ignores_never_executed_subplans_and_counts_removed(self) -> None:
        payload = [
            {
                "Plan": {
                    "Node Type": "Append",
                    "Subplans Removed": 2,
                    "Actual Loops": 1,
                    "Shared Hit Blocks": 12,
                    "Shared Read Blocks": 0,
                    "Plans": [
                        {
                            "Node Type": "Bitmap Heap Scan",
                            "Relation Name": "fct_order_items_y2024m03",
                            "Actual Loops": 1,
                            "Shared Hit Blocks": 12,
                            "Shared Read Blocks": 0,
                            "Plans": [
                                {
                                    "Node Type": "Bitmap Index Scan",
                                    "Index Name": "fct_order_items_y2024m03_seller_sk_order_purchase_date_idx",
                                    "Actual Loops": 1,
                                    "Shared Hit Blocks": 3,
                                    "Shared Read Blocks": 0,
                                }
                            ],
                        },
                        {
                            "Node Type": "Seq Scan",
                            "Relation Name": "fct_order_items_y2024m04",
                            "Actual Loops": 0,
                        },
                    ],
                },
                "Planning Time": 0.65,
                "Execution Time": 0.18,
            }
        ]
        attached = {
            "fct_order_items_y2024m01",
            "fct_order_items_y2024m02",
            "fct_order_items_y2024m03",
            "fct_order_items_y2024m04",
        }
        metrics = verifier.extract_plan_metrics(payload, attached_partitions=attached)
        assert metrics["scanned_partitions"] == ["fct_order_items_y2024m03"]
        assert metrics["subplans_removed"] == 2
        assert metrics["uses_index"] is True
        assert metrics["index_names"] == [
            "fct_order_items_y2024m03_seller_sk_order_purchase_date_idx"
        ]

    def test_joined_dimension_excluded_from_scanned_partitions(self) -> None:
        payload = {
            "Plan": {
                "Node Type": "Hash Join",
                "Actual Loops": 1,
                "Shared Hit Blocks": 15,
                "Shared Read Blocks": 0,
                "Plans": [
                    {
                        "Node Type": "Index Scan",
                        "Relation Name": "fct_orders_y2024m02",
                        "Index Name": "idx_orders_m02_status",
                        "Actual Loops": 1,
                    },
                    {
                        "Node Type": "Seq Scan",
                        "Relation Name": "dim_customers",
                        "Actual Loops": 1,
                    },
                ],
            },
            "Planning Time": 0.2,
            "Execution Time": 0.3,
        }
        attached = {"fct_orders_y2024m01", "fct_orders_y2024m02"}
        metrics = verifier.extract_plan_metrics(payload, attached_partitions=attached)
        assert metrics["scanned_relations"] == ["dim_customers", "fct_orders_y2024m02"]
        assert metrics["scanned_partitions"] == ["fct_orders_y2024m02"]
        assert metrics["uses_index"] is True

    def test_invalid_payloads_raise(self) -> None:
        with pytest.raises(ValueError, match="empty"):
            verifier.extract_plan_metrics([])
        with pytest.raises(ValueError, match="Plan"):
            verifier.extract_plan_metrics([{"Execution Time": 1.0}])


class TestAssertionsAndReporting:
    @staticmethod
    def _metrics(
        *,
        exec_ms: float = 1.0,
        plan_ms: float = 0.2,
        blocks: int = 10,
        scanned: list[str] | None = None,
        relations: list[str] | None = None,
        uses_index: bool = False,
    ) -> dict:
        return {
            "execution_time_ms": exec_ms,
            "planning_time_ms": plan_ms,
            "shared_hit_blocks": blocks,
            "shared_read_blocks": 0,
            "total_shared_blocks": blocks,
            "temp_read_blocks": 0,
            "temp_written_blocks": 0,
            "actual_rows": 1,
            "subplans_removed": 0,
            "scan_types": ["Index Scan(idx)" if uses_index else "Seq Scan(tbl)"],
            "index_names": ["idx"] if uses_index else [],
            "uses_index": uses_index,
            "scanned_relations": relations or (scanned or []),
            "scanned_partitions": scanned or [],
        }

    def test_summarize_runs_picks_median_execution_run(self) -> None:
        runs = [
            self._metrics(exec_ms=5.0, plan_ms=0.1, blocks=100),
            self._metrics(exec_ms=2.0, plan_ms=0.3, blocks=40),
            self._metrics(exec_ms=1.0, plan_ms=0.2, blocks=20),
        ]
        summary = verifier.summarize_runs(runs)
        assert summary["execution_time_ms"] == 2.0
        assert summary["planning_time_ms"] == 0.2
        assert summary["total_shared_blocks"] == 40
        assert summary["all_execution_times_ms"] == [5.0, 2.0, 1.0]

    def test_compute_comparison(self) -> None:
        part = self._metrics(exec_ms=2.0, blocks=50, scanned=["fct_orders_y2024m03"])
        base = self._metrics(exec_ms=10.0, blocks=500)
        comp = verifier.compute_comparison(
            part, base, total_partitions=12, expected_partitions=["fct_orders_y2024m03"]
        )
        assert comp["speedup_x"] == 5.0
        assert comp["buffer_reduction_blocks"] == 450
        assert comp["buffer_reduction_pct"] == 90.0
        assert comp["scanned_partition_count"] == 1
        assert comp["pruned_partition_count"] == 11

    def test_assertions_pass_when_pruned_and_buffers_reduced(self) -> None:
        failures = verifier.evaluate_query_assertions(
            query_name="single_month_revenue_sla",
            partitioned=self._metrics(blocks=40, scanned=["fct_orders_y2024m03"]),
            baseline=self._metrics(blocks=400),
            total_partitions=12,
            expected_partitions=["fct_orders_y2024m03"],
            expect_pruning=True,
            expect_index=False,
            assert_pruning=True,
            assert_index_usage=True,
        )
        assert failures == []

    def test_assertions_fail_when_no_partition_pruned(self) -> None:
        all_parts = ["fct_orders_y2024m01", "fct_orders_y2024m02", "fct_orders_y2024m03"]
        failures = verifier.evaluate_query_assertions(
            query_name="single_month_revenue_sla",
            partitioned=self._metrics(blocks=40, scanned=all_parts),
            baseline=self._metrics(blocks=400),
            total_partitions=3,
            expected_partitions=["fct_orders_y2024m02"],
            expect_pruning=True,
            expect_index=False,
            assert_pruning=True,
            assert_index_usage=False,
        )
        assert any("did not eliminate any partition" in f for f in failures)
        assert any("do not match expected" in f for f in failures)

    def test_assertions_fail_when_extra_partition_scanned(self) -> None:
        failures = verifier.evaluate_query_assertions(
            query_name="single_month_revenue_sla",
            partitioned=self._metrics(
                blocks=80, scanned=["fct_orders_y2024m02", "fct_orders_y2024m03"]
            ),
            baseline=self._metrics(blocks=400),
            total_partitions=12,
            expected_partitions=["fct_orders_y2024m02"],
            expect_pruning=True,
            expect_index=False,
            assert_pruning=True,
            assert_index_usage=False,
        )
        assert any("do not match expected" in f for f in failures)

    def test_assertions_fail_when_missing_partition_in_plan(self) -> None:
        failures = verifier.evaluate_query_assertions(
            query_name="single_month_revenue_sla",
            partitioned=self._metrics(blocks=40, scanned=[], relations=["fct_orders"]),
            baseline=self._metrics(blocks=400),
            total_partitions=12,
            expected_partitions=["fct_orders_y2024m02"],
            expect_pruning=True,
            expect_index=False,
            assert_pruning=True,
            assert_index_usage=False,
        )
        assert any("no child partition appeared" in f for f in failures)

    def test_assertions_fail_when_fewer_than_two_partitions_or_no_expected(self) -> None:
        failures = verifier.evaluate_query_assertions(
            query_name="q",
            partitioned=self._metrics(blocks=10, scanned=["fct_orders_y2024m02"]),
            baseline=self._metrics(blocks=100),
            total_partitions=1,
            expected_partitions=[],
            expect_pruning=True,
            expect_index=False,
            assert_pruning=True,
            assert_index_usage=False,
        )
        assert any(">= 2 attached partitions" in f for f in failures)
        assert any("no attached child partition overlaps" in f for f in failures)

    def test_assertions_fail_when_buffers_not_reduced_on_multipage_baseline(self) -> None:
        failures = verifier.evaluate_query_assertions(
            query_name="q",
            partitioned=self._metrics(blocks=120, scanned=["fct_orders_y2024m02"]),
            baseline=self._metrics(blocks=100),
            total_partitions=6,
            expected_partitions=["fct_orders_y2024m02"],
            expect_pruning=True,
            expect_index=False,
            assert_pruning=True,
            assert_index_usage=False,
        )
        assert any("fewer shared buffer blocks" in f for f in failures)

    def test_assertions_fail_when_index_required_but_seq_scan_used(self) -> None:
        failures = verifier.evaluate_query_assertions(
            query_name="seller_in_month_lookup",
            partitioned=self._metrics(
                blocks=5, scanned=["fct_order_items_y2024m02"], uses_index=False
            ),
            baseline=self._metrics(blocks=100),
            total_partitions=6,
            expected_partitions=["fct_order_items_y2024m02"],
            expect_pruning=True,
            expect_index=True,
            assert_pruning=True,
            assert_index_usage=True,
        )
        assert any("expected an index scan" in f for f in failures)

    def test_format_summary_table_contains_expected_columns(self) -> None:
        sample = [
            {
                "query": "single_month_revenue_sla",
                "table": "fct_orders",
                "expect_pruning": True,
                "baseline": self._metrics(exec_ms=12.5, blocks=500),
                "partitioned": self._metrics(
                    exec_ms=1.25, blocks=40, scanned=["fct_orders_y2024m03"], uses_index=False
                ),
                "comparison": {
                    "speedup_x": 10.0,
                    "buffer_reduction_pct": 92.0,
                    "scanned_partition_count": 1,
                    "total_partition_count": 12,
                },
                "passed": True,
            }
        ]
        rendered = verifier.format_summary_table(sample)
        assert "single_month_revenue_sla" in rendered
        assert "1/12" in rendered
        assert "10.00x" in rendered
        assert "+92.0%" in rendered
        assert "PASS" in rendered

"""Generate publication-grade architecture, analytics, and PostgreSQL benchmark charts."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import matplotlib
import numpy as np

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

PROJECT_DIR = Path(__file__).resolve().parents[2]
DOCS_IMAGES_DIR = PROJECT_DIR / "docs/images"
BENCHMARK_REPORT_PATH = PROJECT_DIR / "reports/benchmark_results.json"

BG = "#f8fafc"
NAVY = "#0f172a"
SLATE = "#334155"
MUTED = "#64748b"
BLUE = "#2563eb"
TEAL = "#0d9488"
AMBER = "#d97706"
CORAL = "#e11d48"
PALE_BLUE = "#eff6ff"
PALE_TEAL = "#f0fdfa"
PALE_AMBER = "#fffbeb"
BORDER = "#cbd5e1"


def _save(fig: plt.Figure, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=150, bbox_inches="tight", facecolor=fig.get_facecolor())
    plt.close(fig)


def _draw_box(
    ax: plt.Axes,
    x: float,
    y: float,
    w: float,
    h: float,
    title: str,
    subtitle: str,
    facecolor: str = PALE_BLUE,
    edgecolor: str = BLUE,
) -> None:
    patch = FancyBboxPatch(
        (x, y),
        w,
        h,
        boxstyle="round,pad=0.3,rounding_size=1.8",
        facecolor=facecolor,
        edgecolor=edgecolor,
        linewidth=1.6,
    )
    ax.add_patch(patch)
    ax.text(
        x + w / 2,
        y + h * 0.65,
        title,
        ha="center",
        va="center",
        fontsize=11.5,
        fontweight="bold",
        color=NAVY,
    )
    ax.text(
        x + w / 2,
        y + h * 0.30,
        subtitle,
        ha="center",
        va="center",
        fontsize=8.8,
        color=SLATE,
    )


def _draw_arrow(
    ax: plt.Axes,
    start: tuple[float, float],
    end: tuple[float, float],
    color: str = BLUE,
) -> None:
    ax.add_patch(
        FancyArrowPatch(
            start,
            end,
            arrowstyle="-|>",
            mutation_scale=14,
            linewidth=1.8,
            color=color,
        )
    )


def build_architecture_chart(report: dict[str, Any], out_path: Path) -> None:
    """Create end-to-end ETL architecture and PostgreSQL 16 star-schema diagram."""
    fig, ax = plt.subplots(figsize=(15, 7.2), facecolor=BG)
    ax.set_facecolor(BG)
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 100)
    ax.axis("off")

    kpis = report["real_olist_analytics"]["kpis"]
    ax.text(
        2,
        93.5,
        "Olist E-Commerce Data Warehouse & High-Throughput ETL Architecture",
        fontsize=18,
        fontweight="bold",
        color=NAVY,
    )
    ax.text(
        2,
        88.2,
        (
            f"Real Olist ({kpis['delivered_orders']:,} delivered orders • {kpis['order_items']:,} items • "
            f"{kpis['payments']:,} payments)  |  PostgreSQL 16 COPY + TEMP Staging Upsert  |  Parquet Quarantine"
        ),
        fontsize=10.5,
        color=MUTED,
    )

    # Top row: ETL pipeline stages
    stages = [
        ("1. Acquire", "HuggingFace Olist\nor 250k Synthetic", PALE_BLUE, BLUE),
        ("2. Extract", "6 CSVs as str\nSchema contracts", PALE_BLUE, BLUE),
        ("3. Transform", "Clean + SLA calc\nFreight & Seller", PALE_TEAL, TEAL),
        ("4. Validate", "Single-pass 21 rules\nValidationReport", PALE_TEAL, TEAL),
        ("5. COPY Stage", "TEMP tables +\nON CONFLICT UPDATE", PALE_BLUE, BLUE),
        ("6. Analytics", "5 Views + CTEs\nWindow + SLA SQL", PALE_BLUE, BLUE),
    ]
    for i, (title, sub, fc, ec) in enumerate(stages):
        x = 2 + i * 16.3
        _draw_box(ax, x, 62, 14.2, 19, title, sub, fc, ec)
        if i < len(stages) - 1:
            _draw_arrow(ax, (x + 14.5, 71.5), (x + 16.0, 71.5), color=ec)

    # Quarantine & Quality Monitoring side branches
    _draw_box(
        ax,
        34.6,
        39,
        14.2,
        15,
        "Quarantine Sink",
        "rejected_rows.parquet\n+ rejection_reason",
        PALE_AMBER,
        AMBER,
    )
    _draw_arrow(ax, (41.7, 61.5), (41.7, 54.5), color=AMBER)

    _draw_box(
        ax,
        50.9,
        39,
        14.2,
        15,
        "Quality Monitor",
        "quality_checks table\nload_batch_id lineage",
        PALE_AMBER,
        AMBER,
    )
    _draw_arrow(ax, (58.0, 61.5), (58.0, 54.5), color=AMBER)

    # Bottom section: Star Schema model
    ax.text(2, 31, "PostgreSQL 16 Star Schema (Indexed + Lineage)", fontsize=12.5, fontweight="bold", color=NAVY)
    _draw_box(
        ax,
        2,
        8,
        17.5,
        19,
        "dim_customers",
        "customer_key (PK)\ncustomer_unique_id (IDX)\ncity, state (SCD1)",
        PALE_TEAL,
        TEAL,
    )
    _draw_box(
        ax,
        22.5,
        8,
        18.5,
        19,
        "fact_orders",
        "(order_id, item_id) PK\nprice, freight, seller_id\ndelivery_days, is_late",
        "#dbeafe",
        BLUE,
    )
    _draw_box(
        ax,
        44,
        8,
        16.5,
        19,
        "dim_products",
        "product_key (PK)\nproduct_id (UQ)\ncategory (IDX)",
        PALE_TEAL,
        TEAL,
    )
    _draw_box(
        ax,
        63.5,
        8,
        15.5,
        19,
        "dim_date",
        "date_key (PK)\nfull_date, year\nmonth, day",
        PALE_TEAL,
        TEAL,
    )
    _draw_box(
        ax,
        81.5,
        8,
        16.5,
        19,
        "fact_payments",
        "(order_id, seq) PK\npayment_type (IDX)\ninstallments, amount",
        "#dbeafe",
        BLUE,
    )

    _draw_arrow(ax, (22.2, 17.5), (19.8, 17.5), color=SLATE)
    _draw_arrow(ax, (41.3, 17.5), (43.7, 17.5), color=SLATE)
    _draw_arrow(ax, (81.2, 17.5), (79.3, 17.5), color=SLATE)

    _save(fig, out_path)


def build_revenue_and_sla_chart(report: dict[str, Any], out_path: Path) -> None:
    """2-panel Real Olist dashboard: Monthly Revenue trend + Delivery SLA by State."""
    analytics = report["real_olist_analytics"]
    kpis = analytics["kpis"]
    # Filter to main active months (orders >= 100) for clean readability
    monthly = [m for m in analytics["monthly"] if m["orders"] >= 100]
    state_sla = analytics["state_sla"][:12]

    fig = plt.figure(figsize=(15.5, 6.8), facecolor=BG)
    fig.text(
        0.04,
        0.94,
        "Real Olist E-Commerce Analytics: Monthly Revenue & Delivery SLA Performance",
        fontsize=17,
        fontweight="bold",
        color=NAVY,
    )
    fig.text(
        0.04,
        0.89,
        (
            f"Delivered Orders: {kpis['delivered_orders']:,}   •   "
            f"Item Revenue: BRL {kpis['item_revenue_brl'] / 1e6:.2f}M   •   "
            f"Freight: BRL {kpis['freight_revenue_brl'] / 1e6:.2f}M   •   "
            f"Avg Delivery: {kpis['avg_delivery_days']:.1f}d   •   "
            f"Late Rate: {kpis['late_delivery_rate_pct']:.2f}%"
        ),
        fontsize=10.5,
        color=BLUE,
        fontweight="bold",
    )

    # Left panel: Monthly item revenue + orders
    ax1 = fig.add_axes((0.06, 0.16, 0.42, 0.63), facecolor=BG)
    months = [m["month"][:7] for m in monthly]
    revs = [m["item_revenue"] / 1e6 for m in monthly]
    freight = [m["freight_revenue"] / 1e6 for m in monthly]
    x = np.arange(len(months))

    ax1.bar(x, revs, label="Item Revenue", color=BLUE, alpha=0.88, width=0.72)
    ax1.bar(x, freight, bottom=revs, label="Freight Revenue", color=TEAL, alpha=0.75, width=0.72)
    ax1.set_title("Monthly Gross Revenue (Item + Freight)", fontsize=13, fontweight="bold", color=NAVY, loc="left", pad=10)
    ax1.set_ylabel("BRL Millions", color=SLATE, fontsize=10)
    ax1.set_xticks(x[::2])
    ax1.set_xticklabels(months[::2], rotation=40, ha="right", fontsize=8.5, color=SLATE)
    ax1.grid(axis="y", linestyle="--", alpha=0.35, color=MUTED)
    ax1.spines[["top", "right"]].set_visible(False)
    ax1.legend(frameon=False, fontsize=9, loc="upper left")

    # Right panel: Late Delivery Rate % & Avg Delivery Days by State
    ax2 = fig.add_axes((0.56, 0.16, 0.39, 0.63), facecolor=BG)
    states = [s["state"] for s in state_sla][::-1]
    late_pcts = [s["late_delivery_rate_pct"] for s in state_sla][::-1]
    avg_days = [s["avg_delivery_days"] for s in state_sla][::-1]
    y = np.arange(len(states))

    colors = [CORAL if p >= 12 else AMBER if p >= 8 else TEAL for p in late_pcts]
    bars = ax2.barh(y, late_pcts, color=colors, height=0.68, alpha=0.9)
    ax2.set_yticks(y)
    ax2.set_yticklabels(states, fontsize=9.5, fontweight="bold", color=NAVY)
    ax2.set_xlabel("Late Delivery Rate (%)", color=SLATE, fontsize=10)
    ax2.set_title("Delivery SLA by Brazilian State (≥500 Orders)", fontsize=13, fontweight="bold", color=NAVY, loc="left", pad=10)
    ax2.set_xlim(0, max(late_pcts) * 1.28)
    ax2.grid(axis="x", linestyle="--", alpha=0.35, color=MUTED)
    ax2.spines[["top", "right"]].set_visible(False)

    for bar, pct, days in zip(bars, late_pcts, avg_days, strict=True):
        ax2.text(
            bar.get_width() + 0.3,
            bar.get_y() + bar.get_height() / 2,
            f"{pct:.1f}% ({days:.1f}d avg)",
            va="center",
            fontsize=8.5,
            color=SLATE,
            fontweight="bold",
        )

    _save(fig, out_path)


def build_benchmark_chart(report: dict[str, Any], out_path: Path) -> None:
    """2-panel PostgreSQL 16 Benchmark: COPY vs executemany throughput + EXPLAIN ANALYZE indexing."""
    lb = report["load_benchmarks"]
    explain = report["explain_analyze_250k"]

    fig = plt.figure(figsize=(15.5, 6.8), facecolor=BG)
    fig.text(
        0.04,
        0.94,
        f"PostgreSQL {report['postgresql_version'].split()[0]} Performance Benchmarks: COPY Staging & Indexing",
        fontsize=17,
        fontweight="bold",
        color=NAVY,
    )
    fig.text(
        0.04,
        0.89,
        "Measured live against Docker postgres:16-alpine (fresh schemas, ANALYZE enabled, median of 3 EXPLAIN ANALYZE runs)",
        fontsize=10.2,
        color=MUTED,
    )

    # Left panel: COPY vs executemany throughput (rows/sec)
    ax1 = fig.add_axes((0.06, 0.16, 0.31, 0.61), facecolor=BG)
    labels = [
        f"Real Olist\n({lb['real_olist']['copy']['total_rows']:,} rows)",
        f"250k Synthetic\n({lb['scaled_synthetic_250k']['copy']['total_rows']:,} rows)",
    ]
    copy_rps = [
        lb["real_olist"]["copy"]["rows_per_second"] / 1000.0,
        lb["scaled_synthetic_250k"]["copy"]["rows_per_second"] / 1000.0,
    ]
    exec_rps = [
        lb["real_olist"]["executemany"]["rows_per_second"] / 1000.0,
        lb["scaled_synthetic_250k"]["executemany"]["rows_per_second"] / 1000.0,
    ]
    speedups = [
        lb["real_olist"]["speedup_x"],
        lb["scaled_synthetic_250k"]["speedup_x"],
    ]

    x = np.arange(len(labels))
    w = 0.34
    b1 = ax1.bar(x - w / 2, copy_rps, w, label="COPY Staging Upsert", color=BLUE)
    b2 = ax1.bar(x + w / 2, exec_rps, w, label="executemany", color=MUTED, alpha=0.7)

    ax1.set_title("Load Throughput (k rows / sec)", fontsize=13, fontweight="bold", color=NAVY, loc="left", pad=26)
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels, fontsize=9.8, color=NAVY, fontweight="bold")
    ax1.set_ylabel("Thousand Rows / Second", color=SLATE, fontsize=10)
    ax1.set_ylim(0, max(copy_rps) * 1.28)
    ax1.grid(axis="y", linestyle="--", alpha=0.35, color=MUTED)
    ax1.spines[["top", "right"]].set_visible(False)
    ax1.legend(frameon=False, fontsize=8.8, loc="lower left", bbox_to_anchor=(0.0, 1.01), ncol=2)

    for bar, rps, spd in zip(b1, copy_rps, speedups, strict=True):
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + max(copy_rps) * 0.02,
            f"{rps:.1f}k/s\n({spd:.2f}x)",
            ha="center",
            va="bottom",
            fontsize=8.6,
            fontweight="bold",
            color=BLUE,
        )
    for bar, rps in zip(b2, exec_rps, strict=True):
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + max(copy_rps) * 0.02,
            f"{rps:.1f}k/s",
            ha="center",
            va="bottom",
            fontsize=8.6,
            color=SLATE,
        )

    # Right panel: EXPLAIN ANALYZE before vs after indexing (ms)
    ax2 = fig.add_axes((0.58, 0.16, 0.38, 0.61), facecolor=BG)
    q_names = [e["query"].replace("_", " ").title() for e in explain][::-1]
    before_ms = [e["before_ms"] for e in explain][::-1]
    after_ms = [e["after_ms"] for e in explain][::-1]
    q_speedups = [e["speedup_x"] for e in explain][::-1]

    y = np.arange(len(q_names))
    h = 0.36
    ax2.barh(y + h / 2, before_ms, h, label="Before Secondary Indexes", color=CORAL, alpha=0.8)
    ax2.barh(y - h / 2, after_ms, h, label="After Composite & Secondary Indexes", color=TEAL, alpha=0.92)
    ax2.set_yticks(y)
    ax2.set_yticklabels(q_names, fontsize=8.8, color=NAVY)
    ax2.set_xlabel("Median Execution Time (ms) — lower is better", color=SLATE, fontsize=10)
    ax2.set_title("EXPLAIN (ANALYZE, BUFFERS) on 250k Warehouse", fontsize=13, fontweight="bold", color=NAVY, loc="left", pad=26)
    ax2.set_xlim(0, max(before_ms) * 1.48)
    ax2.grid(axis="x", linestyle="--", alpha=0.35, color=MUTED)
    ax2.spines[["top", "right"]].set_visible(False)
    ax2.legend(frameon=False, fontsize=8.6, loc="lower left", bbox_to_anchor=(0.0, 1.01), ncol=2)

    for idx, (b_ms, a_ms, spd) in enumerate(zip(before_ms, after_ms, q_speedups, strict=True)):
        a_str = f"{a_ms:.2f}ms" if a_ms < 1.0 else f"{a_ms:.1f}ms"
        ax2.text(
            max(b_ms, a_ms) + max(before_ms) * 0.025,
            idx,
            f"{b_ms:.1f}ms -> {a_str} ({spd:.1f}x)",
            va="center",
            fontsize=8.3,
            fontweight="bold",
            color=NAVY,
        )

    _save(fig, out_path)


def build_category_and_payments_chart(report: dict[str, Any], out_path: Path) -> None:
    """2-panel Real Olist Merchandising & Payments chart."""
    analytics = report["real_olist_analytics"]
    cats = analytics["top_categories"][:8][::-1]
    pays = analytics["payments"]

    fig = plt.figure(figsize=(15.5, 6.5), facecolor=BG)
    fig.text(
        0.04,
        0.93,
        "Real Olist Merchandising & Payment Behavior",
        fontsize=17,
        fontweight="bold",
        color=NAVY,
    )
    fig.text(
        0.04,
        0.88,
        "Top product categories by delivered item revenue and payment method breakdown with installment depth",
        fontsize=10.5,
        color=MUTED,
    )

    # Left panel: Top 8 Categories
    ax1 = fig.add_axes((0.14, 0.15, 0.36, 0.65), facecolor=BG)
    c_labels = [c["category"].replace("_", " ").title() for c in cats]
    c_vals = [c["item_revenue"] / 1e6 for c in cats]
    bars = ax1.barh(c_labels, c_vals, color=BLUE, alpha=0.9, height=0.66)
    ax1.set_title("Top 8 Categories by Item Revenue", fontsize=13, fontweight="bold", color=NAVY, loc="left", pad=10)
    ax1.set_xlabel("Item Revenue (BRL Millions)", color=SLATE, fontsize=10)
    ax1.set_xlim(0, max(c_vals) * 1.24)
    ax1.grid(axis="x", linestyle="--", alpha=0.35, color=MUTED)
    ax1.spines[["top", "right"]].set_visible(False)
    for bar, v in zip(bars, c_vals, strict=True):
        ax1.text(
            bar.get_width() + 0.02,
            bar.get_y() + bar.get_height() / 2,
            f"BRL {v:.2f}M",
            va="center",
            fontsize=8.8,
            fontweight="bold",
            color=NAVY,
        )

    # Right panel: Payment Methods (total volume + avg installments)
    ax2 = fig.add_axes((0.58, 0.15, 0.37, 0.65), facecolor=BG)
    p_labels = [p["payment_type"].replace("_", " ").title() for p in pays]
    p_vals = [p["total_payment_amount"] / 1e6 for p in pays]
    p_inst = [p["avg_installments"] for p in pays]
    p_colors = [BLUE, TEAL, AMBER, CORAL][: len(pays)]
    bars2 = ax2.bar(p_labels, p_vals, color=p_colors, alpha=0.9, width=0.58)
    ax2.set_title("Payment Volume & Average Installments", fontsize=13, fontweight="bold", color=NAVY, loc="left", pad=10)
    ax2.set_ylabel("Total Payment Volume (BRL Millions)", color=SLATE, fontsize=10)
    ax2.set_ylim(0, max(p_vals) * 1.22)
    ax2.grid(axis="y", linestyle="--", alpha=0.35, color=MUTED)
    ax2.spines[["top", "right"]].set_visible(False)
    for bar, v, inst in zip(bars2, p_vals, p_inst, strict=True):
        ax2.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + max(p_vals) * 0.02,
            f"BRL {v:.2f}M\n({inst:.1f}x inst.)",
            ha="center",
            va="bottom",
            fontsize=8.8,
            fontweight="bold",
            color=NAVY,
        )

    _save(fig, out_path)


def generate_all_charts(
    report_path: Path = BENCHMARK_REPORT_PATH,
    output_dir: Path = DOCS_IMAGES_DIR,
) -> list[Path]:
    """Generate all 4 publication-grade PNG charts from benchmark_results.json."""
    report = json.loads(Path(report_path).read_text())
    outputs = [
        output_dir / "architecture.png",
        output_dir / "revenue_and_sla_analytics.png",
        output_dir / "copy_vs_executemany_benchmark.png",
        output_dir / "category_affinity_and_payments.png",
    ]
    build_architecture_chart(report, outputs[0])
    build_revenue_and_sla_chart(report, outputs[1])
    build_benchmark_chart(report, outputs[2])
    build_category_and_payments_chart(report, outputs[3])
    return outputs


def main() -> int:
    generated = generate_all_charts()
    for path in generated:
        print(f"Generated {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

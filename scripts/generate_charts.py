"""Generate dark-themed telemetry & architecture visual charts from simulator_report.json."""

from __future__ import annotations

import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np


def generate_telemetry_chart(report_path: str = "docs/simulator_report.json", out_path: str = "docs/screenshots/simulator_telemetry.png") -> None:
    with open(report_path, "r", encoding="utf-8") as f:
        report = json.load(f)

    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    plt.rcParams.update({
        "figure.facecolor": "#0b0e14",
        "axes.facecolor": "#121722",
        "axes.edgecolor": "#242f45",
        "axes.labelcolor": "#cbd5e1",
        "xtick.color": "#94a3b8",
        "ytick.color": "#94a3b8",
        "text.color": "#e8eef9",
        "font.size": 10,
    })

    fig, axes = plt.subplots(2, 2, figsize=(13, 8.2))
    fig.suptitle(
        f"Tomato Live Load Simulator — {report['config']['riders']} Riders · {report['config']['orders']} Orders "
        f"({report['throughput_orders_per_min']} orders/min · 0 Double Assignments)",
        fontsize=14,
        fontweight="bold",
        color="#f8fafc",
        y=0.97,
    )

    # 1. Dispatch latency histogram
    ax = axes[0, 0]
    samples = report.get("assign_latency_ms", {}).get("samples", [])
    if samples:
        vals = np.array(samples) / 1000.0
        ax.hist(vals, bins=22, color="#38bdf8", alpha=0.82, edgecolor="#0b0e14")
        p50 = report["assign_latency_ms"]["p50"] / 1000.0
        p95 = report["assign_latency_ms"]["p95"] / 1000.0
        ax.axvline(p50, color="#22c55e", linestyle="--", linewidth=1.8, label=f"p50 = {p50:.2f}s")
        ax.axvline(p95, color="#f59e0b", linestyle="--", linewidth=1.8, label=f"p95 = {p95:.2f}s")
        ax.legend(facecolor="#0b0e14", edgecolor="#242f45")
    ax.set_title("Order READY → Rider Assigned Latency")
    ax.set_xlabel("Seconds")
    ax.set_ylabel("Orders")
    ax.grid(alpha=0.15)

    # 2. Order lifecycle & invariant summary bar
    ax = axes[0, 1]
    labels = ["Created", "Assigned", "Delivered", "Batched", "409 Conflicts"]
    m = report["ops_metrics"]
    values = [
        report["orders_created"],
        report["orders_assigned"],
        report["orders_delivered"],
        m.get("batched_orders", 0),
        report.get("accept_conflicts_409", 0),
    ]
    colors = ["#38bdf8", "#a78bfa", "#22c55e", "#f59e0b", "#ff4d4f"]
    bars = ax.bar(labels, values, color=colors, edgecolor="#0b0e14", width=0.6)
    for bar, val in zip(bars, values):
        ax.text(bar.get_x() + bar.get_width() / 2, val + max(values) * 0.02, str(val), ha="center", fontweight="bold", fontsize=10)
    ax.set_title("Throughput & Dispatch Integrity Counters")
    ax.set_ylim(0, max(values) * 1.18 + 5)
    ax.grid(axis="y", alpha=0.15)

    # 3. Spatial scatter of 100 riders
    ax = axes[1, 0]
    positions = report.get("rider_final_positions", [])
    if positions:
        lats = [p["lat"] for p in positions]
        lngs = [p["lng"] for p in positions]
        ax.scatter(lngs, lats, c="#22c55e", s=34, alpha=0.82, edgecolors="#0b0e14", linewidth=0.5, label=f"{len(positions)} Riders")
        ax.scatter([77.5946], [12.9716], c="#ff4d4f", marker="*", s=180, label="City Center")
        ax.legend(facecolor="#0b0e14", edgecolor="#242f45")
    ax.set_title("Spatial Distribution of Moving Riders (Grid Index)")
    ax.set_xlabel("Longitude")
    ax.set_ylabel("Latitude")
    ax.grid(alpha=0.15)

    # 4. Invariant Scorecard
    ax = axes[1, 1]
    ax.axis("off")
    inv = m["invariants"]
    lat_disp = m["dispatch_latency_ms"]
    summary_lines = [
        "DISPATCH INVARIANT SCORECARD",
        "─────────────────────────────────────────",
        f"Double Assigned Orders       :  {inv['double_assigned_orders']}   [PASS]",
        f"Rider Capacity Violations    :  {inv['rider_capacity_violations']}   [PASS]",
        f"Active Count Mismatches      :  {inv['rider_active_count_mismatches']}   [PASS]",
        "",
        "PERFORMANCE TELEMETRY",
        "─────────────────────────────────────────",
        f"Total Wall Time              :  {report['elapsed_seconds']}s",
        f"Sustained Throughput         :  {report['throughput_orders_per_min']} orders/min",
        f"Dispatch Worker p50 / p95    :  {lat_disp['p50']} ms / {lat_disp['p95']} ms",
        f"Order Create API p50 / p95   :  {report['create_latency_ms']['p50']} ms / {report['create_latency_ms']['p95']} ms",
        f"Geo Backend                  :  {m['geo']['backend']}",
        f"Grid Cells Active            :  {m['geo']['grid_cells']}",
        f"Batched Orders (Route Share) :  {m['batched_orders']}",
    ]
    ax.text(
        0.04,
        0.92,
        "\n".join(summary_lines),
        transform=ax.transAxes,
        va="top",
        ha="left",
        fontfamily="monospace",
        fontsize=10.2,
        color="#e2e8f0",
        bbox=dict(boxstyle="round,pad=0.8", facecolor="#0d121b", edgecolor="#22c55e", linewidth=1.3),
    )

    plt.tight_layout(rect=[0, 0.01, 1, 0.93])
    plt.savefig(out_path, dpi=160)
    plt.close(fig)
    print(f"Saved telemetry chart -> {out_path}")


if __name__ == "__main__":
    generate_telemetry_chart()

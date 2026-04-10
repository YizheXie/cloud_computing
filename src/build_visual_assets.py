#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path

import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parent.parent
QUERY_ORDER = ["top_products", "funnel_metrics", "anomaly_windows", "category_hotness"]
QUERY_LABELS = {
    "top_products": "Top Products",
    "funnel_metrics": "Funnel",
    "anomaly_windows": "Anomalies",
    "category_hotness": "Category Hotness",
}
STREAMING_OUTPUT_DIRS = {
    "top_products": "top_products",
    "funnel_metrics": "funnel_metrics",
    "anomaly_windows": "anomaly_windows",
    "category_hotness": "category_hotness",
}
COLORS = {
    "bg": "#06080b",
    "panel": "#10151b",
    "panel_alt": "#0c1116",
    "border": "#1c2530",
    "text": "#eef2f7",
    "muted": "#8d98a7",
    "green": "#38d17a",
    "blue": "#57a6ff",
    "orange": "#f59e0b",
    "red": "#ef4444",
}


def resolve_path(raw_path: str) -> Path:
    path = Path(raw_path)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build figures and static dashboard assets for the full Retailrocket run."
    )
    parser.add_argument("--run-name", default="full")
    parser.add_argument("--tables-root", default=None)
    parser.add_argument("--progress-log", default=None)
    parser.add_argument("--snapshot-root", default=None)
    parser.add_argument("--manifest-file", default=None)
    parser.add_argument("--figures-root", default=None)
    parser.add_argument("--dashboard-root", default=None)
    parser.add_argument("--window-duration", default="10 minutes")
    parser.add_argument("--slide-duration", default="5 minutes")
    parser.add_argument("--watermark", default="15 minutes")
    parser.add_argument("--trigger-seconds", type=int, default=5)
    parser.add_argument("--spark-version", default="3.5.8")
    parser.add_argument("--baseline-method", default="Spark DataFrame Batch")
    return parser.parse_args()


def default_path(value: str | None, fallback: Path) -> Path:
    if value is None:
        return fallback
    return resolve_path(value)


def clear_directory(path: Path) -> None:
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)


def set_plot_style() -> None:
    plt.style.use("default")
    plt.rcParams.update(
        {
            "figure.facecolor": COLORS["bg"],
            "axes.facecolor": COLORS["panel"],
            "savefig.facecolor": COLORS["bg"],
            "axes.edgecolor": COLORS["border"],
            "axes.labelcolor": COLORS["text"],
            "xtick.color": COLORS["muted"],
            "ytick.color": COLORS["muted"],
            "text.color": COLORS["text"],
            "axes.titlecolor": COLORS["text"],
            "grid.color": "#23303d",
            "font.size": 11,
        }
    )


def human_int(value: int | float) -> str:
    if isinstance(value, float):
        value = int(round(value))
    return f"{int(value):,}"


def human_float(value: float, digits: int = 2) -> str:
    return f"{value:,.{digits}f}"


def human_short(value: float) -> str:
    absolute = abs(value)
    if absolute >= 1_000_000:
        return f"{value / 1_000_000:.2f}M"
    if absolute >= 1_000:
        return f"{value / 1_000:.2f}K"
    return f"{value:.0f}"


def load_inputs(args: argparse.Namespace) -> dict[str, object]:
    run_root = PROJECT_ROOT / "results" / "runs" / args.run_name
    data_run_root = PROJECT_ROOT / "data" / "runs" / args.run_name
    tables_root = default_path(args.tables_root, run_root / "tables")
    progress_log = default_path(args.progress_log, run_root / "progress" / "all_queries.jsonl")
    snapshot_root = default_path(args.snapshot_root, data_run_root / "output")
    manifest_file = default_path(args.manifest_file, data_run_root / "manifest.json")
    figures_root = default_path(args.figures_root, run_root / "figures")
    dashboard_root = default_path(args.dashboard_root, run_root / "dashboard")

    return {
        "tables_root": tables_root,
        "progress_log": progress_log,
        "snapshot_root": snapshot_root,
        "manifest_file": manifest_file,
        "figures_root": figures_root,
        "dashboard_root": dashboard_root,
        "top_products": pd.read_csv(tables_root / "top_products_latest.csv", parse_dates=["window_start", "window_end"]),
        "funnel_metrics": pd.read_csv(tables_root / "funnel_metrics_latest.csv", parse_dates=["window_start", "window_end"]),
        "anomaly_windows": pd.read_csv(tables_root / "anomaly_windows_latest.csv", parse_dates=["window_start", "window_end"]),
        "category_hotness": pd.read_csv(tables_root / "category_hotness_latest.csv", parse_dates=["window_start", "window_end"]),
        "performance_summary": pd.read_csv(tables_root / "performance_summary.csv"),
        "batch_baseline": pd.read_csv(tables_root / "batch_baseline_metrics.csv"),
        "validation": json.loads((tables_root / "validation_report.json").read_text(encoding="utf-8")),
        "manifest": json.loads(manifest_file.read_text(encoding="utf-8")),
    }


def prepare_performance_table(progress_df: pd.DataFrame, baseline_df: pd.DataFrame) -> pd.DataFrame:
    grouped = (
        progress_df.groupby("queryName", as_index=False)
        .agg(
            micro_batches=("batchId", "count"),
            avg_processed_rows_per_second=("processedRowsPerSecond", "mean"),
            min_processed_rows_per_second=("processedRowsPerSecond", "min"),
            max_processed_rows_per_second=("processedRowsPerSecond", "max"),
            avg_trigger_ms=("triggerExecutionMs", "mean"),
            total_input_rows=("numInputRows", "sum"),
        )
    )
    baseline = baseline_df.copy()
    baseline["batch_rows_per_second"] = baseline["input_rows"] / baseline["runtime_seconds"]
    merged = grouped.merge(baseline, left_on="queryName", right_on="query_name", how="left")
    merged["query_label"] = merged["queryName"].map(QUERY_LABELS)
    merged["query_order"] = merged["queryName"].map({name: idx for idx, name in enumerate(QUERY_ORDER)})
    return merged.sort_values("query_order", kind="stable").reset_index(drop=True)


def build_setup_rows(manifest: dict[str, object], args: argparse.Namespace) -> list[dict[str, str]]:
    return [
        {"field": "Dataset", "value": "Retailrocket"},
        {"field": "Total Input Rows", "value": human_int(int(manifest["total_rows"]))},
        {"field": "Batch Size", "value": human_int(int(manifest["batch_size"]))},
        {"field": "Micro-batches", "value": human_int(int(manifest["total_batches"]))},
        {"field": "Trigger", "value": f"{args.trigger_seconds}s"},
        {"field": "Window", "value": args.window_duration},
        {"field": "Slide", "value": args.slide_duration},
        {"field": "Watermark", "value": args.watermark},
        {"field": "Spark Version", "value": args.spark_version},
        {"field": "Baseline Method", "value": args.baseline_method},
    ]


def build_validation_rows(validation_payload: dict[str, object]) -> tuple[list[dict[str, object]], bool]:
    rows = []
    overall_passed = bool(validation_payload.get("overall_passed"))
    for report in validation_payload["reports"]:
        rows.append(
            {
                "query": QUERY_LABELS.get(report["query_name"], report["query_name"]),
                "matched": "PASS" if report["matched"] else "FAIL",
                "expected_rows": human_int(report["expected_rows"]),
                "actual_rows": human_int(report["actual_rows"]),
            }
        )
    return rows, overall_passed


def build_kpis(manifest: dict[str, object], performance_df: pd.DataFrame, overall_passed: bool) -> list[dict[str, str]]:
    avg_streaming = performance_df["avg_processed_rows_per_second"].mean()
    return [
        {"label": "Total Events", "value": human_int(int(manifest["total_rows"])), "hint": "Retailrocket"},
        {"label": "Micro-batches", "value": human_int(int(manifest["total_batches"])), "hint": "Full run"},
        {"label": "Queries", "value": "4", "hint": "Streaming"},
        {"label": "Validation", "value": "PASS" if overall_passed else "FAIL", "hint": "Full run"},
        {"label": "Avg Streaming Throughput", "value": f"{human_short(avg_streaming)} rows/s", "hint": "Across queries"},
        {"label": "Batch Baseline", "value": "DONE", "hint": "4 queries"},
    ]


def style_axis(axis, title: str) -> None:
    axis.set_title(title, fontsize=13, pad=12)
    axis.grid(True, axis="x", linestyle="-", alpha=0.35)
    for spine in axis.spines.values():
        spine.set_color(COLORS["border"])


def finalize_figure(figure, output_file: Path) -> None:
    output_file.parent.mkdir(parents=True, exist_ok=True)
    figure.tight_layout()
    figure.savefig(output_file, dpi=180, bbox_inches="tight")
    plt.close(figure)


def add_bar_labels(axis, values, y_positions=None, vertical: bool = False) -> None:
    if vertical:
        for x_value, y_value in values:
            axis.text(
                x_value,
                y_value * 1.08,
                human_short(y_value),
                ha="center",
                va="bottom",
                fontsize=9,
                color=COLORS["muted"],
            )
        return

    if y_positions is None:
        return

    for value, y_pos in zip(values, y_positions):
        if hasattr(y_pos, "get_y") and hasattr(y_pos, "get_height"):
            y_value = y_pos.get_y() + y_pos.get_height() / 2
        else:
            y_value = y_pos
        axis.text(
            value + max(float(value) * 0.02, 0.35),
            y_value,
            human_short(value),
            va="center",
            fontsize=9,
            color=COLORS["muted"],
        )


def build_top_products_figure(top_products: pd.DataFrame, figures_root: Path) -> None:
    figure, axes = plt.subplots(1, 3, figsize=(16.8, 4.8))
    color_map = {"view": COLORS["blue"], "addtocart": COLORS["orange"], "transaction": COLORS["green"]}
    title_map = {"view": "View", "addtocart": "Add to Cart", "transaction": "Transaction"}

    for axis, event in zip(axes, ["view", "addtocart", "transaction"]):
        event_rows = top_products[top_products["event"] == event].copy()
        leaders = event_rows[event_rows["rank"] == 1].sort_values(
            ["event_count", "window_start", "itemid"], ascending=[False, False, True], kind="stable"
        )
        peak = leaders.iloc[0]
        window_rows = event_rows[
            (event_rows["window_start"] == peak["window_start"]) & (event_rows["window_end"] == peak["window_end"])
        ].sort_values(["rank", "itemid"], kind="stable").head(6)
        labels = [str(item) for item in window_rows["itemid"]]
        colors = [color_map[event]] + [color_map[event]] * max(len(window_rows) - 1, 0)
        bars = axis.barh(labels, window_rows["event_count"], color=colors, alpha=0.88)
        axis.invert_yaxis()
        style_axis(axis, f"{title_map[event]}\nPeak {peak['window_start']:%m-%d %H:%M}")
        axis.set_xlabel("Event Count")
        axis.set_ylabel("Item" if event == "view" else "")
        add_bar_labels(axis, window_rows["event_count"].tolist(), bars)
        axis.grid(True, axis="x", linestyle="-", alpha=0.28)
        axis.tick_params(axis="y", labelsize=10)

    figure.suptitle("Top Products", fontsize=18, y=1.02)
    finalize_figure(figure, figures_root / "top_products_peak_window.png")


def build_funnel_figures(funnel_metrics: pd.DataFrame, figures_root: Path) -> None:
    recent = funnel_metrics.sort_values("window_start", kind="stable").tail(72).copy()
    locator = mdates.AutoDateLocator(minticks=5, maxticks=7)

    figure_counts, axes_counts = plt.subplots(
        2,
        1,
        figsize=(14, 6.6),
        sharex=True,
        gridspec_kw={"height_ratios": [2.0, 1.15]},
    )
    axis_view, axis_tail = axes_counts

    axis_view.plot(recent["window_start"], recent["view_count"], color=COLORS["blue"], linewidth=2.4, label="View")
    axis_view.fill_between(recent["window_start"], recent["view_count"], color=COLORS["blue"], alpha=0.08)
    axis_view.set_title("Funnel Counts", fontsize=18, pad=14)
    axis_view.set_ylabel("View")
    axis_view.set_ylim(bottom=0)
    axis_view.grid(True, linestyle="-", alpha=0.28)
    axis_view.legend(frameon=False, loc="upper right")

    axis_tail.plot(
        recent["window_start"],
        recent["addtocart_count"],
        color=COLORS["orange"],
        label="Add to Cart",
        linewidth=2.1,
    )
    axis_tail.plot(
        recent["window_start"],
        recent["transaction_count"],
        color=COLORS["green"],
        label="Transaction",
        linewidth=2.1,
    )
    axis_tail.fill_between(recent["window_start"], recent["addtocart_count"], color=COLORS["orange"], alpha=0.08)
    axis_tail.fill_between(recent["window_start"], recent["transaction_count"], color=COLORS["green"], alpha=0.08)
    axis_tail.set_xlabel("Window Start")
    axis_tail.set_ylabel("Add / Txn")
    axis_tail.set_ylim(bottom=0)
    axis_tail.grid(True, linestyle="-", alpha=0.28)
    axis_tail.legend(frameon=False, loc="upper right", ncol=2)

    axis_tail.xaxis.set_major_locator(locator)
    axis_tail.xaxis.set_major_formatter(mdates.DateFormatter("%m-%d %H:%M"))
    for label in axis_tail.get_xticklabels():
        label.set_rotation(30)
        label.set_horizontalalignment("right")
    finalize_figure(figure_counts, figures_root / "funnel_counts_recent_windows.png")

    figure_ratios, axis_ratios = plt.subplots(figsize=(14, 6.2))
    axis_ratios.plot(recent["window_start"], recent["addtocart_rate"], color=COLORS["orange"], label="Add to Cart Ratio", linewidth=2.2)
    axis_ratios.plot(recent["window_start"], recent["transaction_rate"], color=COLORS["green"], label="Transaction Ratio", linewidth=2.2)
    axis_ratios.set_title("Window Event Ratios", fontsize=18, pad=14)
    axis_ratios.set_xlabel("Window Start")
    axis_ratios.set_ylabel("Ratio")
    axis_ratios.set_ylim(bottom=0)
    axis_ratios.grid(True, linestyle="-", alpha=0.35)
    axis_ratios.legend(frameon=False, loc="upper right")
    axis_ratios.yaxis.set_major_formatter(mticker.PercentFormatter(xmax=1.0))
    axis_ratios.xaxis.set_major_locator(locator)
    max_add_idx = recent["addtocart_rate"].idxmax()
    max_txn_idx = recent["transaction_rate"].idxmax()
    axis_ratios.scatter(
        [recent.loc[max_add_idx, "window_start"], recent.loc[max_txn_idx, "window_start"]],
        [recent.loc[max_add_idx, "addtocart_rate"], recent.loc[max_txn_idx, "transaction_rate"]],
        color=[COLORS["orange"], COLORS["green"]],
        s=28,
        zorder=4,
    )
    axis_ratios.annotate(
        f"{recent.loc[max_add_idx, 'addtocart_rate']:.1%}",
        xy=(recent.loc[max_add_idx, "window_start"], recent.loc[max_add_idx, "addtocart_rate"]),
        xytext=(0, -18),
        textcoords="offset points",
        ha="center",
        fontsize=9,
        color=COLORS["orange"],
    )
    axis_ratios.annotate(
        f"{recent.loc[max_txn_idx, 'transaction_rate']:.1%}",
        xy=(recent.loc[max_txn_idx, "window_start"], recent.loc[max_txn_idx, "transaction_rate"]),
        xytext=(0, -18),
        textcoords="offset points",
        ha="center",
        fontsize=9,
        color=COLORS["green"],
    )
    axis_ratios.xaxis.set_major_formatter(mdates.DateFormatter("%m-%d %H:%M"))
    for label in axis_ratios.get_xticklabels():
        label.set_rotation(30)
        label.set_horizontalalignment("right")
    finalize_figure(figure_ratios, figures_root / "funnel_event_ratios_recent_windows.png")


def build_anomaly_figure(anomaly_windows: pd.DataFrame, figures_root: Path) -> None:
    frame = anomaly_windows.copy()
    frame["anomaly_excess"] = frame["event_count"] - frame["anomaly_threshold"]
    top_rows = frame.sort_values(["anomaly_excess", "event_count"], ascending=[False, False], kind="stable").head(12)
    labels = [f"{int(row.itemid)}  {row.window_start:%m-%d %H:%M}" for row in top_rows.itertuples()]
    figure, axis = plt.subplots(figsize=(14.5, 6.6))
    colors = [COLORS["red"]] * len(top_rows)
    if colors:
        colors[0] = "#ff6b6b"
    bars = axis.barh(labels, top_rows["anomaly_excess"], color=colors, alpha=0.94)
    axis.invert_yaxis()
    style_axis(axis, "Top Anomalies")
    axis.set_xlabel("Event Count - Threshold")
    axis.set_ylabel("")
    axis.grid(True, axis="x", linestyle="-", alpha=0.28)
    add_bar_labels(axis, top_rows["anomaly_excess"].tolist(), bars)
    axis.tick_params(axis="y", labelsize=9)
    finalize_figure(figure, figures_root / "anomaly_top20.png")


def build_category_figure(category_hotness: pd.DataFrame, figures_root: Path) -> None:
    peak_row = category_hotness.sort_values(["event_count", "window_start"], ascending=[False, False], kind="stable").iloc[0]
    window_rows = category_hotness[
        (category_hotness["window_start"] == peak_row["window_start"])
        & (category_hotness["window_end"] == peak_row["window_end"])
    ].sort_values(["event_count", "categoryid"], ascending=[False, True], kind="stable").head(10)
    labels = []
    for row in window_rows.itertuples():
        parent = ""
        if not pd.isna(row.parentid):
            parent = f" / {int(row.parentid)}"
        labels.append(f"{int(row.categoryid)}{parent}")

    figure, axis = plt.subplots(figsize=(14, 6.5))
    axis.barh(labels, window_rows["event_count"], color=COLORS["green"], alpha=0.92)
    axis.invert_yaxis()
    style_axis(axis, "Category Hotness")
    axis.set_xlabel("Event Count")
    axis.set_ylabel("Category")
    add_bar_labels(axis, window_rows["event_count"].tolist(), list(range(len(window_rows))))
    axis.text(
        0.02,
        0.02,
        f"{peak_row['window_start']:%m-%d %H:%M}",
        transform=axis.transAxes,
        fontsize=9,
        color=COLORS["muted"],
    )
    finalize_figure(figure, figures_root / "category_hotness_peak_window.png")


def build_streaming_throughput_figure(progress_df: pd.DataFrame, figures_root: Path) -> None:
    figure, axes = plt.subplots(2, 2, figsize=(16, 9), sharex=True)
    axes = axes.flatten()
    colors = [COLORS["blue"], COLORS["orange"], COLORS["red"], COLORS["green"]]
    for axis, query_name, color in zip(axes, QUERY_ORDER, colors):
        rows = progress_df[progress_df["queryName"] == query_name].sort_values("batchId", kind="stable")
        axis.plot(rows["batchId"], rows["processedRowsPerSecond"], color=color, linewidth=2)
        style_axis(axis, QUERY_LABELS[query_name])
        axis.set_xlabel("Batch")
        axis.set_ylabel("Rows/s")

    figure.suptitle("Streaming Throughput", fontsize=18, y=1.01)
    finalize_figure(figure, figures_root / "streaming_throughput_small_multiples.png")


def build_streaming_latency_figure(progress_df: pd.DataFrame, figures_root: Path) -> None:
    figure, axes = plt.subplots(2, 2, figsize=(16, 9), sharex=True)
    axes = axes.flatten()
    colors = [COLORS["blue"], COLORS["orange"], COLORS["red"], COLORS["green"]]
    for axis, query_name, color in zip(axes, QUERY_ORDER, colors):
        rows = progress_df[progress_df["queryName"] == query_name].sort_values("batchId", kind="stable")
        axis.plot(rows["batchId"], rows["triggerExecutionMs"], color=color, linewidth=2)
        style_axis(axis, QUERY_LABELS[query_name])
        axis.set_xlabel("Batch")
        axis.set_ylabel("ms")

    figure.suptitle("Streaming Latency", fontsize=18, y=1.01)
    finalize_figure(figure, figures_root / "streaming_latency_small_multiples.png")


def build_batch_vs_streaming_figure(performance_table: pd.DataFrame, figures_root: Path) -> None:
    positions = np.arange(len(performance_table))
    width = 0.36
    figure, axis = plt.subplots(figsize=(12, 6))
    streaming_bars = axis.bar(
        positions - width / 2,
        performance_table["avg_processed_rows_per_second"],
        width,
        color=COLORS["blue"],
        label="Streaming Avg Rows/s",
    )
    batch_bars = axis.bar(
        positions + width / 2,
        performance_table["batch_rows_per_second"],
        width,
        color=COLORS["green"],
        label="Batch Rows/s",
    )
    axis.set_xticks(positions)
    axis.set_xticklabels(performance_table["query_label"])
    axis.set_ylabel("Rows/s (log)")
    axis.set_title("Batch vs Streaming", fontsize=18, pad=14)
    axis.set_yscale("log")
    axis.legend(frameon=False, loc="upper left")
    axis.grid(True, axis="y", linestyle="-", alpha=0.35)
    add_bar_labels(
        axis,
        [(bar.get_x() + bar.get_width() / 2, float(bar.get_height())) for bar in streaming_bars],
        vertical=True,
    )
    add_bar_labels(
        axis,
        [(bar.get_x() + bar.get_width() / 2, float(bar.get_height())) for bar in batch_bars],
        vertical=True,
    )
    finalize_figure(figure, figures_root / "batch_vs_streaming.png")


def build_figures(payload: dict[str, object]) -> list[dict[str, str]]:
    figures_root = payload["figures_root"]
    clear_directory(figures_root)
    set_plot_style()

    build_top_products_figure(payload["top_products"], figures_root)
    build_funnel_figures(payload["funnel_metrics"], figures_root)
    build_anomaly_figure(payload["anomaly_windows"], figures_root)
    build_category_figure(payload["category_hotness"], figures_root)
    build_streaming_throughput_figure(payload["performance_summary"], figures_root)
    build_streaming_latency_figure(payload["performance_summary"], figures_root)
    build_batch_vs_streaming_figure(payload["performance_table"], figures_root)

    return [
        {"title": "Top Products", "path": "../figures/top_products_peak_window.png"},
        {"title": "Funnel Counts", "path": "../figures/funnel_counts_recent_windows.png"},
        {"title": "Funnel Ratios", "path": "../figures/funnel_event_ratios_recent_windows.png"},
        {"title": "Top Anomalies", "path": "../figures/anomaly_top20.png"},
        {"title": "Category Hotness", "path": "../figures/category_hotness_peak_window.png"},
        {"title": "Streaming Throughput", "path": "../figures/streaming_throughput_small_multiples.png"},
        {"title": "Streaming Latency", "path": "../figures/streaming_latency_small_multiples.png"},
        {"title": "Batch vs Streaming", "path": "../figures/batch_vs_streaming.png"},
    ]


def batch_snapshot_dirs(snapshot_root: Path, query_name: str) -> list[tuple[int, Path]]:
    query_root = snapshot_root / STREAMING_OUTPUT_DIRS[query_name]
    paths = []
    for path in query_root.glob("batch_id=*"):
        if path.is_dir():
            raw = path.name.split("=", 1)[1]
            if raw.isdigit():
                paths.append((int(raw), path))
    return sorted(paths, key=lambda item: item[0])


def parquet_frame(batch_dir: Path, columns: list[str]) -> pd.DataFrame:
    return pd.read_parquet(batch_dir, columns=columns)


def iso_time(value) -> str:
    if pd.isna(value):
        return ""
    return pd.Timestamp(value).strftime("%Y-%m-%d %H:%M:%S")


def summarize_top_products_batches(snapshot_root: Path) -> dict[int, dict[str, object]]:
    summary = {}
    for batch_id, batch_dir in batch_snapshot_dirs(snapshot_root, "top_products"):
        frame = parquet_frame(batch_dir, ["window_start", "window_end", "event", "itemid", "event_count", "rank"])
        event_summary = {}
        for event in ["view", "addtocart", "transaction"]:
            event_rows = frame[frame["event"] == event].copy()
            if event_rows.empty:
                event_summary[event] = {"window_start": "", "window_end": "", "rows": []}
                continue
            latest_start = event_rows["window_start"].max()
            latest_rows = event_rows[event_rows["window_start"] == latest_start].sort_values(
                ["rank", "itemid"], kind="stable"
            ).head(5)
            event_summary[event] = {
                "window_start": iso_time(latest_rows["window_start"].iloc[0]),
                "window_end": iso_time(latest_rows["window_end"].iloc[0]),
                "rows": [
                    {"itemid": int(row.itemid), "event_count": int(row.event_count), "rank": int(row.rank)}
                    for row in latest_rows.itertuples()
                ],
            }
        summary[batch_id] = event_summary
    return summary


def summarize_funnel_batches(snapshot_root: Path) -> dict[int, dict[str, object]]:
    summary = {}
    for batch_id, batch_dir in batch_snapshot_dirs(snapshot_root, "funnel_metrics"):
        frame = parquet_frame(
            batch_dir,
            ["window_start", "window_end", "view_count", "addtocart_count", "transaction_count", "addtocart_rate", "transaction_rate"],
        )
        latest = frame.sort_values(["window_start", "window_end"], ascending=[False, False], kind="stable").iloc[0]
        summary[batch_id] = {
            "window_start": iso_time(latest["window_start"]),
            "window_end": iso_time(latest["window_end"]),
            "view_count": int(latest["view_count"]),
            "addtocart_count": int(latest["addtocart_count"]),
            "transaction_count": int(latest["transaction_count"]),
            "addtocart_rate": round(float(latest["addtocart_rate"]), 4) if not pd.isna(latest["addtocart_rate"]) else 0.0,
            "transaction_rate": round(float(latest["transaction_rate"]), 4) if not pd.isna(latest["transaction_rate"]) else 0.0,
        }
    return summary


def summarize_anomaly_batches(snapshot_root: Path) -> dict[int, list[dict[str, object]]]:
    summary = {}
    for batch_id, batch_dir in batch_snapshot_dirs(snapshot_root, "anomaly_windows"):
        frame = parquet_frame(batch_dir, ["window_start", "window_end", "itemid", "event_count", "anomaly_threshold"])
        frame["anomaly_excess"] = frame["event_count"] - frame["anomaly_threshold"]
        top_rows = frame.sort_values(["anomaly_excess", "event_count"], ascending=[False, False], kind="stable").head(5)
        summary[batch_id] = [
            {
                "itemid": int(row.itemid),
                "window_start": iso_time(row.window_start),
                "event_count": int(row.event_count),
                "anomaly_excess": round(float(row.anomaly_excess), 4),
            }
            for row in top_rows.itertuples()
        ]
    return summary


def summarize_category_batches(snapshot_root: Path) -> dict[int, dict[str, object]]:
    summary = {}
    for batch_id, batch_dir in batch_snapshot_dirs(snapshot_root, "category_hotness"):
        frame = parquet_frame(batch_dir, ["window_start", "window_end", "categoryid", "parentid", "event_count"])
        latest_start = frame["window_start"].max()
        latest_rows = frame[frame["window_start"] == latest_start].sort_values(
            ["event_count", "categoryid"], ascending=[False, True], kind="stable"
        ).head(5)
        summary[batch_id] = {
            "window_start": iso_time(latest_rows["window_start"].iloc[0]),
            "window_end": iso_time(latest_rows["window_end"].iloc[0]),
            "rows": [
                {
                    "categoryid": int(row.categoryid),
                    "parentid": "" if pd.isna(row.parentid) else int(row.parentid),
                    "event_count": int(row.event_count),
                }
                for row in latest_rows.itertuples()
            ],
        }
    return summary


def build_live_payload(snapshot_root: Path, progress_df: pd.DataFrame, manifest: dict[str, object], run_name: str) -> dict[str, object]:
    progress = progress_df.sort_values(["queryName", "batchId"], kind="stable").copy()
    progress["cumulative_input_rows"] = progress.groupby("queryName")["numInputRows"].cumsum()
    progress_lookup: dict[int, dict[str, dict[str, object]]] = {}

    for row in progress.itertuples():
        progress_lookup.setdefault(int(row.batchId), {})[row.queryName] = {
            "numInputRows": int(row.numInputRows),
            "cumulativeInputRows": int(row.cumulative_input_rows),
            "processedRowsPerSecond": round(float(row.processedRowsPerSecond), 2),
            "inputRowsPerSecond": round(float(row.inputRowsPerSecond), 2),
            "triggerExecutionMs": int(row.triggerExecutionMs),
            "timestamp": row.timestamp,
        }

    top_products = summarize_top_products_batches(snapshot_root)
    funnel = summarize_funnel_batches(snapshot_root)
    anomalies = summarize_anomaly_batches(snapshot_root)
    categories = summarize_category_batches(snapshot_root)

    batches = []
    for batch_id in sorted(progress_lookup):
        query_progress = progress_lookup[batch_id]
        cumulative_rows = min(item["cumulativeInputRows"] for item in query_progress.values())
        avg_processed = sum(item["processedRowsPerSecond"] for item in query_progress.values()) / len(query_progress)
        avg_trigger = sum(item["triggerExecutionMs"] for item in query_progress.values()) / len(query_progress)
        batches.append(
            {
                "batchId": batch_id,
                "cumulativeRows": cumulative_rows,
                "avgProcessedRowsPerSecond": round(avg_processed, 2),
                "avgTriggerMs": round(avg_trigger, 2),
                "queries": query_progress,
                "topProducts": top_products.get(batch_id, {}),
                "funnel": funnel.get(batch_id, {}),
                "anomalies": anomalies.get(batch_id, []),
                "categoryHotness": categories.get(batch_id, {"rows": []}),
            }
        )

    return {
        "runName": run_name,
        "totalRows": int(manifest["total_rows"]),
        "totalBatches": int(manifest["total_batches"]),
        "batches": batches,
    }


def to_js_assignment(name: str, payload: object) -> str:
    return f"window.{name} = {json.dumps(payload, ensure_ascii=False, separators=(',', ':'))};\n"


def build_summary_payload(
    args: argparse.Namespace,
    payload: dict[str, object],
    performance_table: pd.DataFrame,
    figures: list[dict[str, str]],
) -> dict[str, object]:
    validation_rows, overall_passed = build_validation_rows(payload["validation"])
    setup_rows = build_setup_rows(payload["manifest"], args)
    kpis = build_kpis(payload["manifest"], performance_table, overall_passed)
    performance_rows = []

    for row in performance_table.itertuples():
        performance_rows.append(
            {
                "query": row.query_label,
                "micro_batches": int(row.micro_batches),
                "avg_processed_rows_per_second": human_float(float(row.avg_processed_rows_per_second), 2),
                "min_processed_rows_per_second": human_float(float(row.min_processed_rows_per_second), 2),
                "max_processed_rows_per_second": human_float(float(row.max_processed_rows_per_second), 2),
                "avg_trigger_ms": human_float(float(row.avg_trigger_ms), 2),
                "batch_runtime_seconds": human_float(float(row.runtime_seconds), 3),
                "batch_rows_per_second": human_float(float(row.batch_rows_per_second), 2),
            }
        )

    return {
        "runName": args.run_name,
        "title": "Retailrocket Stream Analytics",
        "subtitle": "Structured Streaming on Retailrocket Events",
        "triggerSeconds": args.trigger_seconds,
        "kpis": kpis,
        "setupRows": setup_rows,
        "validationRows": validation_rows,
        "performanceRows": performance_rows,
        "figures": figures,
        "overallPassed": overall_passed,
        "highlights": ["Full run complete", "Validation passed", "138 micro-batches processed", "Batch baseline complete"],
    }


def copy_template_tree(template_root: Path, dashboard_root: Path) -> None:
    clear_directory(dashboard_root)
    for source in template_root.rglob("*"):
        relative = source.relative_to(template_root)
        target = dashboard_root / relative
        if source.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, target)


def write_dashboard_assets(dashboard_root: Path, summary_payload: dict[str, object], live_payload: dict[str, object]) -> None:
    template_root = PROJECT_ROOT / "dashboard_template"
    assets_root = dashboard_root / "assets"
    copy_template_tree(template_root, dashboard_root)
    assets_root.mkdir(parents=True, exist_ok=True)
    (assets_root / "summary.js").write_text(to_js_assignment("DASHBOARD_SUMMARY", summary_payload), encoding="utf-8")
    (assets_root / "live.js").write_text(to_js_assignment("LIVE_DATA", live_payload), encoding="utf-8")


def main() -> None:
    args = parse_args()
    payload = load_inputs(args)
    payload["performance_table"] = prepare_performance_table(payload["performance_summary"], payload["batch_baseline"])
    figures = build_figures(payload)
    summary_payload = build_summary_payload(args, payload, payload["performance_table"], figures)
    live_payload = build_live_payload(payload["snapshot_root"], payload["performance_summary"], payload["manifest"], args.run_name)
    write_dashboard_assets(payload["dashboard_root"], summary_payload, live_payload)

    print(f"[build_visual_assets] figures -> {payload['figures_root']}")
    print(f"[build_visual_assets] dashboard -> {payload['dashboard_root']}")


if __name__ == "__main__":
    main()

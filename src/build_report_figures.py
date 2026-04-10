#!/usr/bin/env python3
from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib.dates as mdates
import matplotlib.font_manager as fm
import matplotlib.patheffects as pe
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
import pandas as pd

from build_visual_assets import PROJECT_ROOT, QUERY_LABELS, QUERY_ORDER, load_inputs, prepare_performance_table


REPORT_COLORS = {
    "bg": "#ffffff",
    "panel": "#ffffff",
    "border": "#b8c2cc",
    "text": "#1f2933",
    "muted": "#5f6b7a",
    "grid": "#d9e1e8",
    "blue": "#355c8c",
    "orange": "#c97835",
    "green": "#3d7a5e",
    "red": "#bb5a5a",
    "black": "#334155",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build white-background report figures for the Retailrocket full run.")
    parser.add_argument("--run-name", default="full")
    parser.add_argument("--tables-root", default=None)
    parser.add_argument("--progress-log", default=None)
    parser.add_argument("--snapshot-root", default=None)
    parser.add_argument("--manifest-file", default=None)
    parser.add_argument("--figures-root", default=None)
    parser.add_argument("--dashboard-root", default=None)
    return parser.parse_args()


def clear_directory(path: Path) -> None:
    if path.exists():
        for child in path.iterdir():
            if child.is_dir():
                clear_directory(child)
                child.rmdir()
            else:
                child.unlink()
    else:
        path.mkdir(parents=True, exist_ok=True)


def register_times_new_roman() -> None:
    font_candidates = [
        Path("/mnt/c/Windows/Fonts/times.ttf"),
        Path("/mnt/c/Windows/Fonts/timesbd.ttf"),
        Path("/mnt/c/Windows/Fonts/timesi.ttf"),
        Path("/mnt/c/Windows/Fonts/timesbi.ttf"),
    ]
    for font_path in font_candidates:
        if font_path.exists():
            fm.fontManager.addfont(str(font_path))


def set_plot_style() -> None:
    register_times_new_roman()
    plt.style.use("default")
    plt.rcParams.update(
        {
            "figure.facecolor": REPORT_COLORS["bg"],
            "axes.facecolor": REPORT_COLORS["panel"],
            "savefig.facecolor": REPORT_COLORS["bg"],
            "axes.edgecolor": REPORT_COLORS["border"],
            "axes.labelcolor": REPORT_COLORS["text"],
            "xtick.color": REPORT_COLORS["muted"],
            "ytick.color": REPORT_COLORS["muted"],
            "text.color": REPORT_COLORS["text"],
            "axes.titlecolor": REPORT_COLORS["text"],
            "grid.color": REPORT_COLORS["grid"],
            "grid.alpha": 0.75,
            "font.family": "Times New Roman",
            "font.size": 11.5,
            "axes.titlesize": 14.5,
            "axes.labelsize": 11,
            "legend.fontsize": 10,
            "xtick.labelsize": 10,
            "ytick.labelsize": 10,
            "axes.linewidth": 0.85,
            "xtick.major.width": 0.85,
            "ytick.major.width": 0.85,
            "xtick.major.size": 3.5,
            "ytick.major.size": 3.5,
        }
    )


def human_short(value: float) -> str:
    absolute = abs(value)
    if absolute >= 1_000_000:
        return f"{value / 1_000_000:.2f}M"
    if absolute >= 1_000:
        return f"{value / 1_000:.2f}K"
    if float(value).is_integer():
        return f"{int(value)}"
    return f"{value:.1f}"


def style_axis(axis, title: str) -> None:
    axis.set_title(title, fontsize=14.5, pad=11, fontweight="semibold")
    axis.grid(True, linestyle=(0, (2.5, 2.5)), linewidth=0.75)
    axis.set_axisbelow(True)
    axis.spines["top"].set_visible(False)
    axis.spines["right"].set_visible(False)
    axis.spines["left"].set_color(REPORT_COLORS["border"])
    axis.spines["bottom"].set_color(REPORT_COLORS["border"])
    axis.spines["left"].set_linewidth(0.9)
    axis.spines["bottom"].set_linewidth(0.9)
    axis.tick_params(axis="both", colors=REPORT_COLORS["muted"])


def finalize_figure(figure, output_file: Path) -> None:
    output_file.parent.mkdir(parents=True, exist_ok=True)
    figure.tight_layout()
    figure.savefig(output_file, dpi=240, bbox_inches="tight", pad_inches=0.08, facecolor=REPORT_COLORS["bg"])
    plt.close(figure)


def add_horizontal_bar_labels(axis, bars) -> None:
    max_width = max(float(bar.get_width()) for bar in bars) if bars else 0.0
    for bar in bars:
        width = float(bar.get_width())
        axis.text(
            width + max(max_width * 0.015, 0.25),
            bar.get_y() + bar.get_height() / 2,
            human_short(width),
            va="center",
            ha="left",
            fontsize=9,
            color=REPORT_COLORS["muted"],
        )


def add_vertical_bar_labels(axis, bars) -> None:
    ymax = max(float(bar.get_height()) for bar in bars) if bars else 0.0
    for bar in bars:
        height = float(bar.get_height())
        axis.text(
            bar.get_x() + bar.get_width() / 2,
            height * 1.04 if height > 0 else 0.05,
            human_short(height),
            ha="center",
            va="bottom",
            fontsize=9,
            color=REPORT_COLORS["muted"],
        )
    if ymax > 0:
        axis.set_ylim(top=ymax * 1.18)


def apply_subtle_bar_shadow(bars) -> None:
    for bar in bars:
        bar.set_path_effects(
            [
                pe.SimplePatchShadow(offset=(1.2, -1.2), shadow_rgbFace=(0, 0, 0), alpha=0.10, rho=0.98),
                pe.Normal(),
            ]
        )


def build_top_products_figure(top_products: pd.DataFrame, figures_root: Path) -> None:
    figure, axes = plt.subplots(1, 3, figsize=(15.8, 4.8))
    color_map = {"view": REPORT_COLORS["blue"], "addtocart": REPORT_COLORS["orange"], "transaction": REPORT_COLORS["green"]}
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
        bars = axis.barh(
            labels,
            window_rows["event_count"],
            color=color_map[event],
            alpha=0.9,
            edgecolor=REPORT_COLORS["black"],
            linewidth=0.45,
        )
        apply_subtle_bar_shadow(bars)
        axis.invert_yaxis()
        style_axis(axis, f"{title_map[event]}\n{peak['window_start']:%m-%d %H:%M}")
        axis.set_xlabel("Event Count")
        axis.set_ylabel("Item" if event == "view" else "")
        axis.set_xlim(left=0)
        add_horizontal_bar_labels(axis, bars)
        axis.grid(True, axis="x")
        axis.grid(False, axis="y")

    figure.suptitle("Top Products", fontsize=17, y=1.02, fontweight="semibold")
    finalize_figure(figure, figures_root / "top_products_peak_window.png")


def build_funnel_figures(funnel_metrics: pd.DataFrame, figures_root: Path) -> None:
    recent = funnel_metrics.sort_values("window_start", kind="stable").tail(72).copy()
    locator = mdates.AutoDateLocator(minticks=5, maxticks=7)
    formatter = mdates.DateFormatter("%m-%d %H:%M")

    figure_counts, axes_counts = plt.subplots(
        2,
        1,
        figsize=(13.8, 6.6),
        sharex=True,
        gridspec_kw={"height_ratios": [2.0, 1.15]},
    )
    axis_view, axis_tail = axes_counts

    axis_view.plot(recent["window_start"], recent["view_count"], color=REPORT_COLORS["blue"], linewidth=2.0)
    style_axis(axis_view, "Funnel Counts")
    axis_view.set_ylabel("View")
    axis_view.set_ylim(bottom=0)
    axis_view.grid(True, axis="y")
    axis_view.grid(False, axis="x")

    axis_tail.plot(
        recent["window_start"],
        recent["addtocart_count"],
        color=REPORT_COLORS["orange"],
        linewidth=1.9,
        label="Add to Cart",
    )
    axis_tail.plot(
        recent["window_start"],
        recent["transaction_count"],
        color=REPORT_COLORS["green"],
        linewidth=1.9,
        label="Transaction",
    )
    style_axis(axis_tail, "Add to Cart / Transaction")
    axis_tail.set_ylabel("Count")
    axis_tail.set_xlabel("Window Start")
    axis_tail.set_ylim(bottom=0)
    axis_tail.legend(frameon=False, loc="upper right", ncol=2)
    axis_tail.grid(True, axis="y")
    axis_tail.grid(False, axis="x")

    axis_tail.xaxis.set_major_locator(locator)
    axis_tail.xaxis.set_major_formatter(formatter)
    for label in axis_tail.get_xticklabels():
        label.set_rotation(28)
        label.set_horizontalalignment("right")

    finalize_figure(figure_counts, figures_root / "funnel_counts_recent_windows.png")

    figure_ratios, axis_ratios = plt.subplots(figsize=(13.8, 5.8))
    axis_ratios.plot(recent["window_start"], recent["addtocart_rate"], color=REPORT_COLORS["orange"], linewidth=2.0, label="Add to Cart Ratio")
    axis_ratios.plot(recent["window_start"], recent["transaction_rate"], color=REPORT_COLORS["green"], linewidth=2.0, label="Transaction Ratio")
    style_axis(axis_ratios, "Window Event Ratios")
    axis_ratios.set_xlabel("Window Start")
    axis_ratios.set_ylabel("Ratio")
    axis_ratios.set_ylim(bottom=0)
    axis_ratios.legend(frameon=False, loc="upper right")
    axis_ratios.yaxis.set_major_formatter(mticker.PercentFormatter(xmax=1.0))
    axis_ratios.xaxis.set_major_locator(locator)
    axis_ratios.xaxis.set_major_formatter(formatter)
    axis_ratios.grid(True, axis="y")
    axis_ratios.grid(False, axis="x")

    max_add_idx = recent["addtocart_rate"].idxmax()
    max_txn_idx = recent["transaction_rate"].idxmax()
    axis_ratios.scatter(
        [recent.loc[max_add_idx, "window_start"], recent.loc[max_txn_idx, "window_start"]],
        [recent.loc[max_add_idx, "addtocart_rate"], recent.loc[max_txn_idx, "transaction_rate"]],
        color=[REPORT_COLORS["orange"], REPORT_COLORS["green"]],
        s=26,
        zorder=4,
    )
    axis_ratios.annotate(
        f"{recent.loc[max_add_idx, 'addtocart_rate']:.1%}",
        xy=(recent.loc[max_add_idx, "window_start"], recent.loc[max_add_idx, "addtocart_rate"]),
        xytext=(0, 9),
        textcoords="offset points",
        ha="center",
        fontsize=9,
        color=REPORT_COLORS["orange"],
    )
    axis_ratios.annotate(
        f"{recent.loc[max_txn_idx, 'transaction_rate']:.1%}",
        xy=(recent.loc[max_txn_idx, "window_start"], recent.loc[max_txn_idx, "transaction_rate"]),
        xytext=(0, 9),
        textcoords="offset points",
        ha="center",
        fontsize=9,
        color=REPORT_COLORS["green"],
    )
    for label in axis_ratios.get_xticklabels():
        label.set_rotation(28)
        label.set_horizontalalignment("right")

    finalize_figure(figure_ratios, figures_root / "funnel_event_ratios_recent_windows.png")


def build_anomaly_figure(anomaly_windows: pd.DataFrame, figures_root: Path) -> None:
    frame = anomaly_windows.copy()
    frame["anomaly_excess"] = frame["event_count"] - frame["anomaly_threshold"]
    top_rows = frame.sort_values(["anomaly_excess", "event_count"], ascending=[False, False], kind="stable").head(12)
    labels = [f"{int(row.itemid)}  {row.window_start:%m-%d %H:%M}" for row in top_rows.itertuples()]
    figure, axis = plt.subplots(figsize=(14, 6.4))
    colors = [REPORT_COLORS["red"]] * len(top_rows)
    if colors:
        colors[0] = "#a94444"
    bars = axis.barh(
        labels,
        top_rows["anomaly_excess"],
        color=colors,
        alpha=0.9,
        edgecolor=REPORT_COLORS["black"],
        linewidth=0.4,
    )
    apply_subtle_bar_shadow(bars)
    axis.invert_yaxis()
    style_axis(axis, "Top Anomalies")
    axis.set_xlabel("Event Count - Threshold")
    axis.set_ylabel("")
    axis.set_xlim(left=0)
    add_horizontal_bar_labels(axis, bars)
    axis.tick_params(axis="y", labelsize=9)
    axis.grid(True, axis="x")
    axis.grid(False, axis="y")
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

    figure, axis = plt.subplots(figsize=(13.8, 6.2))
    bars = axis.barh(
        labels,
        window_rows["event_count"],
        color=REPORT_COLORS["green"],
        alpha=0.9,
        edgecolor=REPORT_COLORS["black"],
        linewidth=0.4,
    )
    apply_subtle_bar_shadow(bars)
    axis.invert_yaxis()
    style_axis(axis, "Category Hotness")
    axis.set_xlabel("Event Count")
    axis.set_ylabel("Category")
    axis.set_xlim(left=0)
    add_horizontal_bar_labels(axis, bars)
    axis.grid(True, axis="x")
    axis.grid(False, axis="y")
    axis.text(
        0.02,
        0.02,
        f"{peak_row['window_start']:%m-%d %H:%M}",
        transform=axis.transAxes,
        fontsize=9,
        color=REPORT_COLORS["muted"],
    )
    finalize_figure(figure, figures_root / "category_hotness_peak_window.png")


def build_streaming_throughput_figure(progress_df: pd.DataFrame, figures_root: Path) -> None:
    figure, axes = plt.subplots(2, 2, figsize=(15.5, 8.6), sharex=True)
    axes = axes.flatten()
    colors = [REPORT_COLORS["blue"], REPORT_COLORS["orange"], REPORT_COLORS["red"], REPORT_COLORS["green"]]
    for axis, query_name, color in zip(axes, QUERY_ORDER, colors):
        rows = progress_df[progress_df["queryName"] == query_name].sort_values("batchId", kind="stable")
        axis.plot(rows["batchId"], rows["processedRowsPerSecond"], color=color, linewidth=1.85)
        style_axis(axis, QUERY_LABELS[query_name])
        axis.set_xlabel("Batch")
        axis.set_ylabel("Rows/s")
        axis.set_xlim(left=0)
        axis.set_ylim(bottom=0)
        axis.grid(True, axis="y")
        axis.grid(False, axis="x")

    figure.suptitle("Streaming Throughput", fontsize=17, y=1.01, fontweight="semibold")
    finalize_figure(figure, figures_root / "streaming_throughput_small_multiples.png")


def build_streaming_latency_figure(progress_df: pd.DataFrame, figures_root: Path) -> None:
    figure, axes = plt.subplots(2, 2, figsize=(15.5, 8.6), sharex=True)
    axes = axes.flatten()
    colors = [REPORT_COLORS["blue"], REPORT_COLORS["orange"], REPORT_COLORS["red"], REPORT_COLORS["green"]]
    for axis, query_name, color in zip(axes, QUERY_ORDER, colors):
        rows = progress_df[progress_df["queryName"] == query_name].sort_values("batchId", kind="stable")
        axis.plot(rows["batchId"], rows["triggerExecutionMs"], color=color, linewidth=1.85)
        style_axis(axis, QUERY_LABELS[query_name])
        axis.set_xlabel("Batch")
        axis.set_ylabel("ms")
        axis.set_xlim(left=0)
        axis.set_ylim(bottom=0)
        axis.grid(True, axis="y")
        axis.grid(False, axis="x")

    figure.suptitle("Streaming Latency", fontsize=17, y=1.01, fontweight="semibold")
    finalize_figure(figure, figures_root / "streaming_latency_small_multiples.png")


def build_batch_vs_streaming_figure(performance_table: pd.DataFrame, figures_root: Path) -> None:
    positions = np.arange(len(performance_table))
    width = 0.36
    figure, axis = plt.subplots(figsize=(11.8, 5.9))
    streaming_bars = axis.bar(
        positions - width / 2,
        performance_table["avg_processed_rows_per_second"],
        width,
        color=REPORT_COLORS["blue"],
        edgecolor=REPORT_COLORS["black"],
        linewidth=0.45,
        label="Streaming Avg Rows/s",
    )
    batch_bars = axis.bar(
        positions + width / 2,
        performance_table["batch_rows_per_second"],
        width,
        color=REPORT_COLORS["green"],
        edgecolor=REPORT_COLORS["black"],
        linewidth=0.45,
        label="Batch Rows/s",
    )
    apply_subtle_bar_shadow(streaming_bars)
    apply_subtle_bar_shadow(batch_bars)
    axis.set_xticks(positions)
    axis.set_xticklabels(performance_table["query_label"])
    axis.set_ylabel("Rows/s (log)")
    style_axis(axis, "Batch vs Streaming")
    axis.set_yscale("log")
    axis.legend(frameon=False, loc="upper left")
    axis.grid(True, axis="y")
    axis.grid(False, axis="x")
    add_vertical_bar_labels(axis, streaming_bars)
    add_vertical_bar_labels(axis, batch_bars)
    finalize_figure(figure, figures_root / "batch_vs_streaming.png")


def main() -> None:
    args = parse_args()
    if args.figures_root is None:
        args.figures_root = str(PROJECT_ROOT / "results" / "runs" / args.run_name / "figures_report")
    payload = load_inputs(args)
    payload["performance_table"] = prepare_performance_table(payload["performance_summary"], payload["batch_baseline"])

    figures_root = Path(args.figures_root).resolve()
    clear_directory(figures_root)
    set_plot_style()

    build_top_products_figure(payload["top_products"], figures_root)
    build_funnel_figures(payload["funnel_metrics"], figures_root)
    build_anomaly_figure(payload["anomaly_windows"], figures_root)
    build_category_figure(payload["category_hotness"], figures_root)
    build_streaming_throughput_figure(payload["performance_summary"], figures_root)
    build_streaming_latency_figure(payload["performance_summary"], figures_root)
    build_batch_vs_streaming_figure(payload["performance_table"], figures_root)

    print(f"[build_report_figures] figures -> {figures_root}")


if __name__ == "__main__":
    main()

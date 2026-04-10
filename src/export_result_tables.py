#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parent.parent
QUERY_NAMES = [
    "top_products",
    "funnel_metrics",
    "anomaly_windows",
    "category_hotness",
]


def resolve_path(raw_path: str) -> Path:
    path = Path(raw_path)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Export the latest batch snapshots and progress logs to CSV tables."
    )
    parser.add_argument("--output-root", default="data/output")
    parser.add_argument("--progress-log", default="results/progress/all_queries.jsonl")
    parser.add_argument("--tables-root", default="results/tables")
    return parser.parse_args()


def latest_batch_dirs(query_dir: Path) -> list[Path]:
    batch_dirs = [
        path for path in query_dir.glob("batch_id=*")
        if path.is_dir() and path.name.split("=", 1)[1].isdigit()
    ]
    if not batch_dirs:
        raise FileNotFoundError(f"No batch directories found in {query_dir}")
    return sorted(
        batch_dirs,
        key=lambda path: int(path.name.split("=", 1)[1]),
        reverse=True,
    )


def export_latest_snapshot(output_root: Path, tables_root: Path, query_name: str) -> None:
    query_dir = output_root / query_name
    frame = None
    selected_dir = None

    for batch_dir in latest_batch_dirs(query_dir):
        candidate = pd.read_parquet(batch_dir)
        if not candidate.empty:
            frame = candidate
            selected_dir = batch_dir
            break
        if frame is None:
            frame = candidate
            selected_dir = batch_dir

    if frame is None or selected_dir is None:
        raise FileNotFoundError(f"No readable batch directories found in {query_dir}")

    sort_candidates = [
        "window_start",
        "window_end",
        "event",
        "rank",
        "categoryid",
        "itemid",
    ]
    sort_columns = [column for column in sort_candidates if column in frame.columns]
    if sort_columns:
        frame = frame.sort_values(sort_columns, kind="stable")

    output_file = tables_root / f"{query_name}_latest.csv"
    frame.to_csv(output_file, index=False)
    print(f"[export_result_tables] wrote {output_file} from {selected_dir.name}")


def export_progress(progress_log: Path, tables_root: Path) -> None:
    records = []
    with progress_log.open("r", encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            payload = json.loads(line)
            duration_ms = payload.get("durationMs", {})
            records.append(
                {
                    "queryName": payload.get("queryName"),
                    "batchId": payload.get("batchId"),
                    "timestamp": payload.get("timestamp"),
                    "numInputRows": payload.get("numInputRows"),
                    "inputRowsPerSecond": payload.get("inputRowsPerSecond"),
                    "processedRowsPerSecond": payload.get("processedRowsPerSecond"),
                    "triggerExecutionMs": duration_ms.get("triggerExecution"),
                    "addBatchMs": duration_ms.get("addBatch"),
                    "queryPlanningMs": duration_ms.get("queryPlanning"),
                    "walCommitMs": duration_ms.get("walCommit"),
                }
            )

    frame = pd.DataFrame(records)
    if not frame.empty:
        frame = frame.sort_values(["queryName", "batchId"], kind="stable")
    output_file = tables_root / "performance_summary.csv"
    frame.to_csv(output_file, index=False)
    print(f"[export_result_tables] wrote {output_file}")


def main() -> None:
    args = parse_args()
    output_root = resolve_path(args.output_root)
    progress_log = resolve_path(args.progress_log)
    tables_root = resolve_path(args.tables_root)
    tables_root.mkdir(parents=True, exist_ok=True)

    for query_name in QUERY_NAMES:
        export_latest_snapshot(output_root, tables_root, query_name)
    export_progress(progress_log, tables_root)


if __name__ == "__main__":
    main()

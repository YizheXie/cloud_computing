#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent
QUERY_NAMES = ["top_products", "funnel_metrics", "anomaly_windows", "category_hotness"]


def resolve_path(raw_path: str) -> Path:
    path = Path(raw_path)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run a staged or final Retailrocket pipeline without guessing when to stop streaming."
    )
    parser.add_argument("--run-name", default="sample", help="Folder suffix under data/runs and results/runs.")
    parser.add_argument("--batch-size", type=int, default=20000)
    parser.add_argument("--max-rows", type=int, default=None, help="Use a smaller sorted subset for staged runs. Omit for the final full run.")
    parser.add_argument("--interval-seconds", type=float, default=2.0)
    parser.add_argument("--window-duration", default="10 minutes")
    parser.add_argument("--slide-duration", default="5 minutes")
    parser.add_argument("--watermark", default="15 minutes")
    parser.add_argument("--trigger-seconds", type=int, default=5)
    parser.add_argument("--top-n", type=int, default=10)
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument("--max-files-per-trigger", type=int, default=1)
    parser.add_argument("--stable-seconds", type=int, default=20)
    parser.add_argument("--deadline-seconds", type=int, default=3600)
    parser.add_argument("--skip-baseline", action="store_true")
    parser.add_argument("--skip-validation", action="store_true")
    return parser.parse_args()


def clear_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    for child in path.iterdir():
        if child.is_dir():
            shutil.rmtree(child)
        else:
            child.unlink()


def run_command(command: list[str], env: dict[str, str], log_file: Path | None = None) -> subprocess.CompletedProcess:
    print("[run_pipeline] running:", " ".join(command))
    if log_file is None:
        return subprocess.run(command, cwd=PROJECT_ROOT, env=env, check=True)
    log_file.parent.mkdir(parents=True, exist_ok=True)
    with log_file.open("w", encoding="utf-8") as handle:
        return subprocess.run(
            command,
            cwd=PROJECT_ROOT,
            env=env,
            check=True,
            stdout=handle,
            stderr=subprocess.STDOUT,
            text=True,
        )


def launch_streaming(command: list[str], env: dict[str, str], log_file: Path) -> subprocess.Popen:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    handle = log_file.open("w", encoding="utf-8")
    process = subprocess.Popen(
        command,
        cwd=PROJECT_ROOT,
        env=env,
        stdout=handle,
        stderr=subprocess.STDOUT,
        text=True,
    )
    process._log_handle = handle  # type: ignore[attr-defined]
    return process


def stop_streaming(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.send_signal(signal.SIGINT)
        try:
            process.wait(timeout=120)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=30)
    handle = getattr(process, "_log_handle", None)
    if handle is not None:
        handle.close()


def wait_for_stream_completion(progress_log: Path, expected_rows: int, stable_seconds: int, deadline_seconds: int, process: subprocess.Popen) -> None:
    deadline = time.time() + deadline_seconds
    last_size = -1
    stable_since = None

    while time.time() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"streaming process exited early with code {process.returncode}")

        if progress_log.exists():
            sums = defaultdict(int)
            for line in progress_log.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                payload = json.loads(line)
                sums[payload["queryName"]] += payload.get("numInputRows") or 0
            status = {name: sums.get(name, 0) for name in QUERY_NAMES}
            print("[run_pipeline] cumulative rows:", status)
            all_done = all(status[name] >= expected_rows for name in QUERY_NAMES)
            current_size = progress_log.stat().st_size
            if all_done:
                if current_size != last_size:
                    last_size = current_size
                    stable_since = time.time()
                elif stable_since is not None and time.time() - stable_since >= stable_seconds:
                    print("[run_pipeline] stream reached expected rows and is stable")
                    return
            else:
                last_size = current_size
                stable_since = None
        else:
            print("[run_pipeline] waiting for progress log:", progress_log)
        time.sleep(5)

    raise TimeoutError("streaming job did not reach expected rows before the deadline")


def main() -> None:
    args = parse_args()
    if args.max_rows is not None and args.max_rows <= 0:
        raise ValueError("max_rows must be greater than 0 when provided")

    data_run_root = PROJECT_ROOT / "data" / "runs" / args.run_name
    results_run_root = PROJECT_ROOT / "results" / "runs" / args.run_name
    batches_dir = data_run_root / "batches"
    stream_input_dir = data_run_root / "stream_input"
    checkpoints_dir = data_run_root / "checkpoints"
    output_dir = data_run_root / "output"
    manifest_file = data_run_root / "manifest.json"
    progress_log = results_run_root / "progress" / "all_queries.jsonl"
    tables_root = results_run_root / "tables"
    logs_root = results_run_root / "logs"

    clear_directory(batches_dir)
    clear_directory(stream_input_dir)
    clear_directory(checkpoints_dir)
    clear_directory(output_dir)
    clear_directory(progress_log.parent)
    clear_directory(tables_root)
    clear_directory(logs_root)

    env = os.environ.copy()
    env.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    if "JAVA_HOME" not in env:
        env["JAVA_HOME"] = "/usr/lib/jvm/java-17-openjdk-amd64"
    if "PYSPARK_PYTHON" not in env:
        env["PYSPARK_PYTHON"] = sys.executable

    run_command(
        [
            sys.executable,
            "src/prepare_dimensions.py",
        ],
        env=env,
        log_file=logs_root / "prepare_dimensions.log",
    )
    prepare_batches_command = [
        sys.executable,
        "src/prepare_batches.py",
        "--batch-size",
        str(args.batch_size),
        "--output-dir",
        str(batches_dir),
        "--manifest-file",
        str(manifest_file),
    ]
    if args.max_rows is not None:
        prepare_batches_command.extend(["--max-rows", str(args.max_rows)])
    run_command(prepare_batches_command, env=env, log_file=logs_root / "prepare_batches.log")

    manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
    expected_rows = int(manifest["total_rows"])
    print(f"[run_pipeline] expected_rows={expected_rows:,}")

    streaming_command = [
        sys.executable,
        "src/streaming_app.py",
        "--input-dir",
        str(stream_input_dir),
        "--checkpoint-root",
        str(checkpoints_dir),
        "--output-root",
        str(output_dir),
        "--item-category-file",
        "data/raw/retailrocket/item_categories.csv",
        "--category-tree-file",
        "data/raw/retailrocket/category_tree.csv",
        "--window-duration",
        args.window_duration,
        "--slide-duration",
        args.slide_duration,
        "--watermark",
        args.watermark,
        "--trigger-seconds",
        str(args.trigger_seconds),
        "--top-n",
        str(args.top_n),
        "--shuffle-partitions",
        str(args.shuffle_partitions),
        "--max-files-per-trigger",
        str(args.max_files_per_trigger),
        "--progress-log",
        str(progress_log),
    ]
    streaming_process = launch_streaming(streaming_command, env=env, log_file=logs_root / "streaming.log")
    print(f"[run_pipeline] streaming pid={streaming_process.pid}")
    time.sleep(15)

    try:
        run_command(
            [
                sys.executable,
                "src/replay_batches.py",
                "--source-dir",
                str(batches_dir),
                "--target-dir",
                str(stream_input_dir),
                "--interval-seconds",
                str(args.interval_seconds),
            ],
            env=env,
            log_file=logs_root / "replay.log",
        )
        wait_for_stream_completion(
            progress_log=progress_log,
            expected_rows=expected_rows,
            stable_seconds=args.stable_seconds,
            deadline_seconds=args.deadline_seconds,
            process=streaming_process,
        )
    finally:
        stop_streaming(streaming_process)

    run_command(
        [
            sys.executable,
            "src/export_result_tables.py",
            "--output-root",
            str(output_dir),
            "--progress-log",
            str(progress_log),
            "--tables-root",
            str(tables_root),
        ],
        env=env,
        log_file=logs_root / "export.log",
    )

    if not args.skip_baseline:
        baseline_command = [
            sys.executable,
            "src/batch_baseline.py",
            "--events-file",
            "data/raw/retailrocket/events.csv",
            "--item-category-file",
            "data/raw/retailrocket/item_categories.csv",
            "--category-tree-file",
            "data/raw/retailrocket/category_tree.csv",
            "--output-file",
            str(tables_root / "batch_baseline_metrics.csv"),
        ]
        if args.max_rows is not None:
            baseline_command.extend(["--max-rows", str(args.max_rows)])
        run_command(baseline_command, env=env, log_file=logs_root / "batch_baseline.log")

    if not args.skip_validation:
        validation_command = [
            sys.executable,
            "src/validate_results.py",
            "--events-file",
            "data/raw/retailrocket/events.csv",
            "--item-category-file",
            "data/raw/retailrocket/item_categories.csv",
            "--category-tree-file",
            "data/raw/retailrocket/category_tree.csv",
            "--tables-root",
            str(tables_root),
            "--output-file",
            str(tables_root / "validation_report.json"),
        ]
        if args.max_rows is not None:
            validation_command.extend(["--max-rows", str(args.max_rows)])
        run_command(validation_command, env=env, log_file=logs_root / "validate.log")

    print(f"[run_pipeline] completed run '{args.run_name}'")
    print(f"[run_pipeline] tables: {tables_root}")
    print(f"[run_pipeline] logs: {logs_root}")


if __name__ == "__main__":
    main()

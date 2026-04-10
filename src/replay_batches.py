#!/usr/bin/env python3
from __future__ import annotations

import argparse
import shutil
import time
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent


def resolve_path(raw_path: str) -> Path:
    path = Path(raw_path)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Replay prepared batch files into the stream input directory."
    )
    parser.add_argument(
        "--source-dir",
        default="data/batches",
        help="Directory that holds prepared batch CSV files.",
    )
    parser.add_argument(
        "--target-dir",
        default="data/stream_input",
        help="Directory that Structured Streaming watches.",
    )
    parser.add_argument(
        "--interval-seconds",
        type=float,
        default=2.0,
        help="Pause between copies.",
    )
    return parser.parse_args()


def clear_target_directory(target_dir: Path) -> None:
    target_dir.mkdir(parents=True, exist_ok=True)
    for child in target_dir.iterdir():
        if child.is_dir():
            shutil.rmtree(child)
        else:
            child.unlink()


def main() -> None:
    args = parse_args()
    source_dir = resolve_path(args.source_dir)
    target_dir = resolve_path(args.target_dir)

    if args.interval_seconds < 0:
        raise ValueError("interval_seconds must be greater than or equal to 0")

    batch_files = sorted(source_dir.glob("batch_*.csv"))
    if not batch_files:
        raise FileNotFoundError(f"No batch files found in {source_dir}")

    clear_target_directory(target_dir)
    print(f"[replay_batches] cleared {target_dir}")

    for index, batch_file in enumerate(batch_files, start=1):
        destination = target_dir / batch_file.name
        shutil.copy2(batch_file, destination)
        print(
            f"[replay_batches] copied {batch_file.name} "
            f"({index}/{len(batch_files)}) to {destination}"
        )
        if index < len(batch_files):
            time.sleep(args.interval_seconds)

    print(f"[replay_batches] completed replay of {len(batch_files):,} batches")


if __name__ == "__main__":
    main()

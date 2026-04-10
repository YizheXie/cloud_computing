#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parent.parent


def resolve_path(raw_path: str) -> Path:
    path = Path(raw_path)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Sort Retailrocket events by timestamp and split them into batch CSV files."
    )
    parser.add_argument(
        "--input-file",
        default="data/raw/retailrocket/events.csv",
        help="Retailrocket events.csv path.",
    )
    parser.add_argument(
        "--output-dir",
        default="data/batches",
        help="Directory for ordered batch CSV files.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=20000,
        help="Number of rows per batch file.",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=None,
        help="Optional cap on the number of sorted rows to keep for a faster staged run.",
    )
    parser.add_argument(
        "--manifest-file",
        default="data/batches/manifest.json",
        help="Metadata file written after batches are generated.",
    )
    return parser.parse_args()


def clear_existing_batches(output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    for existing_file in output_dir.glob("batch_*.csv"):
        existing_file.unlink()


def main() -> None:
    args = parse_args()
    input_file = resolve_path(args.input_file)
    output_dir = resolve_path(args.output_dir)
    manifest_file = resolve_path(args.manifest_file)

    if args.batch_size <= 0:
        raise ValueError("batch_size must be greater than 0")
    if args.max_rows is not None and args.max_rows <= 0:
        raise ValueError("max_rows must be greater than 0 when provided")

    clear_existing_batches(output_dir)

    dtype_map = {
        "timestamp": "int64",
        "visitorid": "int64",
        "event": "string",
        "itemid": "int64",
        "transactionid": "string",
    }
    print(f"[prepare_batches] reading {input_file}")
    events = pd.read_csv(input_file, dtype=dtype_map, keep_default_na=False)
    print(f"[prepare_batches] loaded {len(events):,} rows")

    events = events.sort_values(by=["timestamp", "visitorid", "itemid", "event"], kind="stable")
    if args.max_rows is not None:
        events = events.iloc[: args.max_rows].copy()
        print(f"[prepare_batches] capped sorted rows at {len(events):,}")
    events = events[["timestamp", "visitorid", "event", "itemid", "transactionid"]]
    total_batches = (len(events) + args.batch_size - 1) // args.batch_size

    for batch_index, start in enumerate(range(0, len(events), args.batch_size), start=1):
        batch = events.iloc[start : start + args.batch_size]
        output_file = output_dir / f"batch_{batch_index:06d}.csv"
        batch.to_csv(output_file, index=False)
        if batch_index == 1 or batch_index == total_batches or batch_index % 25 == 0:
            print(
                f"[prepare_batches] wrote {output_file.name} "
                f"with {len(batch):,} rows ({batch_index}/{total_batches})"
            )

    manifest_payload = {
        "input_file": str(input_file),
        "output_dir": str(output_dir),
        "batch_size": args.batch_size,
        "total_rows": int(len(events)),
        "total_batches": int(total_batches),
        "max_rows": args.max_rows,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    manifest_file.parent.mkdir(parents=True, exist_ok=True)
    manifest_file.write_text(json.dumps(manifest_payload, ensure_ascii=True, indent=2), encoding="utf-8")
    print(f"[prepare_batches] wrote manifest to {manifest_file}")
    print(f"[prepare_batches] completed {total_batches:,} batches in {output_dir}")


if __name__ == "__main__":
    main()

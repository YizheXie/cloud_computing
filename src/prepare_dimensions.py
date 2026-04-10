#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent


def resolve_path(raw_path: str) -> Path:
    path = Path(raw_path)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build the latest item to category lookup from Retailrocket item properties."
    )
    parser.add_argument(
        "--properties-files",
        nargs="+",
        default=[
            "data/raw/retailrocket/item_properties_part1.csv",
            "data/raw/retailrocket/item_properties_part2.csv",
        ],
        help="One or more item_properties CSV files.",
    )
    parser.add_argument(
        "--output-file",
        default="data/raw/retailrocket/item_categories.csv",
        help="Destination CSV file for item to category mappings.",
    )
    return parser.parse_args()


def scan_properties_file(path: Path, latest_categories: dict[int, tuple[int, int]]) -> tuple[int, int]:
    scanned_rows = 0
    matched_rows = 0

    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader)
        timestamp_idx = header.index("timestamp")
        itemid_idx = header.index("itemid")
        property_idx = header.index("property")
        value_idx = header.index("value")

        for row in reader:
            scanned_rows += 1
            if row[property_idx] != "categoryid":
                continue

            try:
                timestamp_value = int(row[timestamp_idx])
                item_id = int(row[itemid_idx])
                category_id = int(row[value_idx])
            except ValueError:
                continue

            previous = latest_categories.get(item_id)
            if previous is None or timestamp_value >= previous[0]:
                latest_categories[item_id] = (timestamp_value, category_id)
            matched_rows += 1

            if scanned_rows % 1_000_000 == 0:
                print(
                    f"[prepare_dimensions] scanned {scanned_rows:,} rows from {path.name}; "
                    f"kept {matched_rows:,} category rows"
                )

    return scanned_rows, matched_rows


def write_output(path: Path, latest_categories: dict[int, tuple[int, int]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["itemid", "categoryid"])
        for item_id in sorted(latest_categories):
            writer.writerow([item_id, latest_categories[item_id][1]])


def main() -> None:
    args = parse_args()
    input_files = [resolve_path(raw_path) for raw_path in args.properties_files]
    output_file = resolve_path(args.output_file)

    latest_categories: dict[int, tuple[int, int]] = {}
    total_rows = 0
    total_category_rows = 0

    for file_path in input_files:
        print(f"[prepare_dimensions] scanning {file_path}")
        scanned_rows, matched_rows = scan_properties_file(file_path, latest_categories)
        total_rows += scanned_rows
        total_category_rows += matched_rows

    write_output(output_file, latest_categories)
    print(
        "[prepare_dimensions] wrote "
        f"{len(latest_categories):,} item-category rows to {output_file}"
    )
    print(
        "[prepare_dimensions] processed "
        f"{total_rows:,} total rows and {total_category_rows:,} category rows"
    )


if __name__ == "__main__":
    main()

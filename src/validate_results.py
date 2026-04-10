#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType


PROJECT_ROOT = Path(__file__).resolve().parent.parent


def resolve_path(raw_path: str) -> Path:
    path = Path(raw_path)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Recompute static results and compare them with exported streaming tables."
    )
    parser.add_argument("--events-file", default="data/raw/retailrocket/events.csv")
    parser.add_argument("--item-category-file", default="data/raw/retailrocket/item_categories.csv")
    parser.add_argument("--category-tree-file", default="data/raw/retailrocket/category_tree.csv")
    parser.add_argument("--tables-root", default="results/tables")
    parser.add_argument("--output-file", default="results/tables/validation_report.json")
    parser.add_argument("--window-duration", default="10 minutes")
    parser.add_argument("--slide-duration", default="5 minutes")
    parser.add_argument("--top-n", type=int, default=10)
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument(
        "--max-rows",
        type=int,
        default=None,
        help="Optional cap on the number of sorted input rows, matching a staged run.",
    )
    return parser.parse_args()


def build_spark_session(shuffle_partitions: int) -> SparkSession:
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("retailrocket-result-validation")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_base_events(spark: SparkSession, events_file: Path, max_rows: int | None):
    schema = StructType(
        [
            StructField("timestamp", LongType(), nullable=False),
            StructField("visitorid", LongType(), nullable=True),
            StructField("event", StringType(), nullable=True),
            StructField("itemid", LongType(), nullable=True),
            StructField("transactionid", StringType(), nullable=True),
        ]
    )
    events = spark.read.option("header", True).schema(schema).csv(str(events_file))
    base_events = (
        events.filter(F.col("event").isin("view", "addtocart", "transaction"))
        .filter(F.col("visitorid").isNotNull())
        .filter(F.col("itemid").isNotNull())
        .withColumn(
            "event_time",
            F.to_timestamp(F.from_unixtime((F.col("timestamp") / F.lit(1000)).cast("double"))),
        )
        .dropna(subset=["event_time"])
    )
    if max_rows is not None:
        base_events = (
            base_events.orderBy("timestamp", "visitorid", "itemid", "event")
            .limit(max_rows)
        )
    return base_events


def normalize_dataframe(frame: pd.DataFrame, timestamp_columns: list[str], integer_columns: list[str], float_columns: list[str]) -> pd.DataFrame:
    normalized = frame.copy()
    for column in timestamp_columns:
        normalized[column] = pd.to_datetime(normalized[column]).dt.strftime("%Y-%m-%d %H:%M:%S")
    for column in integer_columns:
        normalized[column] = normalized[column].fillna(-1).astype("int64")
    for column in float_columns:
        normalized[column] = normalized[column].astype("float64").round(10)
    return normalized


def compare_frames(
    query_name: str,
    expected: pd.DataFrame,
    actual: pd.DataFrame,
    sort_columns: list[str],
    timestamp_columns: list[str],
    integer_columns: list[str],
    float_columns: list[str],
) -> dict:
    expected_norm = normalize_dataframe(expected, timestamp_columns, integer_columns, float_columns)
    actual_norm = normalize_dataframe(actual, timestamp_columns, integer_columns, float_columns)

    expected_norm = expected_norm.sort_values(sort_columns, kind="stable").reset_index(drop=True)
    actual_norm = actual_norm.sort_values(sort_columns, kind="stable").reset_index(drop=True)

    matched = expected_norm.equals(actual_norm)
    report = {
        "query_name": query_name,
        "matched": matched,
        "expected_rows": int(len(expected_norm)),
        "actual_rows": int(len(actual_norm)),
    }

    if not matched:
        expected_head = expected_norm.head(5).to_dict(orient="records")
        actual_head = actual_norm.head(5).to_dict(orient="records")
        report["expected_head"] = expected_head
        report["actual_head"] = actual_head

    return report


def main() -> None:
    args = parse_args()
    events_file = resolve_path(args.events_file)
    item_category_file = resolve_path(args.item_category_file)
    category_tree_file = resolve_path(args.category_tree_file)
    tables_root = resolve_path(args.tables_root)
    output_file = resolve_path(args.output_file)
    output_file.parent.mkdir(parents=True, exist_ok=True)
    if args.max_rows is not None and args.max_rows <= 0:
        raise ValueError("max_rows must be greater than 0 when provided")

    spark = build_spark_session(args.shuffle_partitions)
    base_events = load_base_events(spark, events_file, args.max_rows)
    window_col = F.window(
        F.col("event_time"),
        windowDuration=args.window_duration,
        slideDuration=args.slide_duration,
    ).alias("time_window")

    item_categories = (
        spark.read.option("header", True)
        .csv(str(item_category_file))
        .select(
            F.col("itemid").cast("long").alias("itemid"),
            F.col("categoryid").cast("long").alias("categoryid"),
        )
        .dropna(subset=["itemid", "categoryid"])
    )
    category_tree = (
        spark.read.option("header", True)
        .csv(str(category_tree_file))
        .select(
            F.col("categoryid").cast("long").alias("categoryid"),
            F.col("parentid").cast("long").alias("parentid"),
        )
    )

    top_products_expected = (
        base_events.groupBy(window_col, "event", "itemid")
        .count()
        .select(
            F.col("time_window.start").alias("window_start"),
            F.col("time_window.end").alias("window_end"),
            "event",
            "itemid",
            F.col("count").alias("event_count"),
        )
        .withColumn(
            "rank",
            F.row_number().over(
                Window.partitionBy("window_start", "window_end", "event").orderBy(
                    F.desc("event_count"), F.asc("itemid")
                )
            ),
        )
        .filter(F.col("rank") <= args.top_n)
        .toPandas()
    )
    top_products_expected = top_products_expected[
        ["window_start", "window_end", "event", "itemid", "event_count", "rank"]
    ]
    top_products_actual = pd.read_csv(tables_root / "top_products_latest.csv")[
        ["window_start", "window_end", "event", "itemid", "event_count", "rank"]
    ]

    funnel_expected = (
        base_events.groupBy(window_col)
        .agg(
            F.sum(F.when(F.col("event") == "view", 1).otherwise(0)).alias("view_count"),
            F.sum(F.when(F.col("event") == "addtocart", 1).otherwise(0)).alias("addtocart_count"),
            F.sum(F.when(F.col("event") == "transaction", 1).otherwise(0)).alias("transaction_count"),
        )
        .select(
            F.col("time_window.start").alias("window_start"),
            F.col("time_window.end").alias("window_end"),
            "view_count",
            "addtocart_count",
            "transaction_count",
        )
        .withColumn(
            "addtocart_rate",
            F.when(F.col("view_count") > 0, F.col("addtocart_count") / F.col("view_count")),
        )
        .withColumn(
            "transaction_rate",
            F.when(F.col("view_count") > 0, F.col("transaction_count") / F.col("view_count")),
        )
        .toPandas()
    )
    funnel_expected = funnel_expected[
        [
            "window_start",
            "window_end",
            "view_count",
            "addtocart_count",
            "transaction_count",
            "addtocart_rate",
            "transaction_rate",
        ]
    ]
    funnel_actual = pd.read_csv(tables_root / "funnel_metrics_latest.csv")[
        [
            "window_start",
            "window_end",
            "view_count",
            "addtocart_count",
            "transaction_count",
            "addtocart_rate",
            "transaction_rate",
        ]
    ]

    anomaly_base = (
        base_events.groupBy(window_col, "itemid")
        .agg(F.count("*").alias("event_count"))
        .select(
            F.col("time_window.start").alias("window_start"),
            F.col("time_window.end").alias("window_end"),
            "itemid",
            "event_count",
        )
    )
    anomaly_stats = anomaly_base.groupBy("window_start", "window_end").agg(
        F.avg("event_count").alias("window_mean"),
        F.stddev_pop("event_count").alias("window_stddev"),
    )
    anomaly_expected = (
        anomaly_base.join(anomaly_stats, on=["window_start", "window_end"], how="inner")
        .withColumn(
            "anomaly_threshold",
            F.col("window_mean") + F.lit(3.0) * F.col("window_stddev"),
        )
        .filter(F.col("window_stddev").isNotNull())
        .filter(F.col("window_stddev") > 0)
        .filter(F.col("event_count") > F.col("anomaly_threshold"))
        .toPandas()
    )
    anomaly_expected = anomaly_expected[
        [
            "window_start",
            "window_end",
            "itemid",
            "event_count",
            "window_mean",
            "window_stddev",
            "anomaly_threshold",
        ]
    ]
    anomaly_actual = pd.read_csv(tables_root / "anomaly_windows_latest.csv")[
        [
            "window_start",
            "window_end",
            "itemid",
            "event_count",
            "window_mean",
            "window_stddev",
            "anomaly_threshold",
        ]
    ]

    category_expected = (
        base_events.join(item_categories, on="itemid", how="inner")
        .join(category_tree, on="categoryid", how="left")
        .groupBy(window_col, "categoryid", "parentid")
        .agg(F.count("*").alias("event_count"))
        .select(
            F.col("time_window.start").alias("window_start"),
            F.col("time_window.end").alias("window_end"),
            "categoryid",
            "parentid",
            "event_count",
        )
        .toPandas()
    )
    category_expected = category_expected[
        ["window_start", "window_end", "categoryid", "parentid", "event_count"]
    ]
    category_actual = pd.read_csv(tables_root / "category_hotness_latest.csv")[
        ["window_start", "window_end", "categoryid", "parentid", "event_count"]
    ]

    reports = [
        compare_frames(
            query_name="top_products",
            expected=top_products_expected,
            actual=top_products_actual,
            sort_columns=["window_start", "window_end", "event", "rank", "itemid"],
            timestamp_columns=["window_start", "window_end"],
            integer_columns=["itemid", "event_count", "rank"],
            float_columns=[],
        ),
        compare_frames(
            query_name="funnel_metrics",
            expected=funnel_expected,
            actual=funnel_actual,
            sort_columns=["window_start", "window_end"],
            timestamp_columns=["window_start", "window_end"],
            integer_columns=["view_count", "addtocart_count", "transaction_count"],
            float_columns=["addtocart_rate", "transaction_rate"],
        ),
        compare_frames(
            query_name="anomaly_windows",
            expected=anomaly_expected,
            actual=anomaly_actual,
            sort_columns=["window_start", "window_end", "itemid"],
            timestamp_columns=["window_start", "window_end"],
            integer_columns=["itemid", "event_count"],
            float_columns=["window_mean", "window_stddev", "anomaly_threshold"],
        ),
        compare_frames(
            query_name="category_hotness",
            expected=category_expected,
            actual=category_actual,
            sort_columns=["window_start", "window_end", "categoryid", "parentid"],
            timestamp_columns=["window_start", "window_end"],
            integer_columns=["categoryid", "parentid", "event_count"],
            float_columns=[],
        ),
    ]

    overall_passed = all(report["matched"] for report in reports)
    payload = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "overall_passed": overall_passed,
        "reports": reports,
    }

    with output_file.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)

    spark.stop()

    for report in reports:
        print(
            f"[validate_results] {report['query_name']}: "
            f"matched={report['matched']} expected_rows={report['expected_rows']} "
            f"actual_rows={report['actual_rows']}"
        )

    if not overall_passed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()

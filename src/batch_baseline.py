#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import time
from datetime import datetime, timezone
from pathlib import Path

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
        description="Compute batch baselines for the Retailrocket experiment."
    )
    parser.add_argument("--events-file", default="data/raw/retailrocket/events.csv")
    parser.add_argument("--item-category-file", default="data/raw/retailrocket/item_categories.csv")
    parser.add_argument("--category-tree-file", default="data/raw/retailrocket/category_tree.csv")
    parser.add_argument("--output-file", default="results/tables/batch_baseline_metrics.csv")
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
        .appName("retailrocket-batch-baseline")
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


def timed_count(query_name: str, dataframe) -> tuple[str, float, int]:
    started = time.perf_counter()
    output_rows = dataframe.count()
    duration_seconds = time.perf_counter() - started
    return query_name, duration_seconds, output_rows


def main() -> None:
    args = parse_args()
    events_file = resolve_path(args.events_file)
    item_category_file = resolve_path(args.item_category_file)
    category_tree_file = resolve_path(args.category_tree_file)
    output_file = resolve_path(args.output_file)
    output_file.parent.mkdir(parents=True, exist_ok=True)

    spark = build_spark_session(args.shuffle_partitions)
    if args.max_rows is not None and args.max_rows <= 0:
        raise ValueError("max_rows must be greater than 0 when provided")

    base_events = load_base_events(spark, events_file, args.max_rows)
    input_rows = base_events.count()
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

    top_products = (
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
    )
    funnel_metrics = base_events.groupBy(window_col).agg(
        F.sum(F.when(F.col("event") == "view", 1).otherwise(0)).alias("view_count"),
        F.sum(F.when(F.col("event") == "addtocart", 1).otherwise(0)).alias("addtocart_count"),
        F.sum(F.when(F.col("event") == "transaction", 1).otherwise(0)).alias("transaction_count"),
    )
    anomaly_windows = (
        base_events.groupBy(window_col, "itemid")
        .agg(F.count("*").alias("event_count"))
        .select(
            F.col("time_window.start").alias("window_start"),
            F.col("time_window.end").alias("window_end"),
            "itemid",
            "event_count",
        )
    )
    anomaly_stats = anomaly_windows.groupBy("window_start", "window_end").agg(
        F.avg("event_count").alias("window_mean"),
        F.stddev_pop("event_count").alias("window_stddev"),
    )
    anomaly_windows = (
        anomaly_windows.join(anomaly_stats, on=["window_start", "window_end"], how="inner")
        .withColumn(
            "anomaly_threshold",
            F.col("window_mean") + F.lit(3.0) * F.col("window_stddev"),
        )
        .filter(F.col("window_stddev").isNotNull())
        .filter(F.col("window_stddev") > 0)
        .filter(F.col("event_count") > F.col("anomaly_threshold"))
    )
    category_hotness = (
        base_events.join(item_categories, on="itemid", how="inner")
        .join(category_tree, on="categoryid", how="left")
        .groupBy(window_col, "categoryid", "parentid")
        .agg(F.count("*").alias("event_count"))
    )

    records = []
    generated_at = datetime.now(timezone.utc).isoformat()
    for query_name, dataframe in [
        ("top_products", top_products),
        ("funnel_metrics", funnel_metrics),
        ("anomaly_windows", anomaly_windows),
        ("category_hotness", category_hotness),
    ]:
        query_name, runtime_seconds, output_rows = timed_count(query_name, dataframe)
        records.append(
            {
                "query_name": query_name,
                "input_rows": input_rows,
                "output_rows": output_rows,
                "runtime_seconds": f"{runtime_seconds:.6f}",
                "generated_at_utc": generated_at,
            }
        )
        print(
            f"[batch_baseline] {query_name}: input_rows={input_rows:,}, "
            f"output_rows={output_rows:,}, runtime_seconds={runtime_seconds:.3f}"
        )

    with output_file.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=["query_name", "input_rows", "output_rows", "runtime_seconds", "generated_at_utc"],
        )
        writer.writeheader()
        writer.writerows(records)

    print(f"[batch_baseline] wrote {output_file}")
    spark.stop()


if __name__ == "__main__":
    main()

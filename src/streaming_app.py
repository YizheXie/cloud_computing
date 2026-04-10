#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import threading
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import LongType, StringType, StructField, StructType


PROJECT_ROOT = Path(__file__).resolve().parent.parent
QUERY_NAMES = ["top_products", "funnel_metrics", "anomaly_windows", "category_hotness"]


def resolve_path(raw_path: str) -> Path:
    path = Path(raw_path)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the Retailrocket Structured Streaming experiment."
    )
    parser.add_argument("--input-dir", default="data/stream_input")
    parser.add_argument("--checkpoint-root", default="data/checkpoints")
    parser.add_argument("--output-root", default="data/output")
    parser.add_argument(
        "--item-category-file",
        default="data/raw/retailrocket/item_categories.csv",
    )
    parser.add_argument(
        "--category-tree-file",
        default="data/raw/retailrocket/category_tree.csv",
    )
    parser.add_argument("--window-duration", default="10 minutes")
    parser.add_argument("--slide-duration", default="5 minutes")
    parser.add_argument("--watermark", default="15 minutes")
    parser.add_argument("--trigger-seconds", type=int, default=5)
    parser.add_argument("--top-n", type=int, default=10)
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument("--max-files-per-trigger", type=int, default=1)
    parser.add_argument(
        "--progress-log",
        default="results/progress/all_queries.jsonl",
    )
    return parser.parse_args()


class JsonProgressListener(StreamingQueryListener):
    def __init__(self, log_file: Path) -> None:
        super().__init__()
        self.log_file = log_file
        self.log_file.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()

    def onQueryStarted(self, event) -> None:  # noqa: N802
        return None

    def onQueryProgress(self, event) -> None:  # noqa: N802
        payload = json.loads(event.progress.json)
        progress_record = {
            "queryName": payload.get("name"),
            "batchId": payload.get("batchId"),
            "timestamp": payload.get("timestamp"),
            "numInputRows": payload.get("numInputRows"),
            "inputRowsPerSecond": payload.get("inputRowsPerSecond"),
            "processedRowsPerSecond": payload.get("processedRowsPerSecond"),
            "durationMs": payload.get("durationMs", {}),
        }
        with self.lock:
            with self.log_file.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(progress_record, ensure_ascii=True) + "\n")

    def onQueryTerminated(self, event) -> None:  # noqa: N802
        return None


def build_spark_session(shuffle_partitions: int) -> SparkSession:
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("retailrocket-structured-streaming")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def build_event_stream(
    spark: SparkSession,
    input_dir: Path,
    watermark: str,
    window_duration: str,
    slide_duration: str,
    max_files_per_trigger: int,
) -> tuple[DataFrame, DataFrame]:
    schema = StructType(
        [
            StructField("timestamp", LongType(), nullable=False),
            StructField("visitorid", LongType(), nullable=True),
            StructField("event", StringType(), nullable=True),
            StructField("itemid", LongType(), nullable=True),
            StructField("transactionid", StringType(), nullable=True),
        ]
    )

    raw_events = (
        spark.readStream.option("header", True)
        .option("maxFilesPerTrigger", max_files_per_trigger)
        .schema(schema)
        .csv(str(input_dir))
    )

    base_events = (
        raw_events.filter(F.col("event").isin("view", "addtocart", "transaction"))
        .filter(F.col("visitorid").isNotNull())
        .filter(F.col("itemid").isNotNull())
        .withColumn(
            "event_time",
            F.to_timestamp(F.from_unixtime((F.col("timestamp") / F.lit(1000)).cast("double"))),
        )
        .dropna(subset=["event_time"])
        .withWatermark("event_time", watermark)
    )

    window_col = F.window(
        F.col("event_time"),
        windowDuration=window_duration,
        slideDuration=slide_duration,
    ).alias("time_window")

    return raw_events, base_events, window_col


def write_snapshot(batch_df: DataFrame, batch_id: int, output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    target_dir = output_dir / f"batch_id={batch_id:06d}"
    (
        batch_df.write.mode("overwrite")
        .parquet(str(target_dir))
    )


def top_products_foreach(output_dir: Path, top_n: int):
    def writer(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        ranked = (
            batch_df.select(
                F.col("time_window.start").alias("window_start"),
                F.col("time_window.end").alias("window_end"),
                F.col("event"),
                F.col("itemid"),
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
            .filter(F.col("rank") <= top_n)
            .withColumn("batch_id", F.lit(batch_id))
            .withColumn("exported_at", F.current_timestamp())
            .select(
                "batch_id",
                "window_start",
                "window_end",
                "event",
                "itemid",
                "event_count",
                "rank",
                "exported_at",
            )
        )
        write_snapshot(ranked, batch_id, output_dir)

    return writer


def funnel_foreach(output_dir: Path):
    def writer(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        prepared = (
            batch_df.select(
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
            .withColumn("batch_id", F.lit(batch_id))
            .withColumn("exported_at", F.current_timestamp())
            .select(
                "batch_id",
                "window_start",
                "window_end",
                "view_count",
                "addtocart_count",
                "transaction_count",
                "addtocart_rate",
                "transaction_rate",
                "exported_at",
            )
        )
        write_snapshot(prepared, batch_id, output_dir)

    return writer


def anomaly_foreach(output_dir: Path):
    def writer(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        prepared = batch_df.select(
            F.col("time_window.start").alias("window_start"),
            F.col("time_window.end").alias("window_end"),
            "itemid",
            "event_count",
        )
        stats = prepared.groupBy("window_start", "window_end").agg(
            F.avg("event_count").alias("window_mean"),
            F.stddev_pop("event_count").alias("window_stddev"),
        ).select(
            F.col("window_start").alias("stats_window_start"),
            F.col("window_end").alias("stats_window_end"),
            "window_mean",
            "window_stddev",
        )
        anomalies = (
            prepared.join(
                stats,
                on=(
                    (prepared["window_start"] == stats["stats_window_start"])
                    & (prepared["window_end"] == stats["stats_window_end"])
                ),
                how="inner",
            )
            .withColumn(
                "anomaly_threshold",
                F.col("window_mean") + F.lit(3.0) * F.col("window_stddev"),
            )
            .filter(F.col("window_stddev").isNotNull())
            .filter(F.col("window_stddev") > 0)
            .filter(F.col("event_count") > F.col("anomaly_threshold"))
            .withColumn("batch_id", F.lit(batch_id))
            .withColumn("exported_at", F.current_timestamp())
            .select(
                "batch_id",
                prepared["window_start"].alias("window_start"),
                prepared["window_end"].alias("window_end"),
                "itemid",
                "event_count",
                "window_mean",
                "window_stddev",
                "anomaly_threshold",
                "exported_at",
            )
        )
        write_snapshot(anomalies, batch_id, output_dir)

    return writer


def category_foreach(output_dir: Path):
    def writer(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        prepared = (
            batch_df.select(
                F.col("time_window.start").alias("window_start"),
                F.col("time_window.end").alias("window_end"),
                "categoryid",
                "parentid",
                "event_count",
            )
            .withColumn("batch_id", F.lit(batch_id))
            .withColumn("exported_at", F.current_timestamp())
            .select(
                "batch_id",
                "window_start",
                "window_end",
                "categoryid",
                "parentid",
                "event_count",
                "exported_at",
            )
        )
        write_snapshot(prepared, batch_id, output_dir)

    return writer


def build_queries(
    spark: SparkSession,
    base_events: DataFrame,
    window_col,
    args: argparse.Namespace,
) -> list:
    item_categories = (
        spark.read.option("header", True)
        .csv(str(resolve_path(args.item_category_file)))
        .select(
            F.col("itemid").cast("long").alias("itemid"),
            F.col("categoryid").cast("long").alias("categoryid"),
        )
        .dropna(subset=["itemid", "categoryid"])
    )
    category_tree = (
        spark.read.option("header", True)
        .csv(str(resolve_path(args.category_tree_file)))
        .select(
            F.col("categoryid").cast("long").alias("categoryid"),
            F.col("parentid").cast("long").alias("parentid"),
        )
    )

    output_root = resolve_path(args.output_root)
    checkpoint_root = resolve_path(args.checkpoint_root)
    output_root.mkdir(parents=True, exist_ok=True)
    checkpoint_root.mkdir(parents=True, exist_ok=True)

    top_products_df = (
        base_events.groupBy(window_col, "event", "itemid")
        .count()
    )
    funnel_df = (
        base_events.groupBy(window_col)
        .agg(
            F.sum(F.when(F.col("event") == "view", 1).otherwise(0)).alias("view_count"),
            F.sum(F.when(F.col("event") == "addtocart", 1).otherwise(0)).alias("addtocart_count"),
            F.sum(F.when(F.col("event") == "transaction", 1).otherwise(0)).alias("transaction_count"),
        )
    )
    anomaly_df = (
        base_events.groupBy(window_col, "itemid")
        .agg(F.count("*").alias("event_count"))
    )
    category_df = (
        base_events.join(item_categories, on="itemid", how="inner")
        .join(category_tree, on="categoryid", how="left")
        .groupBy(window_col, "categoryid", "parentid")
        .agg(F.count("*").alias("event_count"))
    )

    trigger_value = f"{args.trigger_seconds} seconds"
    query_specs = [
        (
            "top_products",
            top_products_df,
            top_products_foreach(output_root / "top_products", args.top_n),
        ),
        (
            "funnel_metrics",
            funnel_df,
            funnel_foreach(output_root / "funnel_metrics"),
        ),
        (
            "anomaly_windows",
            anomaly_df,
            anomaly_foreach(output_root / "anomaly_windows"),
        ),
        (
            "category_hotness",
            category_df,
            category_foreach(output_root / "category_hotness"),
        ),
    ]

    queries = []
    for query_name, dataframe, writer in query_specs:
        query = (
            dataframe.writeStream.queryName(query_name)
            .outputMode("complete")
            .foreachBatch(writer)
            .option("checkpointLocation", str(checkpoint_root / query_name))
            .trigger(processingTime=trigger_value)
            .start()
        )
        queries.append(query)
    return queries


def main() -> None:
    args = parse_args()
    spark = build_spark_session(args.shuffle_partitions)

    progress_log = resolve_path(args.progress_log)
    progress_log.parent.mkdir(parents=True, exist_ok=True)
    listener = JsonProgressListener(progress_log)
    spark.streams.addListener(listener)

    _, base_events, window_col = build_event_stream(
        spark=spark,
        input_dir=resolve_path(args.input_dir),
        watermark=args.watermark,
        window_duration=args.window_duration,
        slide_duration=args.slide_duration,
        max_files_per_trigger=args.max_files_per_trigger,
    )

    queries = build_queries(spark, base_events, window_col, args)
    print("[streaming_app] started queries: " + ", ".join(query.name for query in queries))
    print("[streaming_app] press Ctrl+C after replay finishes and the last batches are written")

    try:
        while True:
            inactive_queries = [query for query in queries if not query.isActive]
            if inactive_queries:
                inactive_names = ", ".join(query.name for query in inactive_queries)
                raise RuntimeError(f"query stopped unexpectedly: {inactive_names}")
            time.sleep(1)
    except KeyboardInterrupt:
        print("[streaming_app] stopping queries")
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.streams.removeListener(listener)
        spark.stop()


if __name__ == "__main__":
    main()

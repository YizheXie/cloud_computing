# Retailrocket Spark Structured Streaming 实验说明

## 环境

当前环境以 Ubuntu 项目目录为准：

```text
Project directory: /home/momo/cloudcomputing
Python virtual environment: /home/momo/.venvs/cloudcomputing
Python: 3.12.3
Java: /usr/lib/jvm/java-17-openjdk-amd64
PySpark: 3.5.8
```

每次先执行：

```bash
cd /home/momo/cloudcomputing
source /home/momo/.venvs/cloudcomputing/bin/activate
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PYSPARK_PYTHON=/home/momo/.venvs/cloudcomputing/bin/python
export SPARK_LOCAL_IP=127.0.0.1
```

可选自检：

```bash
python - <<'PY'
from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[*]").appName("check").getOrCreate()
print("Spark version:", spark.version)
print("Row count:", spark.range(10).count())
print("Hadoop version:", spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion())
spark.stop()
PY
```

## 目录说明

```text
cloudcomputing/
  README.md
  tmp/
    pdfs/
      assignment.txt
      assignment_page-1.png
      assignment_page-2.png
      assignment_page-3.png
  data/
    raw/retailrocket/         原始 CSV 和 item_categories.csv
    runs/<run_name>/          分目录运行的数据目录、checkpoint、输出快照
  dashboard_template/         展示页模板
  docs/
    assignment_requirement_check.md
    direction_c_report_draft.md
    presentation_ppt_outline.md
    project_alignment.md
    report_ppt_handoff_summary.md
    spark_streaming_experiment_handoff.md
    spark_streaming_project_plan.md
    visual_asset_review.md
    wsl_environment_handoff.md
  results/
    runs/<run_name>/          结果表、日志、进度、图和展示页
  src/
    prepare_dimensions.py
    prepare_batches.py
    replay_batches.py
    streaming_app.py
    export_result_tables.py
    batch_baseline.py
    validate_results.py
    run_pipeline.py
    build_visual_assets.py
  run_full.sh
```

## 数据位置

原始数据位于：

```text
/home/momo/cloudcomputing/data/raw/retailrocket/
```

当前应有文件：

```text
events.csv
category_tree.csv
item_properties_part1.csv
item_properties_part2.csv
item_categories.csv
```

## 运行方式

### 样本运行

```bash
python src/run_pipeline.py \
  --run-name sample200k_v2 \
  --max-rows 200000 \
  --batch-size 20000 \
  --interval-seconds 1 \
  --trigger-seconds 5 \
  --max-files-per-trigger 1
```

### 全量运行

```bash
bash run_full.sh
```

这条命令会依次完成：

1. 维表生成
2. 事件排序与批次切分
3. 流式处理
4. 结果导出
5. batch baseline
6. 离线校验

全量产物位于：

```text
data/runs/full/
results/runs/full/
```

## 展示页和图表

重新生成图表和展示页：

```bash
python src/build_visual_assets.py --run-name full
```

输出目录：

```text
results/runs/full/figures/
results/runs/full/dashboard/
```

直接打开以下页面即可查看：

```text
results/runs/full/dashboard/index.html
results/runs/full/dashboard/live.html
results/runs/full/dashboard/results.html
```

## 当前正式结果入口

结果表：

```text
results/runs/full/tables/
```

关键文件：

```text
top_products_latest.csv
funnel_metrics_latest.csv
anomaly_windows_latest.csv
category_hotness_latest.csv
performance_summary.csv
batch_baseline_metrics.csv
validation_report.json
```

图表：

```text
results/runs/full/figures/
```

展示页：

```text
results/runs/full/dashboard/
```

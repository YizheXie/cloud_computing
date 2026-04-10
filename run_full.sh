#!/usr/bin/env bash
set -euo pipefail

cd /home/momo/cloudcomputing
source /home/momo/.venvs/cloudcomputing/bin/activate

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PYSPARK_PYTHON=/home/momo/.venvs/cloudcomputing/bin/python
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS="--driver-memory 8g pyspark-shell"

mkdir -p results/logs

python src/run_pipeline.py \
  --run-name full \
  --batch-size 20000 \
  --interval-seconds 2 \
  --trigger-seconds 5 \
  --max-files-per-trigger 1 \
  --deadline-seconds 14400 \
  2>&1 | tee results/logs/full_background.log

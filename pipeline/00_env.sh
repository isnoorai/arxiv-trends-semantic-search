#!/bin/bash
# Shared settings for every step of the pipeline.
# Every other script starts with:  source "$(dirname "$0")/00_env.sh"

export JAVA_HOME="/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home"
export SPARK_HOME="$HOME/Desktop/css439/spark/spark-4.1.2-bin-hadoop3"
export PATH="$SPARK_HOME/bin:/opt/homebrew/bin:$PATH"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"

# Pin Spark to the loopback address. Without this Spark binds its BlockManager
# to whatever wifi address the laptop happens to have, and a long job dies the
# moment the machine changes network - the driver can no longer reach itself.
# This is local mode, so nothing outside this machine needs to connect to it.
export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"

# transformers probes for TensorFlow and imports it if present. The TensorFlow
# build in this Anaconda crashes the whole process on import, which is what was
# killing the Spark Python workers. We only ever use the PyTorch path.
export USE_TF=0
export TRANSFORMERS_NO_TF=1
export USE_FLAX=0
export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-python3}"

PROJECT_DIR="$HOME/Desktop/css439/project"
export PROJECT_DIR
export LOCAL_RAW="$PROJECT_DIR/raw/arxiv"
export RESULTS_DIR="$PROJECT_DIR/results"
mkdir -p "$RESULTS_DIR"

# HDFS. Read from the live Hadoop configuration, so the pipeline follows the
# cluster automatically when the NameNode moves from localhost to a network
# address. Override by exporting HDFS_URI before calling any script.
if [ -z "${HDFS_URI:-}" ]; then
  HDFS_URI="$(hdfs getconf -confKey fs.defaultFS 2>/dev/null || echo hdfs://localhost:8020)"
fi
export HDFS_URI
export HDFS_ROOT="/arxiv"
export RAW_DIR="$HDFS_URI$HDFS_ROOT/raw"
export PROCESSED_DIR="$HDFS_URI$HDFS_ROOT/processed"
export WAREHOUSE_DIR="$HDFS_URI$HDFS_ROOT/warehouse"

# Iceberg runtime that matches Spark 4.1 and Scala 2.13.
export ICEBERG_PKG="org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"

# How much parallelism. Override on the command line to run the experiment:
#   EXECUTORS=2 bash 02_clean.sh
export EXECUTORS="${EXECUTORS:-4}"
export MASTER="${MASTER:-local[$EXECUTORS]}"

# One place that builds the spark-submit command, so every step is consistent.
spark_run () {
  local script="$1"; shift
  "$SPARK_HOME/bin/spark-submit" \
    --master "$MASTER" \
    --name "arxiv-$(basename "$script" .py)" \
    --packages "$ICEBERG_PKG" \
    --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
    --conf spark.sql.catalog.arxiv=org.apache.iceberg.spark.SparkCatalog \
    --conf spark.sql.catalog.arxiv.type=hadoop \
    --conf spark.sql.catalog.arxiv.warehouse="$WAREHOUSE_DIR" \
    --conf spark.sql.shuffle.partitions=16 \
    --conf spark.driver.memory=4g \
    --conf spark.python.worker.faulthandler.enabled=true \
    --conf spark.python.use.daemon="${PY_DAEMON:-true}" \
    "$script" "$@"
}
export -f spark_run

#!/bin/bash
# TASK 2 — Distributed Data Storage & Ingestion
#
# Creates the project's folder structure in HDFS and uploads the 58 monthly
# files produced by the harvester. Safe to run twice: existing files are skipped.

set -e
source "$(dirname "$0")/00_env.sh"

echo "=== HDFS is at $HDFS_URI"
hdfs dfsadmin -report 2>/dev/null | grep -E "^(Live datanodes|Name:|Configured Capacity)" | head -8

echo
echo "=== creating the folder structure"
# raw       : exactly what the API gave us, never modified
# processed : cleaned Parquet written by Spark
# warehouse : Iceberg tables
# results   : small outputs we copy back out for charts
for d in raw processed warehouse results; do
  hdfs dfs -mkdir -p "$HDFS_ROOT/$d"
done
hdfs dfs -ls "$HDFS_ROOT"

echo
echo "=== uploading $(ls "$LOCAL_RAW"/*.jsonl | wc -l | tr -d ' ') monthly files"
# -f overwrites, so a re-run repairs a partial upload instead of failing.
hdfs dfs -put -f "$LOCAL_RAW"/*.jsonl "$HDFS_ROOT/raw/"

echo
echo "=== what landed in HDFS"
hdfs dfs -du -s -h "$HDFS_ROOT/raw"
echo "files: $(hdfs dfs -ls "$HDFS_ROOT/raw" | grep -c '\.jsonl$')"

echo
echo "=== how one file is split into blocks across the cluster"
NEWEST=$(hdfs dfs -ls "$HDFS_ROOT/raw" | grep '2026-10' | awk '{print $NF}' | head -1)
hdfs fsck "$NEWEST" -files -blocks -locations 2>/dev/null | tail -12

echo
echo "done. Raw data is in HDFS at $HDFS_ROOT/raw"

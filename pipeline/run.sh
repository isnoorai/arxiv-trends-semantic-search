#!/bin/bash
# Runs one pipeline step with the right Spark settings.
#   bash run.sh 02_clean.py
#   EXECUTORS=2 bash run.sh 02_clean.py --fraction 0.5
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/00_env.sh"
SCRIPT="$1"; shift
echo "running $SCRIPT   master=$MASTER"
spark_run "$HERE/$SCRIPT" "$@"

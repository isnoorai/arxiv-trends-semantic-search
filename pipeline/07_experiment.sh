#!/bin/bash
# TASK 6 — the reproducible experiment.
#
# Runs the SAME Spark job over 10%, 50% and 100% of the data with 1, 2 and 4
# executor threads, and records how long each of the nine runs takes.
#
# It writes to a scratch path in HDFS, so the real processed data is never
# touched and the experiment can be repeated at any time.
#
#   bash 07_experiment.sh

set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/00_env.sh"

OUT_CSV="$RESULTS_DIR/scaling_experiment.csv"
SCRATCH="hdfs://localhost:8020/arxiv/tmp/experiment"

echo "run,fraction,executors,seconds,records" > "$OUT_CSV"
RUN=0

for FRACTION in 0.1 0.5 1.0; do
  for EXEC in 1 2 4; do
    RUN=$((RUN + 1))
    echo
    echo "=============================================================="
    echo " run $RUN of 9   fraction=$FRACTION   executors=$EXEC"
    echo "=============================================================="

    LOG="$RESULTS_DIR/.exp_${FRACTION}_${EXEC}.log"
    EXECUTORS=$EXEC MASTER="local[$EXEC]" \
      bash "$HERE/run.sh" 02_clean.py --fraction "$FRACTION" --out "$SCRATCH" \
      > "$LOG" 2>&1 || { echo "run failed, see $LOG"; tail -20 "$LOG"; exit 1; }

    SECONDS_TAKEN=$(grep -E "^  seconds" "$LOG" | awk '{print $NF}')
    RECORDS=$(grep -E "^  clean_records" "$LOG" | awk '{print $NF}')
    echo "  -> ${SECONDS_TAKEN}s for ${RECORDS} records"
    echo "$RUN,$FRACTION,$EXEC,$SECONDS_TAKEN,$RECORDS" >> "$OUT_CSV"
  done
done

echo
echo "=============================================================="
column -s, -t "$OUT_CSV"
echo
echo "wrote $OUT_CSV"
hdfs dfs -rm -r -skipTrash "$SCRATCH" > /dev/null 2>&1 || true

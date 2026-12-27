#!/usr/bin/env bash
# Full batch run: put the real events.csv into HDFS (once), run the four MapReduce jobs on YARN in a new
# timestamped run directory, save the console log as evidence, then export and verify the results.
#
# Usage: scripts/run_pipeline.sh            (normal run)
#        SKIP_VERIFY=1 scripts/run_pipeline.sh
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd "$PROJECT_DIR"
mkdir -p "$EVIDENCE_DIR"

EXPECTED_SHA256="3745aa83238b1e6d44d8fda209807899f420084398f94ddf745f3cbcfecbf9e7"  # see data/DATASET_SOURCE.md

# ---- 1. Pre-flight checks --------------------------------------------------------------------------------
if [ ! -f "$RAW_CSV" ]; then
    echo "ERROR: $RAW_CSV not found. Download events.csv as described in data/DATASET_SOURCE.md." >&2
    exit 2
fi
if ! port_open 9000 || ! port_open 8088; then
    echo "ERROR: HDFS (localhost:9000) or YARN (localhost:8088) is not running. Run scripts/start_hadoop.sh first." >&2
    exit 3
fi
if [ ! -f "$JAR" ]; then
    echo "ERROR: $JAR not found. Run scripts/build.sh first." >&2
    exit 2
fi
ACTUAL_SHA256="$(shasum -a 256 "$RAW_CSV" | awk '{print $1}')"
if [ "$ACTUAL_SHA256" != "$EXPECTED_SHA256" ]; then
    echo "WARNING: events.csv SHA-256 is $ACTUAL_SHA256, not the recorded $EXPECTED_SHA256." >&2
    echo "         Update data/DATASET_SOURCE.md if you intentionally use a different official version." >&2
fi

# ---- 2. HDFS input (uploaded once; a second run re-uses it) ----------------------------------------------
HDFS_FILE="$HDFS_INPUT/events.csv"
show hdfs dfs -mkdir -p "$HDFS_INPUT" "$HDFS_RUNS"
LOCAL_SIZE="$(stat -f %z "$RAW_CSV" 2>/dev/null || stat -c %s "$RAW_CSV")"
if hdfs dfs -test -e "$HDFS_FILE"; then
    HDFS_SIZE="$(hdfs dfs -stat %b "$HDFS_FILE")"
    if [ "$HDFS_SIZE" != "$LOCAL_SIZE" ]; then
        echo "ERROR: $HDFS_FILE exists but has $HDFS_SIZE bytes, local file has $LOCAL_SIZE. Not overwriting." >&2
        exit 5
    fi
    echo "HDFS input already present ($HDFS_SIZE bytes): $HDFS_FILE"
else
    # 32 MB blocks: the 90 MB file is stored as 3 HDFS blocks, so YARN runs 3 map tasks in parallel.
    show hdfs dfs -D dfs.blocksize=32m -put "$RAW_CSV" "$HDFS_FILE"
fi
show hdfs dfs -ls -h "$HDFS_INPUT"

# ---- 3. Run the four jobs on YARN ------------------------------------------------------------------------
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)"
RUN_DIR="$HDFS_RUNS/$RUN_ID"
LOG="$EVIDENCE_DIR/pipeline_run_$RUN_ID.log"
echo "Run directory: $RUN_DIR   Log: $LOG"
set +e
show hadoop jar "$JAR" clickstream.PipelineDriver "$HDFS_FILE" "$RUN_DIR" 2>&1 | tee "$LOG"
STATUS="${PIPESTATUS[0]}"
set -e
if [ "$STATUS" != "0" ]; then
    echo "ERROR: pipeline failed with exit code $STATUS (see $LOG). Earlier runs and exports were left untouched." >&2
    exit "$STATUS"
fi

{
    echo "\$ hdfs dfs -ls -R $RUN_DIR"
    hdfs dfs -ls -R "$RUN_DIR"
    echo
    echo "\$ yarn application -list -appStates FINISHED"
    yarn application -list -appStates FINISHED 2>/dev/null | grep -E 'Application-Id|INT312' || true
} 2>&1 | tee "$EVIDENCE_DIR/pipeline_outputs_$RUN_ID.txt"

# ---- 4. Export reducer outputs to small local CSVs and verify them ---------------------------------------
show python3 scripts/export_results.py --run-dir "$RUN_DIR"
if [ "${SKIP_VERIFY:-0}" != "1" ]; then
    show python3 scripts/verify_results.py
fi
echo "Done. Run id: $RUN_ID"

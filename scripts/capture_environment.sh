#!/usr/bin/env bash
# Save the real environment / cluster status as a text evidence file (read-only commands only).
set -uo pipefail
source "$(dirname "$0")/env.sh"
mkdir -p "$EVIDENCE_DIR"
OUT="$EVIDENCE_DIR/environment_$(date -u +%Y%m%dT%H%M%SZ).txt"
{
    echo "# Captured $(date '+%Y-%m-%d %H:%M:%S %Z') on $(uname -sm), macOS $(sw_vers -productVersion 2>/dev/null)"
    for cmd in "java -version" "javac -version" "hadoop version" "jps" "hdfs dfsadmin -report" \
               "yarn node -list -all" "hdfs dfs -ls -R $HDFS_INPUT" \
               "hdfs fsck $HDFS_INPUT/events.csv -files -blocks -locations" "python3 --version"; do
        echo
        echo "\$ $cmd"
        $cmd 2>&1
    done
    echo
    echo "\$ echo \$HADOOP_CONF_DIR \$JAVA_HOME"
    echo "$HADOOP_CONF_DIR $JAVA_HOME"
} > "$OUT"
echo "Saved $OUT"

#!/usr/bin/env bash
# Sourced by every script. Points Hadoop at this project's conf/ directory and defines shared names.
# The Homebrew installation's own etc/hadoop directory is never modified.

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export HADOOP_CONF_DIR="$PROJECT_DIR/conf"

# Hadoop needs JDK 17 (taken from conf/hadoop-env.sh). The default 'java' on this laptop is JDK 26.
export JAVA_HOME="$(sed -n 's/^export JAVA_HOME=//p' "$HADOOP_CONF_DIR/hadoop-env.sh")"
export PATH="$JAVA_HOME/bin:$PATH"

if ! command -v hadoop >/dev/null 2>&1; then
    echo "ERROR: 'hadoop' is not on PATH. Install Apache Hadoop first (see README.md)." >&2
    exit 4
fi

JAR="$PROJECT_DIR/build/clickstream-pipeline.jar"
RAW_CSV="$PROJECT_DIR/data/raw/events.csv"
HDFS_BASE="${HDFS_BASE:-/user/$(whoami)/int312-clickstream}"   # every HDFS path this project touches lives here
HDFS_INPUT="$HDFS_BASE/input"
HDFS_RUNS="$HDFS_BASE/runs"
EVIDENCE_DIR="$PROJECT_DIR/evidence/execution"

# Print a command (so it can be typed by hand during the viva), then run it.
show() {
    printf '\n$' >&2
    printf ' %q' "$@" >&2
    printf '\n' >&2
    "$@"
}

# True if something accepts TCP connections on localhost:$1 (bash built-in /dev/tcp, no extra tools).
port_open() {
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null
}

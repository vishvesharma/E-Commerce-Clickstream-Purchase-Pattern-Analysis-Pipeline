#!/usr/bin/env bash
# Start the shared single-node Hadoop daemons (HDFS + YARN + JobHistory) if they are not already running.
# Safe to re-run: it never formats the NameNode and never stops anything.
set -euo pipefail
source "$(dirname "$0")/env.sh"

if [ ! -d "$HOME/hadoop-data/hdfs/namenode/current" ]; then
    echo "ERROR: no existing NameNode metadata in ~/hadoop-data/hdfs/namenode." >&2
    echo "This script never formats HDFS. Format manually only on a fresh machine (see README.md)." >&2
    exit 3
fi

if port_open 9000; then
    echo "HDFS NameNode already running on localhost:9000"
else
    show hdfs --daemon start namenode
fi
if port_open 9866; then
    echo "HDFS DataNode already running"
else
    show hdfs --daemon start datanode
fi
if port_open 8088; then
    echo "YARN ResourceManager already running on localhost:8088"
else
    show yarn --daemon start resourcemanager
fi
if port_open 8042; then
    echo "YARN NodeManager already running"
else
    show yarn --daemon start nodemanager
fi
if port_open 19888; then
    echo "MapReduce JobHistoryServer already running on localhost:19888"
else
    show mapred --daemon start historyserver
fi

echo "Waiting for HDFS to leave safe mode..."
show hdfs dfsadmin -safemode wait
show jps

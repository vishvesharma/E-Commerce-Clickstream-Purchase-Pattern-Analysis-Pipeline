# Project-local Hadoop environment (used via HADOOP_CONF_DIR=conf, see scripts/env.sh).
# Only JAVA_HOME and the PID directory are set here; the Hadoop installation itself is untouched.
export LANG=en_US.UTF-8
export HADOOP_OS_TYPE=${HADOOP_OS_TYPE:-$(uname -s)}

# Hadoop 3.5.0 runs on JDK 17. The system default java on this laptop is JDK 26, which Hadoop does not support.
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home

# Shared PID directory of the single pseudo-distributed cluster used by all INT312 work on this laptop.
export HADOOP_PID_DIR="$HOME/hadoop-data/pids"

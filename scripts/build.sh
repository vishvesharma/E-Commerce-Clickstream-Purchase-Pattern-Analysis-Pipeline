#!/usr/bin/env bash
# Compile the Java MapReduce code against the installed Hadoop jars, package it, and run the logic self-test.
# Uses only javac and jar from JDK 17 plus "hadoop classpath" (no Maven/Gradle download needed).
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd "$PROJECT_DIR"
mkdir -p "$EVIDENCE_DIR"
exec > >(tee "$EVIDENCE_DIR/build.log") 2>&1   # keep a copy of this build's output as evidence

CP="$(hadoop classpath)"
rm -rf build/classes build/test-classes          # build/ is a generated folder inside this project only
mkdir -p build/classes build/test-classes

show javac --release 17 -Xlint:unchecked -cp "$CP" -d build/classes src/main/java/clickstream/*.java
show jar --create --file "$JAR" -C build/classes .

show javac --release 17 -cp "$CP:build/classes" -d build/test-classes src/test/java/clickstream/*.java
show java -cp "build/classes:build/test-classes:$CP" clickstream.LogicSelfTest

echo
ls -l "$JAR"
jar --list --file "$JAR"

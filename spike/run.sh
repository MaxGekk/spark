#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# run.sh levels  src/Levels.java: four arms, four code widths, two row counts, two vector sizes,
#                three starts of each; results/levels.txt is its output.
# run.sh hard    src/Hard.java: nulls and runs at width 13, five arms, two vector sizes, three
#                starts of each; results/hard.txt is its output.
# run.sh codec   src/codec.py: what Snappy, Zstandard and LZ4 cost to decompress a row;
#                results/codec.txt is its output.
# run.sh snappy  src/pages.py writes pages, then src/Snap.java (a Java Snappy decoder against the
#                native one; results/snappy.txt) and src/Warm.java (its warm-up;
#                results/snappy-warm.txt).
#
# Variables:
#   JAVA_HOME   a JDK 25, for levels, hard and snappy.
#   SNAPPY_JAR  the snappy-java jar, for snappy.
#   PYTHON      a Python with numpy and pyarrow, for codec and snappy; python3 if not set.
#   CORES       the cores to pin to, one JVM to a core, at most 3 used. Each experiment has the
#               cores of the committed results as its default.
# The script fails when a run fails, a program's own check among the causes.
set -u -o pipefail
D=$(cd "$(dirname "$0")" && pwd)
PYTHON=${PYTHON:-python3}
T=$(mktemp -d)
trap 'rm -rf "$T"' EXIT

fail() {
  echo "FAILED: $*" >&2
  exit 1
}

# Takes the experiment's default cores; CORES overrides them.
cores() {
  read -r -a CPU <<< "${CORES:-$1}"
  CPU=("${CPU[@]:0:3}")
}

header() {
  echo "# $(date -u +%FT%TZ)"
  echo "# $(lscpu | sed -n 's/^Model name: *//p')"
  echo "# load: $(cat /proc/loadavg)"
}

# Compiles the given sources into $T/classes and finds the JVM.
build() {
  : "${JAVA_HOME:?set JAVA_HOME to a JDK 25}"
  java=$JAVA_HOME/bin/java
  "$java" -version 2>&1 | sed 's/^/# /'
  "$JAVA_HOME/bin/javac" --add-modules jdk.incubator.vector -cp "${SNAPPY_JAR:-.}" \
    -d "$T/classes" "$@" || fail "javac"
}

# Jobs run in groups, one a core. Each writes to its own file, printed in the order they were
# added, so lines of different JVMs cannot mix.
PIDS=()
OUTS=()
N=0
start() {
  local out=$T/job$N
  N=$((N + 1))
  "$@" > "$out" 2>&1 &
  PIDS+=($!)
  OUTS+=("$out")
  if [ ${#PIDS[@]} -eq ${#CPU[@]} ]; then
    drain
  fi
}
drain() {
  local i
  for i in "${!PIDS[@]}"; do
    wait "${PIDS[$i]}" || { cat "${OUTS[$i]}" >&2; fail "job ${OUTS[$i]##*/}"; }
    cat "${OUTS[$i]}"
  done
  PIDS=()
  OUTS=()
}

# The JVM's warnings about the incubator module are dropped.
jvm() {
  local core=$1
  shift
  taskset -c "$core" "$java" "$@" 2>&1 | grep -v WARN
}

# A line of Levels starts with the vector size that the flags ask for.
levels_job() {
  local tag=$1
  shift
  jvm "$@" | sed "s/^/$tag /"
}

# Of the compiler's log only the decoder's lines are kept. A line of the log can cut the summary
# in two, so the summary's end is kept too.
warm_job() {
  jvm "$@" | grep -E 'ms by pass|Warm::decode|^[0-9.]+ min '
}

AVX2="-XX:UseAVX=2 -XX:MaxVectorSize=32"
MOD="--add-modules jdk.incubator.vector"

case "${1:-}" in
  levels)
    header
    build "$D/src/Levels.java"
    cores "2 3"
    for _ in 1 2 3; do
      for v in 512 256; do
        flags=""
        [ $v = 256 ] && flags=$AVX2
        for w in 3 8 13 17; do
          for arm in base L1 L2 L3; do
            for r in "65536 600" "4194304 120"; do
              read -r rows rounds <<< "$r"
              # shellcheck disable=SC2086
              start levels_job $v "${CPU[${#PIDS[@]}]}" $flags $MOD -cp "$T/classes" \
                Levels "$rows" $w $arm 0.05 "$rounds"
            done
          done
        done
      done
    done
    drain
    ;;
  hard)
    header
    build "$D/src/Hard.java"
    cores "1 2 3"
    for _ in 1 2 3; do
      for flags in "" "$AVX2"; do
        for shape in packed nulls10 nulls50 runs4 runs20 runs500; do
          for arm in L1 L2 BIT L3 L3x; do
            # shellcheck disable=SC2086
            start jvm "${CPU[${#PIDS[@]}]}" $flags $MOD -cp "$T/classes" \
              Hard $shape $arm 13 16 4000
          done
        done
      done
    done
    drain
    ;;
  codec)
    header
    cores "5"
    taskset -c "${CPU[0]}" nice -n 5 "$PYTHON" -I "$D/src/codec.py" || fail "codec.py"
    ;;
  snappy)
    : "${SNAPPY_JAR:?set SNAPPY_JAR to the snappy-java jar}"
    header
    build "$D/src/Snap.java" "$D/src/Warm.java"
    cores "5 6 7"
    mkdir "$T/pages"
    "$PYTHON" -I "$D/src/pages.py" "$T/pages" || fail "pages.py"
    # shellcheck disable=SC2206
    run=($MOD --enable-native-access=ALL-UNNAMED)
    echo "# Snap"
    for column in codes13even codes13skewed doublecents longsorted text; do
      # shellcheck disable=SC2068
      start jvm "${CPU[${#PIDS[@]}]}" ${run[@]} -cp "$T/classes:$SNAPPY_JAR" \
        Snap "$T/pages" $column 600
    done
    drain
    echo "# Warm"
    for column in codes13skewed doublecents text; do
      # shellcheck disable=SC2068
      start warm_job "${CPU[${#PIDS[@]}]}" ${run[@]} -XX:+PrintCompilation \
        -cp "$T/classes:$SNAPPY_JAR" Warm "$T/pages" $column 1500
    done
    drain
    ;;
  *)
    echo "usage: run.sh levels|hard|codec|snappy" >&2
    exit 2
    ;;
esac

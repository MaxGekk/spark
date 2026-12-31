#!/usr/bin/env python3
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
"""Runs VarkaRowHandoverProbe (a scratch of row 680) in the JVMs its questions need."""

import subprocess
import sys
from pathlib import Path

import varka_never_slower_ci as ci

CLASS = "org.apache.spark.sql.execution.benchmark.VarkaRowHandoverProbe"
ROW, NODE = "spark: row path", "varka: row node"
BLOCK, COLUMNS = "varka: columns, rows by the block", "varka: columns"
ARROW_FREE = ["-Darrow.enable_unsafe_memory_access=true", "-Darrow.enable_null_check_for_get=false"]


def probe(name, build, out, options=(), **properties):
    tmp = out / "tmp"
    tmp.mkdir(parents=True, exist_ok=True)
    (tmp / "log4j2.properties").write_text(ci.LOGGING)
    command = ci.java(build, 256, {}, tmp)
    given = [f"-Dvarka.rowProbe.{k}={v}" for k, v in properties.items()]
    command = command[:-3] + [*given, *options] + command[-3:-1] + [CLASS]
    problem = ci.launch(command, out / f"{name}.txt", out / f"{name}.err")
    print(f"== {name}: {problem or 'ended well'}", flush=True)
    lines = (out / f"{name}.txt").read_text().splitlines()
    print(
        "\n".join(
            x for x in lines if x.split("\t")[0] in ("jvm", "arrow", "arm", "check", "settle")
        )
    )
    if problem:
        print("\n".join((out / f"{name}.err").read_text().splitlines()[-60:]), flush=True)
    return problem is None


def profile(name, arm, build, out):
    file = (out / f"{name}.jfr").resolve()
    good = probe(
        name,
        build,
        out,
        [
            "-XX:+UnlockDiagnosticVMOptions",
            "-XX:+DebugNonSafepoints",
            f"-XX:StartFlightRecording=filename={file},settings=profile",
        ],
        arms=arm,
        tables="m10k",
        expressions="date_add(d, 3)",
        rounds="1200",
    )
    for view in ("hot-methods", "allocation-by-class", "gc"):
        with open(out / f"{name}-{view}.txt", "w") as f:
            subprocess.run(
                ["jfr", "view", "--width", "180", "--truncate", "beginning", view, file],
                stdout=f,
                stderr=f,
            )
    with open(out / f"{name}-stacks.txt", "w") as f:
        subprocess.run(
            ["jfr", "print", "--stack-depth", "12", "--events", "jdk.ExecutionSample", file],
            stdout=f,
            stderr=f,
        )
    return good


def main():
    build, out = Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve()
    arms = [ROW, NODE, "varka: columns, rows one at a time", BLOCK]
    folded = ["spark: max", "varka: max", "varka: max, generated rows"]
    folded += ["varka: max, rows by the block"]
    long = {"tables": "m10k", "rounds": "1200"}
    shapes = "date_add(d, 3);CAST(l AS TIMESTAMP);coalesce(d9, d9s4)"
    good = probe("long-count", build, out, arms=";".join(arms), expressions=shapes, **long)
    good = good and probe("long-max", build, out, arms=";".join(folded), expressions=shapes, **long)
    for k, arm in enumerate(arms if good else []):
        good &= probe(f"long-alone-{k}", build, out, arms=arm, expressions="date_add(d, 3)", **long)
    sys.exit(0 if good else 1)


if __name__ == "__main__":
    main()

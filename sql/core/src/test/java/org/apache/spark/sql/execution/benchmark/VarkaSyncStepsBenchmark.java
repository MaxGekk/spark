/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.execution.benchmark;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.VarkaBenchmark;

/**
 * A probe for VARKA-809, not to be merged: is the time that the sync added to a query fixed, or
 * does it grow with the rows? "Per Row" of the first sections is nanoseconds a query.
 */
public class VarkaSyncStepsBenchmark extends VarkaSqlBenchmarkBase {

  private static final int[] SIZES = {1_000};

  private static void cacheDates(SparkSession session) {
    for (int rows : SIZES) {
      String view = "dates_" + rows;
      session.sql("""
          select case when id % 31 = 0 then null
                 else date_add(date'2020-01-01', cast(id as int) % 1460) end as d,
                 cast(id as int) as i
          from range(0, """ + rows + ")").createOrReplaceTempView(view);
      session.catalog().cacheTable(view);
      session.sql("select count(*) from " + view).collect();
    }
  }

  private interface Step {
    void run(SparkSession session, String query);
  }

  private void perQuery(SparkSession baseline, SparkSession varka, String name, int queries,
      String query, Step step) {
    section(name, () -> {
      VarkaBenchmark benchmark = benchmark(name, queries).timed().build();
      benchmark.addCase("baseline (Janino)", i -> repeat(queries, baseline, query, step));
      benchmark.addCase("varka (SIMD)", i -> repeat(queries, varka, query, step));
      runCases(benchmark);
    });
  }

  private static void repeat(int queries, SparkSession session, String query, Step step) {
    for (int q = 0; q < queries; q++) {
      step.run(session, query);
    }
  }

  @Override
  public void runBenchmarkSuite(String[] mainArgs) {
    stopLeftoverSessions();
    SparkSession baseline = VarkaArrowSessions.createSession(
        "VarkaSyncSteps-baseline", false, false, "local[1]");
    clearSessions();
    SparkSession varka = VarkaArrowSessions.createSession(
        "VarkaSyncSteps-varka", true, false, "local[1]");
    clearSessions();
    try {
      cacheDates(baseline);
      cacheDates(varka);
      String tiny = "select date_add(d, 3) from dates_1000";
      for (int q = 0; q < 1_500; q++) {
        noop(baseline.sql(tiny));
        noop(varka.sql(tiny));
      }
      var jsc = org.apache.spark.api.java.JavaSparkContext.fromSparkContext(
          baseline.sparkContext());
      var numbers = jsc.parallelize(java.util.List.of(1, 2, 3), 1);
      perQuery(baseline, varka, "a bare job", 100, tiny, (s, q) -> numbers.count());
      perQuery(baseline, varka, "a broadcast", 100, tiny,
          (s, q) -> jsc.broadcast(new int[1000]).destroy());
      perQuery(baseline, varka, "a job over the cached batch", 100, tiny,
          (s, q) -> s.table("dates_1000").queryExecution().toRdd().count());
      var ready = java.util.Map.of(baseline, baseline.sql(tiny).queryExecution().toRdd(),
          varka, varka.sql(tiny).queryExecution().toRdd());
      perQuery(baseline, varka, "a planned query", 100, tiny, (s, q) -> ready.get(s).count());
      perQuery(baseline, varka, "a query, counted", 100, tiny,
          (s, q) -> s.sql(q).queryExecution().toRdd().count());
      perQuery(baseline, varka, "a query, written", 100, tiny, (s, q) -> noop(s.sql(q)));
      profile("bare", 3_000, () -> numbers.count());
      profile("noop", 2_000, () -> noop(varka.sql(tiny)));
    } finally {
      baseline.stop();
      varka.stop();
    }
  }

  private static java.util.Map<String, Long> cpu() {
    var threads = java.lang.management.ManagementFactory.getThreadMXBean();
    var out = new java.util.TreeMap<String, Long>();
    for (long id : threads.getAllThreadIds()) {
      var info = threads.getThreadInfo(id);
      long time = threads.getThreadCpuTime(id);
      if (info != null && time > 0) {
        out.merge(info.getThreadName().replaceAll("[0-9]+", "N"), time, Long::sum);
      }
    }
    return out;
  }

  private static void top(String what, java.util.Map<String, Integer> counts, int n, int all) {
    counts.entrySet().stream()
        .sorted(java.util.Map.Entry.<String, Integer>comparingByValue().reversed()).limit(n)
        .forEach(e -> System.out.printf("PROFILE %s %6.2f%% %s%n",
            what, 100.0 * e.getValue() / all, e.getKey()));
  }

  /** Wall, CPU a thread, compile and GC time a run, and where the samples are. */
  private static void profile(String name, int runs, Runnable body) {
    for (int i = 0; i < runs / 2; i++) {
      body.run();
    }
    var os = (com.sun.management.OperatingSystemMXBean)
        java.lang.management.ManagementFactory.getOperatingSystemMXBean();
    var jit = java.lang.management.ManagementFactory.getCompilationMXBean();
    try (var recording = new jdk.jfr.Recording()) {
      recording.enable("jdk.ExecutionSample").withPeriod(java.time.Duration.ofMillis(10));
      recording.enable("jdk.NativeMethodSample").withPeriod(java.time.Duration.ofMillis(10));
      recording.start();
      var before = cpu();
      long processBefore = os.getProcessCpuTime();
      long jitBefore = jit.getTotalCompilationTime();
      long wall = System.nanoTime();
      for (int i = 0; i < runs; i++) {
        body.run();
      }
      wall = System.nanoTime() - wall;
      long process = os.getProcessCpuTime() - processBefore;
      long compiled = jit.getTotalCompilationTime() - jitBefore;
      var after = cpu();
      recording.stop();
      System.out.printf("PROFILE %s wall %.0f us, process CPU %.0f us, compiler %.0f us a run%n",
          name, wall / 1e3 / runs, process / 1e3 / runs, compiled * 1e3 / runs);
      after.forEach((thread, time) -> {
        double us = (time - before.getOrDefault(thread, 0L)) / 1e3 / runs;
        if (us >= 5) {
          System.out.printf("PROFILE %s cpu %8.0f us %s%n", name, us, thread);
        }
      });
      var file = java.nio.file.Files.createTempFile("steps", ".jfr");
      recording.dump(file);
      var leaf = new java.util.HashMap<String, Integer>();
      var within = new java.util.HashMap<String, Integer>();
      int all = 0;
      for (var event : jdk.jfr.consumer.RecordingFile.readAllEvents(file)) {
        if (!event.getEventType().getName().equals("jdk.ExecutionSample")
            || event.getStackTrace() == null) {
          continue;
        }
        all++;
        var seen = new java.util.HashSet<String>();
        boolean first = true;
        for (var frame : event.getStackTrace().getFrames()) {
          String m = frame.getMethod().getType().getName() + "." + frame.getMethod().getName();
          if (first) {
            leaf.merge(m, 1, Integer::sum);
            first = false;
          }
          if (m.startsWith("org.apache.spark") && seen.add(m)) {
            within.merge(m, 1, Integer::sum);
          }
        }
      }
      System.out.println("PROFILE " + name + " samples " + all);
      top(name + " leaf", leaf, 40, Math.max(all, 1));
      top(name + " within", within, 150, Math.max(all, 1));
      java.nio.file.Files.delete(file);
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }
}

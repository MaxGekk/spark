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

import java.lang.management.ManagementFactory;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import com.sun.management.HotSpotDiagnosticMXBean;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.VarkaBenchmark;
import org.apache.spark.sql.catalyst.expressions.codegen.PartialVarkaProjection;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.VarkaColumnarToRowExec;
import org.apache.spark.sql.execution.VarkaProjectExec;
import org.apache.spark.storage.RDDInfo;

/**
 * SCRATCH, not to be merged: what the check of an overflowing day costs {@code date_add} and
 * {@code date_sub} (VARKA-874). It is timed on two trees, one with the check and one without.
 *
 * <p>Twenty million rows, so that the kernel and not the query's fixed cost is most of the time
 * (VARKA-812 section 9), written to {@code noop}, so that no row is handed over. Before a table is
 * timed every query has run on a small table and on the large one, since the first section of a
 * class otherwise times code that is not compiled yet. The first section is a control that holds
 * no shift of a day. Each section's first line is the compiled tree, which says whether the
 * check is in it: a {@code guardedRange}, or a {@code FAIL} sum.
 */
public class VarkaDayGuardBenchmark extends VarkaSqlBenchmarkBase {

  private static final int ONE_BATCH = 1_000;
  private static final int NUM_ROWS = 20_000_000;

  /** Runs of each query on each session over the small table, and over the large one. */
  private static final int SMALL_WARM_UPS = 300;
  private static final int LARGE_WARM_UPS = 20;

  private static final List<String> EXPRESSIONS = List.of(
      "dayofweek(d)",
      "date_add(d, 3)",
      "date_sub(d, 5)",
      "date_add(d, i)",
      "year(date_add(d, i))");

  private static String query(String expression, int rows) {
    return "SELECT " + expression + " AS a FROM varka_days_" + rows;
  }

  /**
   * {@code VarkaThroughputBenchmark}'s dates and offsets. The offset stays under two million as
   * there: a calendar field declines a day past about eleven million.
   */
  private static void cacheDays(SparkSession session, int rows) {
    String view = "varka_days_" + rows;
    session.sql("""
        select case when id %% 31 = 0 then null
               else date_add(date'2020-01-01', cast(id as int) %% 1460) end as d,
               cast(id %% 2000000 as int) as i
        from range(0, %d)""".formatted(rows)).createOrReplaceTempView(view);
    VarkaArrowSessions.cache(session, view);
  }

  /** The trees the projection of {@code query} compiled to. */
  private static String compiled(SparkSession varka, String query) {
    SparkPlan plan = fusedPlan(varka, query).orElseThrow();
    for (SparkPlan p : operators(plan)) {
      Optional<PartialVarkaProjection> projection = switch (p) {
        case VarkaProjectExec node -> node.classification();
        case VarkaColumnarToRowExec node -> node.classification();
        default -> Optional.empty();
      };
      if (projection.isPresent()) {
        return projection.get().fused().outputs().stream()
            .map(VarkaVectorIR::canonical).collect(Collectors.joining("; "));
      }
    }
    throw new IllegalStateException("no Varka projection in\n" + plan.treeString());
  }

  /** A table that went to disk would time the disk; {@code VarkaQueryCostBenchmark}'s check. */
  private static void requireInMemory(SparkSession session, int tables) {
    try {
      session.sparkContext().listenerBus().waitUntilEmpty();
    } catch (TimeoutException e) {
      throw new IllegalStateException("the listeners are still behind", e);
    }
    RDDInfo[] cached = session.sparkContext().getRDDStorageInfo();
    require(cached.length == tables, cached.length + " tables are cached, not " + tables);
    for (RDDInfo rdd : cached) {
      require(rdd.diskSize() == 0 && rdd.numCachedPartitions() == rdd.numPartitions(),
          "a cached table is not whole in memory: " + rdd);
    }
  }

  private static String vectorBytes() {
    return ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class)
        .getVMOption("MaxVectorSize").getValue();
  }

  private void runExpression(SparkSession baseline, SparkSession varka, String expression) {
    String query = query(expression, NUM_ROWS);
    section(expression, () -> {
      note("MaxVectorSize=" + vectorBytes() + ", compiled to " + compiled(varka, query));
      VarkaBenchmark benchmark = benchmark(
          expression + " over " + NUM_ROWS + " Arrow-cached rows", NUM_ROWS).timed().build();
      benchmark.addCase("baseline (Janino)", i -> noop(baseline.sql(query)));
      benchmark.addCase("varka (SIMD)", i -> noop(varka.sql(query)));
      runCases(benchmark);
    });
  }

  private static void warmUp(SparkSession baseline, SparkSession varka) {
    for (int i = 0; i < SMALL_WARM_UPS; i++) {
      for (String expression : EXPRESSIONS) {
        noop(baseline.sql(query(expression, ONE_BATCH)));
        noop(varka.sql(query(expression, ONE_BATCH)));
      }
    }
    for (int i = 0; i < LARGE_WARM_UPS; i++) {
      for (String expression : EXPRESSIONS) {
        // The row path takes over half a second here, and its warm-up needs fewer runs.
        if (i % 10 == 0) {
          noop(baseline.sql(query(expression, NUM_ROWS)));
        }
        noop(varka.sql(query(expression, NUM_ROWS)));
      }
    }
  }

  @Override
  public void runBenchmarkSuite(String[] mainArgs) {
    stopLeftoverSessions();
    SparkSession baseline = VarkaArrowSessions.createSession(
        "VarkaDayGuard-baseline", false, false, "local[1]");
    clearSessions();
    SparkSession varka = VarkaArrowSessions.createSession(
        "VarkaDayGuard-varka", true, false, "local[1]");
    clearSessions();
    require(baseline != varka, "the two sessions must be distinct or there is no baseline");
    try {
      for (SparkSession session : List.of(baseline, varka)) {
        cacheDays(session, ONE_BATCH);
        cacheDays(session, NUM_ROWS);
      }
      // The two sessions share a context, and each caches its own two tables.
      requireInMemory(varka, 4);
      // A batch that a guard declines is the row path's, and no section may time one.
      for (String expression : EXPRESSIONS) {
        requireKernel(varka, expression, query(expression, NUM_ROWS));
      }
      warmUp(baseline, varka);
      for (String expression : EXPRESSIONS) {
        runExpression(baseline, varka, expression);
      }
    } finally {
      baseline.stop();
      varka.stop();
    }
  }
}

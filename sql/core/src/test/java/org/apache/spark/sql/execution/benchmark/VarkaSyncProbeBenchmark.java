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
public class VarkaSyncProbeBenchmark extends VarkaSqlBenchmarkBase {

  private static final int[] SIZES = {1_000, 2_000_000, 20_000_000};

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

  private static final String[][] EXPRESSIONS = {
      {"date_add", "date_add(d, 3)"},
      {"year * 100 + month", "year(d) * 100 + month(d)"},
      {"year", "year(d)"}};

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
        "VarkaSyncProbe-baseline", false, false, "local[1]");
    clearSessions();
    SparkSession varka = VarkaArrowSessions.createSession(
        "VarkaSyncProbe-varka", true, false, "local[1]");
    clearSessions();
    try {
      cacheDates(baseline);
      cacheDates(varka);
      String tiny = "select date_add(d, 3) from dates_1000";
      perQuery(baseline, varka, "parse and analyze", 500, tiny, (s, q) -> s.sql(q));
      perQuery(baseline, varka, "and plan", 200, tiny,
          (s, q) -> s.sql(q).queryExecution().executedPlan());
      perQuery(baseline, varka, "and run, rows of 1 batch", 100, tiny,
          (s, q) -> s.sql(q).queryExecution().toRdd().count());
      perQuery(baseline, varka, "and write to noop, 1 batch", 100, tiny, (s, q) -> noop(s.sql(q)));
      for (int rows : new int[] {2_000_000, 20_000_000}) {
        for (String[] e : EXPRESSIONS) {
          String query = "select " + e[1] + " from dates_" + rows;
          require(fusedPlan(varka, query).isPresent(), "did not fuse: " + query);
          String name = e[0] + " over " + rows + " rows";
          section(name, () -> {
            VarkaBenchmark benchmark = benchmark(name, rows).timed().build();
            benchmark.addCase("baseline (Janino)", i -> noop(baseline.sql(query)));
            benchmark.addCase("varka (SIMD)", i -> noop(varka.sql(query)));
            runCases(benchmark);
          });
        }
      }
    } finally {
      baseline.stop();
      varka.stop();
    }
  }
}

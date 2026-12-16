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
package org.apache.spark.sql.catalyst.expressions.codegen.varka;

import static org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaOutputChainSuite.SMALL;
import static org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaOutputChainSuite.body;
import static org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaOutputChainSuite.emit;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.lang.foreign.Arena;
import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaEmitterFixtures.Emitted;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaOutputChainSuite.Batch;

/**
 * A warmed batch of a chain of groups (VARKA-776) allocates nothing. Apart from
 * {@link VarkaOutputChainSuite}, which runs the kernel at three widths: a JVM whose Vector API
 * calls have seen another species compiles a piece that boxes a vector a lane group.
 */
@VarkaSuite(ownJvm = true)
public final class VarkaOutputChainAllocationSuite {

  @Test
  @DisplayName("a warmed batch of a chain allocates nothing")
  void aWarmedChainAllocatesNothing() {
    Emitted chained = emit(List.of(body(60)), 4, SMALL);
    var loaded = VarkaEmitterFixtures.load(chained);
    int rows = 4096;
    int batches = 64;
    try (Arena arena = Arena.ofConfined()) {
      Batch b = Batch.of(arena, 1, rows, i -> i % 7 == 3);
      // The pieces are compiled when the kernel stops allocating: C2 takes some seconds a piece,
      // and a loaded machine more, so the warm-up is rounds of a few batches under a deadline.
      long allocated = Long.MAX_VALUE;
      long deadline = System.nanoTime() + 180_000_000_000L;
      for (int round = 0; round < 80 && System.nanoTime() < deadline
          && VarkaAllocationSampler.suspect(allocated, rows * batches); round++) {
        for (int k = 0; k < 2500; k++) {
          b.run(loaded.kernel());
        }
        long before = VarkaAllocationSampler.allocatedBytes();
        for (int k = 0; k < batches; k++) {
          b.run(loaded.kernel());
        }
        allocated = VarkaAllocationSampler.allocatedBytes() - before;
      }
      assertFalse(VarkaAllocationSampler.suspect(allocated, rows * batches),
          allocated + " bytes over " + batches + " batches of " + rows + " rows");
    } finally {
      loaded.loader().release();
    }
  }
}

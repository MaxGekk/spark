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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.foreign.Arena;
import java.lang.foreign.ValueLayout;
import java.util.List;
import java.util.function.IntPredicate;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaEmitterFixtures.Col;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaEmitterFixtures.Emitted;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaEmitterFixtures.Output;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR.ColumnRef;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR.IntArith;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR.IntOp;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR.LaneType;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR.MathFn;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR.MathUnary;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR.Overflow;

/**
 * An output over the method budget as a chain of groups (VARKA-776). Held here: a synthetic body
 * of {@code sqrt(v * v + c * c)} levels, far over a small {@code methodByteBudget} in one method,
 * emits as pieces each under it at two, four and eight lanes; every answer is the single-method
 * form's under a budget that holds it, and the scalar reference's, bit for bit and with its
 * validity, on the dense loop, the masked loop and the epilogue, at lengths on both sides of every
 * lane count, with nulls in either column or in all rows; the decline stays where the option is
 * off and where the tree holds a guard; and a warmed batch allocates nothing.
 */
@VarkaSuite(ownJvm = true)
public final class VarkaOutputChainSuite {

  private static final ColumnRef X = new ColumnRef(0, LaneType.DOUBLE);
  private static final ColumnRef Y = new ColumnRef(1, LaneType.DOUBLE);

  /** The small budget the body is over in one method, and the budget that holds it whole. */
  private static final int SMALL = 500;
  private static final int WHOLE = VarkaEmitBudget.HUGE_METHOD_LIMIT;

  private static final int[] LENGTHS =
      {1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 33, 63, 64, 65, 127, 1000, 1023, 1024, 1025};

  /** No nulls (the dense driver), nulls in both columns, and nothing valid. */
  private static final List<IntPredicate> PATTERNS =
      List.of(i -> false, i -> i % 5 == 3, i -> true);

  /** {@code v} after {@code levels} of {@code sqrt(v * v + c * c)}, {@code c} alternating. */
  private static VarkaVectorIR body(int levels) {
    VarkaVectorIR v = X;
    for (int k = 0; k < levels; k++) {
      VarkaVectorIR c = k % 2 == 0 ? Y : X;
      VarkaVectorIR sum = new IntArith(IntOp.ADD, Overflow.WRAP,
          new IntArith(IntOp.MUL, Overflow.WRAP, v, v),
          new IntArith(IntOp.MUL, Overflow.WRAP, c, c));
      v = new MathUnary(MathFn.SQRT, sum);
    }
    return v;
  }

  private static double reference(int levels, double x, double y) {
    double v = x;
    for (int k = 0; k < levels; k++) {
      double c = k % 2 == 0 ? y : x;
      v = Math.sqrt(v * v + c * c);
    }
    return v;
  }

  private static double inputX(int i) {
    return (i % 17 - 8) * 0.3141592653589793 + i * 1e-3;
  }

  private static double inputY(int i) {
    return (i % 13 - 6) * 0.7 - i * 1e-4;
  }

  private static VarkaEmitOptions options(int lanes, int budget) {
    // A deep body is the cheap way to a heavy one without literals, so the depth cap is lifted.
    return VarkaMatrixRuns.BASE.toBuilder().validityByWidth(true).lanesOverride(lanes)
        .methodByteBudget(budget).maxChainDepth(256).build();
  }

  private static Emitted emit(List<VarkaVectorIR> roots, int lanes, int budget) {
    return VarkaEmitterFixtures.emit(roots, 2, 0, options(lanes, budget));
  }

  /** What one batch left: every output's bits and validity. */
  private record Answer(long[][] bits, boolean[][] valid) {}

  private static Answer run(VarkaFusedKernel kernel, int outs, int length, IntPredicate isNull) {
    try (Arena arena = Arena.ofConfined()) {
      Col[] cols = new Col[2];
      for (int c = 0; c < 2; c++) {
        int column = c;
        cols[c] = VarkaEmitterFixtures.makeLongInput(arena, length, i -> isNull.test(i + column),
            i -> Double.doubleToRawLongBits(column == 0 ? inputX(i) : inputY(i)), false);
      }
      Output[] outputs = new Output[outs];
      long[] dst = new long[outs];
      long[] dstValidity = new long[outs];
      for (int o = 0; o < outs; o++) {
        outputs[o] = VarkaEmitterFixtures.makeLongOutput(arena, length);
        dst[o] = outputs[o].data().address();
        dstValidity[o] = outputs[o].validity().address();
      }
      long[] src = {cols[0].data().address(), cols[1].data().address()};
      long[] srcValidity = {cols[0].validityAddress(length), cols[1].validityAddress(length)};
      int[] nullCounts = {cols[0].nullCount(), cols[1].nullCount()};
      int status = kernel.run(src, srcValidity, nullCounts, dst, dstValidity, new int[0],
          new long[0], length, VarkaEmitterTestSupport.scratch(kernel, length));
      assertEquals(0, status, "the kernel declined a batch");
      long[][] bits = new long[outs][length];
      boolean[][] valid = new boolean[outs][length];
      for (int o = 0; o < outs; o++) {
        for (int i = 0; i < length; i++) {
          bits[o][i] = outputs[o].data().get(ValueLayout.JAVA_LONG, i * 8L);
          valid[o][i] = (outputs[o].validity().get(ValueLayout.JAVA_BYTE, i / 8L) >> (i % 8) & 1)
              != 0;
        }
      }
      return new Answer(bits, valid);
    }
  }

  private static boolean expectValid(IntPredicate isNull, int i) {
    return !isNull.test(i) && !isNull.test(i + 1);
  }

  /** The bytes of every method of {@code emitted} but the constructor, by name. */
  private static List<String> methods(Emitted emitted) {
    return VarkaEmitterFixtures.methodNames(emitted).stream().filter(m -> !m.equals("<init>"))
        .toList();
  }

  @Test
  @DisplayName("a body over the budget in one method is emitted as pieces each under it, and "
      + "answers the single method's bits and the scalar reference's, at every width, length and "
      + "null pattern")
  void answersAreTheSingleMethodsAndTheReferences() {
    int levels = 40;
    List<VarkaVectorIR> roots = List.of(body(levels));
    for (int lanes : new int[] {2, 4, 8}) {
      Emitted chained = emit(roots, lanes, SMALL);
      Emitted whole = emit(roots, lanes, WHOLE);
      assertTrue(VarkaEmitterTestSupport.codeSize(whole.bytes(), "loopMasked0") > SMALL,
          lanes + " lanes: the body fits the small budget whole, so it is no chain's subject");
      List<String> names = methods(chained);
      long loops = names.stream().filter(m -> m.startsWith("loopMasked")).count();
      assertTrue(loops >= 2, lanes + " lanes: " + names);
      for (String m : names) {
        int size = VarkaEmitterTestSupport.codeSize(chained.bytes(), m);
        assertTrue(size <= SMALL, lanes + " lanes: " + m + " is " + size + " bytes over " + SMALL);
      }
      var chainedLoaded = VarkaEmitterFixtures.load(chained);
      var wholeLoaded = VarkaEmitterFixtures.load(whole);
      try {
        assertTrue(chainedLoaded.kernel().scratchBytesPerRow() > 0, "a chain's planes are scratch");
        assertEquals(0, wholeLoaded.kernel().scratchBytesPerRow());
        for (int length : LENGTHS) {
          for (IntPredicate isNull : PATTERNS) {
            Answer c = run(chainedLoaded.kernel(), 1, length, isNull);
            Answer w = run(wholeLoaded.kernel(), 1, length, isNull);
            for (int i = 0; i < length; i++) {
              String where = lanes + " lanes, length " + length + ", row " + i;
              boolean valid = expectValid(isNull, i);
              assertEquals(valid, c.valid()[0][i], where + ": validity");
              assertEquals(valid, w.valid()[0][i], where + ": validity of the whole form");
              if (valid) {
                assertEquals(Double.doubleToRawLongBits(reference(levels, inputX(i), inputY(i))),
                    c.bits()[0][i], where + ": bits");
                assertEquals(w.bits()[0][i], c.bits()[0][i], where + ": the whole form's bits");
              }
            }
          }
        }
      } finally {
        chainedLoaded.loader().release();
        wholeLoaded.loader().release();
      }
    }
  }

  @Test
  @DisplayName("a body three times the budget chains in more than two pieces, and a real output "
      + "beside it keeps its own group and answer")
  void severalPiecesAndABesideOutput() {
    int levels = 80;
    List<VarkaVectorIR> roots = List.of(body(levels), new MathUnary(MathFn.SQRT, X));
    Emitted chained = emit(roots, 4, SMALL);
    var loaded = VarkaEmitterFixtures.load(chained);
    try {
      long loops = methods(chained).stream().filter(m -> m.startsWith("loopMasked")).count();
      assertTrue(loops >= 4, "pieces and the beside output: " + methods(chained));
      for (String m : methods(chained)) {
        assertTrue(VarkaEmitterTestSupport.codeSize(chained.bytes(), m) <= SMALL, m);
      }
      for (int length : new int[] {1, 5, 8, 9, 1025}) {
        for (IntPredicate isNull : PATTERNS) {
          Answer a = run(loaded.kernel(), 2, length, isNull);
          for (int i = 0; i < length; i++) {
            if (!isNull.test(i) && !isNull.test(i + 1)) {
              assertEquals(Double.doubleToRawLongBits(reference(levels, inputX(i), inputY(i))),
                  a.bits()[0][i], "length " + length + ", row " + i);
            }
            assertEquals(!isNull.test(i), a.valid()[1][i], "the beside output's validity");
            if (!isNull.test(i)) {
              assertEquals(Double.doubleToRawLongBits(Math.sqrt(inputX(i))), a.bits()[1][i]);
            }
          }
        }
      }
    } finally {
      loaded.loader().release();
    }
  }

  @Test
  @DisplayName("the decline stays under chainOutputs=false and where the output holds a guard")
  void theDeclineStays() {
    List<VarkaVectorIR> roots = List.of(body(40));
    VarkaEmitOptions off = options(4, SMALL).withChainOutputs(false);
    var declined = assertThrows(VarkaEmitDeclined.class,
        () -> VarkaEmitterFixtures.emit(roots, 2, 0, off));
    assertTrue(declined.getMessage().contains("cannot be regrouped smaller"),
        declined.getMessage());
    // A guarded body is not cut: a guard under an arm condemns by the lanes the arm selects,
    // which the piece that holds it alone cannot know. A floating division by a column is one.
    VarkaVectorIR guarded = new IntArith(IntOp.ADD, Overflow.WRAP,
        new IntArith(IntOp.DIV, Overflow.FAIL, X, Y), body(40));
    assertThrows(VarkaEmitDeclined.class,
        () -> VarkaEmitterFixtures.emit(List.of(guarded), 2, 0, options(4, SMALL)));
  }

  @Test
  @DisplayName("an output over its depth cap is cut into pieces each under it, which answer the "
      + "reference's bits, and is refused as it was where the option is off")
  void anOutputOverItsDepthCapIsCutByDepth() {
    int levels = 10;
    List<VarkaVectorIR> roots = List.of(body(levels));
    VarkaEmitOptions capped = VarkaMatrixRuns.BASE.toBuilder().validityByWidth(true)
        .lanesOverride(4).maxChainDepth(16).build();
    assertTrue(VarkaEmitterTestSupport.chainDepthCap(capped, roots.get(0)) < 3 * levels);
    assertThrows(RuntimeException.class,
        () -> VarkaEmitterFixtures.emit(roots, 2, 0, capped.withChainOutputs(false)));
    assertTrue(VarkaLoopEmitter.fitsBudgets(roots, 2, capped));
    assertFalse(VarkaLoopEmitter.fitsBudgets(roots, 2, capped.withChainOutputs(false)));
    Emitted chained = VarkaEmitterFixtures.emit(roots, 2, 0, capped);
    var loaded = VarkaEmitterFixtures.load(chained);
    try {
      assertTrue(methods(chained).stream().filter(m -> m.startsWith("loopMasked")).count() >= 2,
          methods(chained).toString());
      for (int length : new int[] {1, 4, 5, 8, 9, 64, 1025}) {
        for (IntPredicate isNull : PATTERNS) {
          Answer a = run(loaded.kernel(), 1, length, isNull);
          for (int i = 0; i < length; i++) {
            boolean valid = expectValid(isNull, i);
            assertEquals(valid, a.valid()[0][i], "length " + length + ", row " + i);
            if (valid) {
              assertEquals(Double.doubleToRawLongBits(reference(levels, inputX(i), inputY(i))),
                  a.bits()[0][i], "length " + length + ", row " + i);
            }
          }
        }
      }
    } finally {
      loaded.loader().release();
    }
  }

  @Test
  @DisplayName("a kernel whose groups fit is the kernel it was: no chain, no scratch")
  void aKernelThatFitsIsUnchanged() {
    List<VarkaVectorIR> roots = List.of(body(40));
    Emitted fits = emit(roots, 4, WHOLE);
    var loaded = VarkaEmitterFixtures.load(fits);
    try {
      assertEquals(0, loaded.kernel().scratchBytesPerRow());
      assertFalse(methods(fits).stream().anyMatch(m -> m.startsWith("loopMasked1")), methods(fits)
          .toString());
    } finally {
      loaded.loader().release();
    }
  }

  @Test
  @DisplayName("a warmed batch of a chain allocates nothing")
  void aWarmedChainAllocatesNothing() {
    Emitted chained = emit(List.of(body(40)), 4, SMALL);
    var loaded = VarkaEmitterFixtures.load(chained);
    int rows = 4096;
    try (Arena arena = Arena.ofConfined()) {
      Col[] cols = new Col[2];
      for (int c = 0; c < 2; c++) {
        int column = c;
        cols[c] = VarkaEmitterFixtures.makeLongInput(arena, rows, i -> (i + column) % 7 == 3,
            i -> Double.doubleToRawLongBits(column == 0 ? inputX(i) : inputY(i)), false);
      }
      Output out = VarkaEmitterFixtures.makeLongOutput(arena, rows);
      long[] src = {cols[0].data().address(), cols[1].data().address()};
      long[] srcValidity = {cols[0].validityAddress(rows), cols[1].validityAddress(rows)};
      int[] nullCounts = {cols[0].nullCount(), cols[1].nullCount()};
      long[] dst = {out.data().address()};
      long[] dstValidity = {out.validity().address()};
      long scratch = VarkaEmitterTestSupport.scratch(loaded.kernel(), rows);
      int batches = 64;
      long allocated = Long.MAX_VALUE;
      for (int round = 0; round < 6 && VarkaAllocationSampler.suspect(allocated, rows * batches);
          round++) {
        for (int b = 0; b < 20000; b++) {
          loaded.kernel().run(src, srcValidity, nullCounts, dst, dstValidity, new int[0],
              new long[0], rows, scratch);
        }
        long before = VarkaAllocationSampler.allocatedBytes();
        for (int b = 0; b < batches; b++) {
          loaded.kernel().run(src, srcValidity, nullCounts, dst, dstValidity, new int[0],
              new long[0], rows, scratch);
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

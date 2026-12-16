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
 * An output over the method budget as a chain of groups (VARKA-776). The body is
 * {@code sqrt(v * v + c * c)} repeated, far over a small {@code methodByteBudget} in one method.
 * Held here: it emits as pieces each under the budget at two, four and eight lanes; every answer is
 * the single method's under a budget that holds it and the scalar reference's, bit for bit with
 * its validity, on the dense loop, the masked loop and the epilogue, at lengths on both sides of
 * every lane count and with nulls in either column or in all rows; the decline stays where the
 * option is off or the tree holds a guard; and a warmed batch allocates nothing.
 */
@VarkaSuite(ownJvm = true)
public final class VarkaOutputChainSuite {

  private static final ColumnRef X = new ColumnRef(0, LaneType.DOUBLE);
  private static final ColumnRef Y = new ColumnRef(1, LaneType.DOUBLE);

  /** The small budget the body is over in one method, and the one that holds it whole. */
  private static final int SMALL = 900;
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
      v = new MathUnary(MathFn.SQRT, new IntArith(IntOp.ADD, Overflow.WRAP,
          new IntArith(IntOp.MUL, Overflow.WRAP, v, v),
          new IntArith(IntOp.MUL, Overflow.WRAP, c, c)));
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
        .methodByteBudget(budget).maxChainDepth(1024).build();
  }

  private static Emitted emit(List<VarkaVectorIR> roots, int lanes, int budget) {
    return VarkaEmitterFixtures.emit(roots, 2, 0, options(lanes, budget));
  }

  /** The methods of {@code emitted} but the constructor. */
  private static List<String> methods(Emitted emitted) {
    return VarkaEmitterFixtures.methodNames(emitted).stream().filter(m -> !m.equals("<init>"))
        .toList();
  }

  private static long loops(Emitted emitted) {
    return methods(emitted).stream().filter(m -> m.startsWith("loopMasked")).count();
  }

  /** Two columns of {@code length} rows, nulls where {@code isNull}, and the outputs to fill. */
  private record Batch(long[] src, long[] srcValidity, int[] nulls, Output[] outputs, int length) {
    static Batch of(Arena arena, int outs, int length, IntPredicate isNull) {
      Col[] cols = new Col[2];
      for (int c = 0; c < 2; c++) {
        int column = c;
        cols[c] = VarkaEmitterFixtures.makeLongInput(arena, length, i -> isNull.test(i + column),
            i -> Double.doubleToRawLongBits(column == 0 ? inputX(i) : inputY(i)), false);
      }
      Output[] outputs = new Output[outs];
      for (int o = 0; o < outs; o++) {
        outputs[o] = VarkaEmitterFixtures.makeLongOutput(arena, length);
      }
      return new Batch(new long[] {cols[0].data().address(), cols[1].data().address()},
          new long[] {cols[0].validityAddress(length), cols[1].validityAddress(length)},
          new int[] {cols[0].nullCount(), cols[1].nullCount()}, outputs, length);
    }

    int run(VarkaFusedKernel kernel) {
      long[] dst = new long[outputs.length];
      long[] dstValidity = new long[outputs.length];
      for (int o = 0; o < dst.length; o++) {
        dst[o] = outputs[o].data().address();
        dstValidity[o] = outputs[o].validity().address();
      }
      return kernel.run(src, srcValidity, nulls, dst, dstValidity, new int[0], new long[0], length,
          VarkaEmitterTestSupport.scratch(kernel, length));
    }

    long bits(int o, int i) {
      return outputs[o].data().get(ValueLayout.JAVA_LONG, i * 8L);
    }

    boolean valid(int o, int i) {
      return (outputs[o].validity().get(ValueLayout.JAVA_BYTE, i / 8L) >> (i % 8) & 1) != 0;
    }
  }

  /** An output of the body is valid where neither column is null. */
  private static boolean expectValid(IntPredicate isNull, int i) {
    return !isNull.test(i) && !isNull.test(i + 1);
  }

  /** Checks {@code kernel}'s output 0 against the reference, and {@code whole}'s if given. */
  private static void checkAnswers(VarkaFusedKernel kernel, VarkaFusedKernel whole, int levels,
      String what, int[] lengths) {
    for (int length : lengths) {
      for (IntPredicate isNull : PATTERNS) {
        try (Arena arena = Arena.ofConfined()) {
          Batch b = Batch.of(arena, 1, length, isNull);
          assertEquals(0, b.run(kernel), what + ": the kernel declined a batch");
          Batch w = whole == null ? null : Batch.of(arena, 1, length, isNull);
          if (w != null) {
            assertEquals(0, w.run(whole));
          }
          for (int i = 0; i < length; i++) {
            String where = what + ", length " + length + ", row " + i;
            boolean valid = expectValid(isNull, i);
            assertEquals(valid, b.valid(0, i), where + ": validity");
            if (valid) {
              assertEquals(Double.doubleToRawLongBits(reference(levels, inputX(i), inputY(i))),
                  b.bits(0, i), where + ": bits");
              if (w != null) {
                assertEquals(w.bits(0, i), b.bits(0, i), where + ": the single method's bits");
              }
            }
          }
        }
      }
    }
  }

  @Test
  @DisplayName("a body over the budget in one method is emitted as pieces each under it, and "
      + "answers the single method's bits and the scalar reference's at every width, length and "
      + "null pattern")
  void answersAreTheSingleMethodsAndTheReferences() {
    int levels = 60;
    List<VarkaVectorIR> roots = List.of(body(levels));
    for (int lanes : new int[] {2, 4, 8}) {
      Emitted chained = emit(roots, lanes, SMALL);
      Emitted whole = emit(roots, lanes, WHOLE);
      assertTrue(VarkaEmitterTestSupport.codeSize(whole.bytes(), "loopMasked0") > SMALL,
          lanes + " lanes: the body fits the small budget whole, so it is no chain's subject");
      assertTrue(loops(chained) >= 2, lanes + " lanes: " + methods(chained));
      for (String m : methods(chained)) {
        int size = VarkaEmitterTestSupport.codeSize(chained.bytes(), m);
        assertTrue(size <= SMALL, lanes + " lanes: " + m + " is " + size + " bytes over " + SMALL);
      }
      var chainedLoaded = VarkaEmitterFixtures.load(chained);
      var wholeLoaded = VarkaEmitterFixtures.load(whole);
      try {
        assertTrue(chainedLoaded.kernel().scratchBytesPerRow() > 0, "a chain's planes are scratch");
        assertEquals(0, wholeLoaded.kernel().scratchBytesPerRow());
        checkAnswers(chainedLoaded.kernel(), wholeLoaded.kernel(), levels, lanes + " lanes",
            LENGTHS);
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
    int levels = 100;
    Emitted chained = emit(List.of(body(levels), new MathUnary(MathFn.SQRT, X)), 4, SMALL);
    var loaded = VarkaEmitterFixtures.load(chained);
    try {
      assertTrue(loops(chained) >= 4, "pieces and the beside output: " + methods(chained));
      for (String m : methods(chained)) {
        assertTrue(VarkaEmitterTestSupport.codeSize(chained.bytes(), m) <= SMALL, m);
      }
      for (int length : new int[] {1, 5, 8, 9, 1025}) {
        for (IntPredicate isNull : PATTERNS) {
          try (Arena arena = Arena.ofConfined()) {
            Batch b = Batch.of(arena, 2, length, isNull);
            assertEquals(0, b.run(loaded.kernel()));
            for (int i = 0; i < length; i++) {
              if (expectValid(isNull, i)) {
                assertEquals(Double.doubleToRawLongBits(reference(levels, inputX(i), inputY(i))),
                    b.bits(0, i), "length " + length + ", row " + i);
              }
              assertEquals(!isNull.test(i), b.valid(1, i), "the beside output's validity");
              if (!isNull.test(i)) {
                assertEquals(Double.doubleToRawLongBits(Math.sqrt(inputX(i))), b.bits(1, i));
              }
            }
          }
        }
      }
    } finally {
      loaded.loader().release();
    }
  }

  @Test
  @DisplayName("the decline stays under chainOutputs=false and where the output holds a guard, "
      + "and a kernel whose groups fit is the kernel it was: no chain, no scratch")
  void theDeclineStaysAndAKernelThatFitsIsUnchanged() {
    List<VarkaVectorIR> roots = List.of(body(60));
    var declined = assertThrows(VarkaEmitDeclined.class, () -> VarkaEmitterFixtures.emit(roots,
        2, 0, options(4, SMALL).withChainOutputs(false)));
    assertTrue(declined.getMessage().contains("cannot be regrouped smaller"),
        declined.getMessage());
    // A guard under an arm condemns by the lanes the arm selects, which the piece that holds it
    // alone cannot know: a floating division by a column is one, and the tree is not cut.
    VarkaVectorIR guarded = new IntArith(IntOp.ADD, Overflow.WRAP,
        new IntArith(IntOp.DIV, Overflow.FAIL, X, Y), body(60));
    assertThrows(VarkaEmitDeclined.class,
        () -> VarkaEmitterFixtures.emit(List.of(guarded), 2, 0, options(4, SMALL)));
    Emitted fits = emit(roots, 4, WHOLE);
    var loaded = VarkaEmitterFixtures.load(fits);
    try {
      assertEquals(0, loaded.kernel().scratchBytesPerRow());
      assertEquals(1, loops(fits), methods(fits).toString());
    } finally {
      loaded.loader().release();
    }
  }

  @Test
  @DisplayName("an output over its depth cap is cut into pieces each under it, which answer the "
      + "reference's bits, and is refused as it was where the option is off")
  void anOutputOverItsDepthCapIsCutByDepth() {
    int levels = 10;
    List<VarkaVectorIR> roots = List.of(body(levels));
    VarkaEmitOptions capped = VarkaMatrixRuns.BASE.toBuilder().validityByWidth(true)
        .lanesOverride(4).maxChainDepth(16).build();
    assertThrows(RuntimeException.class,
        () -> VarkaEmitterFixtures.emit(roots, 2, 0, capped.withChainOutputs(false)));
    assertTrue(VarkaLoopEmitter.fitsBudgets(roots, 2, capped));
    assertFalse(VarkaLoopEmitter.fitsBudgets(roots, 2, capped.withChainOutputs(false)));
    Emitted chained = VarkaEmitterFixtures.emit(roots, 2, 0, capped);
    var loaded = VarkaEmitterFixtures.load(chained);
    try {
      assertTrue(loops(chained) >= 2, methods(chained).toString());
      checkAnswers(loaded.kernel(), null, levels, "depth", new int[] {1, 4, 5, 8, 9, 64, 1025});
    } finally {
      loaded.loader().release();
    }
  }

  @Test
  @DisplayName("a warmed batch of a chain allocates nothing")
  void aWarmedChainAllocatesNothing() {
    Emitted chained = emit(List.of(body(60)), 4, SMALL);
    var loaded = VarkaEmitterFixtures.load(chained);
    int rows = 4096;
    int batches = 64;
    try (Arena arena = Arena.ofConfined()) {
      Batch b = Batch.of(arena, 1, rows, i -> i % 7 == 3);
      long allocated = Long.MAX_VALUE;
      for (int round = 0; round < 6 && VarkaAllocationSampler.suspect(allocated, rows * batches);
          round++) {
        for (int k = 0; k < 20000; k++) {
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

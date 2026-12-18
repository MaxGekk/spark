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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.lang.foreign.Arena;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.function.Predicate;

import javax.annotation.Nullable;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import scala.jdk.javaapi.CollectionConverters;

import org.apache.spark.sql.catalyst.expressions.Attribute;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.catalyst.expressions.NamedExpression;
import org.apache.spark.sql.catalyst.expressions.codegen.CompiledVarkaProjection;
import org.apache.spark.sql.catalyst.expressions.codegen.VarkaExpressionCompiler;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaEmitterFixtures.Col;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaEmitterFixtures.Output;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR.MathBinary;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR.MathFinish;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR.MathFn;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR.MathUnary;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;

/**
 * The ported functions compiled together (VARKA-774): {@code sinh}, {@code exp}, {@code sin},
 * {@code cos} and {@code atan2} in one haversine-shaped tree, so that their method sizes, chain
 * depths and shared tables meet in one kernel, which no suite that compiles one function at a
 * time sees. The tree is built under the defaults, under {@code mathPortDispatch} alone and
 * under it with every own flag on, and each build answers Spark's interpreted {@code eval}, the
 * row engine's {@code StrictMath} calls, bit for bit over ordinary rows, rows in which one in 64
 * is special, rows in which every one is, and the edges of each function's windows. Where the
 * gates allow, the dispatched build holds each function's {@link MathFinish} and no bare call of
 * it; the single-function forms are {@code VarkaMathCompilerSuite}'s, the single-function
 * answers {@code VarkaMathDispatchSuite}'s and {@code VarkaSinCosPortSuite}'s.
 */
@VarkaSuite(ownJvm = true)
public final class VarkaMathPortsTogetherSuite {

  private static final int BATCH = 1 << 12;

  private static final DataType[] OUTPUT = {DataTypes.DoubleType};

  /** How many batches each input class gets, where the kernel is compiled. */
  private static final int BATCHES = 24;

  /**
   * How many it gets where the kernel is over the method budget: HotSpot never compiles it, so
   * it runs in the interpreter, which is orders of magnitude slower.
   */
  private static final int INTERPRETED_BATCHES = 2;

  private static final List<Attribute> ATTRIBUTES = List.of(
      VarkaSqlResolve.column("la1", DataTypes.DoubleType),
      VarkaSqlResolve.column("lo1", DataTypes.DoubleType),
      VarkaSqlResolve.column("la2", DataTypes.DoubleType),
      VarkaSqlResolve.column("lo2", DataTypes.DoubleType));

  /** The haversine great-circle distance's haversine term {@code a}, as SQL over the columns. */
  private static final String A = "(sin((la2 - la1) / 2.0D) * sin((la2 - la1) / 2.0D)"
      + " + cos(la1) * cos(la2) * sin((lo2 - lo1) / 2.0D) * sin((lo2 - lo1) / 2.0D))";

  /** The haversine distance itself: {@code sin}, {@code cos} and {@code atan2}. */
  private static final String HAVERSINE =
      "2.0D * 6371.0D * atan2(sqrt" + A + ", sqrt(1.0D - " + A + "))";

  /** A query tree and the ported functions it holds. */
  private record Variant(String name, String sql, List<MathFn> functions) {}

  /**
   * Three trees: the haversine query with {@code sinh} of a latitude and {@code exp} of a
   * longitude added as terms, which holds all five functions (the terms are scaled so that
   * ordinary rows stay in their main windows); the haversine query alone ({@code sin},
   * {@code cos} and {@code atan2}); and the haversine term {@code a} with the two added terms
   * ({@code sinh}, {@code exp}, {@code sin} and {@code cos}, no {@code atan2}), to see each
   * function's size beside the others.
   */
  private static final List<Variant> VARIANTS = List.of(
      new Variant("haversine with sinh and exp",
          HAVERSINE + " + sinh(la1 * 4.0D) + exp(lo1)",
          List.of(MathFn.SINH, MathFn.EXP, MathFn.SIN, MathFn.COS, MathFn.ATAN2)),
      new Variant("haversine", HAVERSINE,
          List.of(MathFn.SIN, MathFn.COS, MathFn.ATAN2)),
      new Variant("haversine's sin and cos with sinh and exp",
          "sqrt" + A + " + sinh(la1 * 4.0D) + exp(lo1)",
          List.of(MathFn.SINH, MathFn.EXP, MathFn.SIN, MathFn.COS)));

  /**
   * The matrix's configuration with what the ports need put back, as
   * {@code VarkaMathDispatchSuite} does: the auto chain cap, the defaults' byte budget,
   * {@code cse} and a baked lane count, with every port flag and the dispatch off.
   */
  private static VarkaEmitOptions portBase() {
    var base = VarkaMatrixRuns.BASE.withMaxChainDepth(VarkaEmitBudget.AUTO_CHAIN_DEPTH)
        .withMethodByteBudget(VarkaEmitOptions.DEFAULTS.methodByteBudget())
        .withCse(true).withValidityByWidth(true)
        .withMathPortSinh(false).withMathPortExp(false).withMathPortSin(false)
        .withMathPortCos(false).withMathPortAtan2(false).withMathPortDispatch(false);
    // At one or two baked lanes the compiler keeps the call (two 64-bit lanes box), so the
    // forms below are asserted at the host's lanes or at more.
    boolean fewLanes = base.lanesOverride() == 1 || base.lanesOverride() == 2;
    return fewLanes || Lane.emitLanes(base, Lane.DOUBLE) == 0 ? base.withLanesOverride(0) : base;
  }

  /** The gates the compiler's forms need: a baked lane count and 64-bit masks that do not box. */
  private static void assumeTheFormsAreBuilt() {
    assumeTrue(VarkaMathPort.bakesCallLanes(portBase()), "no baked double lane count");
    assumeTrue(!VarkaKernelPlan.twoLaneMasksFallBack(VarkaHostIsa.host()),
        "the compiler keeps the call where 64-bit masks fall back");
  }

  /** The five own flags on. */
  private static VarkaEmitOptions ownFlags(VarkaEmitOptions options) {
    return options.withMathPortSinh(true).withMathPortExp(true).withMathPortSin(true)
        .withMathPortCos(true).withMathPortAtan2(true);
  }

  /** A build of a variant: the projection, or the reason the compiler declined the shape. */
  private record Build(@Nullable CompiledVarkaProjection projection, String declined) {}

  private static Build compile(String sql, VarkaEmitOptions options) {
    var columns = CollectionConverters.asScala(ATTRIBUTES).toSeq();
    var entries = CollectionConverters.asScala(List.<NamedExpression>of(
        VarkaSqlResolve.named(VarkaSqlResolve.parse(sql, columns), "o"))).toSeq();
    var compiled = VarkaExpressionCompiler.compile(entries, columns, options);
    if (compiled.isPresent()) {
      return new Build(compiled.get(), "");
    }
    var declines = VarkaExpressionCompiler.declines(entries, columns, options,
        VarkaAdmission.NO_HOST_REFUSAL);
    return new Build(null,
        declines.containsKey(0) ? declines.get(0).reason() : "no decline recorded");
  }

  /** Spark's row engine: the bound tree's interpreted {@code eval}, which calls StrictMath. */
  private static Expression sparkTree(String sql) {
    var columns = CollectionConverters.asScala(ATTRIBUTES).toSeq();
    return VarkaSqlResolve.bind(
        VarkaSqlResolve.replaced(VarkaSqlResolve.parse(sql, columns)), columns);
  }

  // -------------------------------------------------------------------------------------------
  // The IR
  // -------------------------------------------------------------------------------------------

  private static boolean holds(List<VarkaVectorIR> roots, Predicate<VarkaVectorIR> test) {
    var pending = new ArrayList<VarkaVectorIR>(roots);
    while (!pending.isEmpty()) {
      VarkaVectorIR node = pending.remove(pending.size() - 1);
      if (test.test(node)) {
        return true;
      }
      Collections.addAll(pending, VarkaVectorIR.childrenOf(node));
    }
    return false;
  }

  private static boolean finishOf(VarkaVectorIR node, MathFn fn) {
    return node instanceof MathFinish f && f.fn() == fn;
  }

  private static boolean callOf(VarkaVectorIR node, MathFn fn) {
    return (node instanceof MathUnary m && m.fn() == fn)
        || (node instanceof MathBinary b && b.fn() == fn);
  }

  // -------------------------------------------------------------------------------------------
  // The inputs
  // -------------------------------------------------------------------------------------------

  /** An input class: what a batch's columns are drawn from. */
  private enum Shape {
    /** Latitudes and longitudes in radians: every lane in every main window. */
    ORDINARY,
    /** One row in 64 holds a special operand in one of its columns. */
    ONE_IN_64,
    /** Every row's every operand is special. */
    EVERY_ROW_SPECIAL,
    /** Every bit pattern. */
    ANY_BITS,
    /** The edges of every function's windows, each column at its own offset. */
    EDGES
  }

  /** The words at and around each port's windows and the specials, both signs. */
  private static long[] edges() {
    var list = new ArrayList<Long>();
    // sin and cos: 2^-252, the tiny arms, the 90112 end of the main window; sinh: 22 and 2^-28
    // (operands are scaled by 4 in the tree, so these also land its edges); exp:
    // overflow and underflow.
    double[] centers = {0.0, 0x1p-252, 0x1p-28, 1.0, Math.PI / 2, Math.PI, 22.0, 88.0, 709.78,
        -745.13, 90112.0, 360448.0, 1e10, 0x1p100, Double.MIN_NORMAL, Double.MIN_VALUE,
        Double.MAX_VALUE, Double.POSITIVE_INFINITY};
    for (double c : centers) {
      long bits = Double.doubleToRawLongBits(c);
      for (long d = -2; d <= 2; d++) {
        list.add(bits + d);
        list.add((bits + d) | Long.MIN_VALUE);
      }
    }
    list.add(Double.doubleToRawLongBits(Double.NaN));
    list.add(0x7ff0000000000001L);
    list.add(0xfff8000000000001L);
    return list.stream().mapToLong(Long::longValue).toArray();
  }

  private static final long[] EDGES = edges();

  private static long special(SplittableRandom rnd) {
    return switch (rnd.nextInt(6)) {
      case 0 -> Double.doubleToRawLongBits(Double.POSITIVE_INFINITY);
      case 1 -> Double.doubleToRawLongBits(Double.NEGATIVE_INFINITY);
      case 2 -> Double.doubleToRawLongBits(Double.NaN) | (rnd.nextLong() & 0x7_ffff_ffff_ffffL)
          | (rnd.nextBoolean() ? Long.MIN_VALUE : 0L);
      case 3 -> Double.doubleToRawLongBits(
          (rnd.nextBoolean() ? 1.0 : -1.0) * rnd.nextDouble(90112.0, 1e9));
      case 4 -> Double.doubleToRawLongBits(
          (rnd.nextBoolean() ? 1.0 : -1.0) * rnd.nextDouble(88.0, 90112.0));
      default -> EDGES[rnd.nextInt(EDGES.length)];
    };
  }

  /** Latitudes in {@code [-pi/2, pi/2)} (columns 0 and 2) and longitudes in {@code [-pi, pi)}. */
  private static long ordinary(int column, SplittableRandom rnd) {
    double range = column % 2 == 0 ? Math.PI / 2 : Math.PI;
    return Double.doubleToRawLongBits(rnd.nextDouble(-range, range));
  }

  private static long draw(Shape shape, int row, int column, SplittableRandom rnd) {
    return switch (shape) {
      case ORDINARY -> ordinary(column, rnd);
      case ONE_IN_64 -> rnd.nextInt(64) == 0 ? special(rnd) : ordinary(column, rnd);
      case EVERY_ROW_SPECIAL -> special(rnd);
      case ANY_BITS -> rnd.nextLong();
      case EDGES -> EDGES[(row * 7 + column * 13 + row / EDGES.length) % EDGES.length];
    };
  }

  // -------------------------------------------------------------------------------------------
  // The differential
  // -------------------------------------------------------------------------------------------

  private static String hex(long bits) {
    return String.format(Locale.ROOT, "%s (0x%016x)", Double.longBitsToDouble(bits), bits);
  }

  /**
   * The mismatches of the kernel built under {@code options} against the row engine over every
   * input class, with a null in column {@code row % 5 == 3} of every other batch; the first few
   * are named in {@code firstFew}. Two NaNs agree where the payload is open
   * ({@link VarkaSameAnswer.Level#ROW}): the row engine's adds and the vector's may pass a
   * different operand's payload on.
   */
  private static int mismatches(String sql, CompiledVarkaProjection compiled,
      VarkaEmitOptions options, int batches, List<String> firstFew) {
    assumeTrue(Lane.emitLanes(options, Lane.DOUBLE) != 0, "no baked double lane count");
    assertTrue(compiled.literals().isEmpty(), "an int literal");
    assertTrue(compiled.derivedInputs().isEmpty(), "a derived input");
    // The kernel's input i is column inputOrdinals[i]: the columns the tree reads, in the order
    // it first reads them.
    int[] ordinals = compiled.inputOrdinals().stream().mapToInt(Integer::intValue).toArray();
    long[] lits = compiled.longLiterals().stream().mapToLong(Long::longValue).toArray();
    Expression spark = sparkTree(sql);
    var loaded = VarkaEmitterFixtures.load(VarkaEmitterFixtures.emit(compiled.outputs(),
        ordinals.length, lits.length, options));
    int bad = 0;
    var rnd = new SplittableRandom(0x774e5L);
    try (Arena arena = Arena.ofConfined()) {
      for (Shape shape : Shape.values()) {
        for (int b = 0; b < batches; b++) {
          boolean nulls = b % 2 == 1;
          long[][] xs = new long[ATTRIBUTES.size()][BATCH];
          Col[] cols = new Col[xs.length];
          for (int c = 0; c < xs.length; c++) {
            for (int i = 0; i < BATCH; i++) {
              xs[c][i] = draw(shape, b * BATCH + i, c, rnd);
            }
            int column = c;
            long[] values = xs[c];
            cols[c] = VarkaEmitterFixtures.makeLongInput(arena, BATCH,
                i -> nulls && (i + column) % 5 == 3, i -> values[i], true);
          }
          Output out = VarkaEmitterFixtures.makeLongOutput(arena, BATCH);
          var kernelCols = new Col[ordinals.length];
          for (int k = 0; k < ordinals.length; k++) {
            kernelCols[k] = cols[ordinals[k]];
          }
          run(loaded.kernel(), kernelCols, lits, out);
          for (int i = 0; i < BATCH; i++) {
            var row = new Object[xs.length];
            for (int c = 0; c < xs.length; c++) {
              row[c] = nulls && (i + c) % 5 == 3 ? null : Double.longBitsToDouble(xs[c][i]);
            }
            var input = new GenericInternalRow(row);
            Object want = spark.eval(input);
            boolean valid = (out.validity().get(ValueLayout.JAVA_BYTE, i / 8)
                & (1 << (i % 8))) != 0;
            long got = out.data().get(ValueLayout.JAVA_LONG, i * 8L);
            // VarkaSameAnswer's row level: the same bits, two NaNs agreeing only where the
            // payload of the answer is open by its provenance (an add of two NaNs).
            String why = VarkaSameAnswer.sameRow(
                new GenericInternalRow(new Object[] {want}),
                new GenericInternalRow(new Object[] {valid ? Double.longBitsToDouble(got) : null}),
                OUTPUT, o -> VarkaSameAnswer.openNaN(spark, input));
            if (why != null) {
              bad++;
              if (firstFew.size() < 5) {
                var operands = new StringBuilder();
                for (int c = 0; c < xs.length; c++) {
                  operands.append(' ').append(row[c] == null ? "null" : hex(xs[c][i]));
                }
                firstFew.add(shape + " row " + i + " (" + operands.toString().strip() + "): "
                    + why);
              }
            }
          }
        }
      }
    } finally {
      loaded.loader().release();
    }
    return bad;
  }

  private static void run(VarkaFusedKernel kernel, Col[] cols, long[] lits, Output out) {
    long[] data = new long[cols.length];
    long[] validity = new long[cols.length];
    int[] nulls = new int[cols.length];
    for (int c = 0; c < cols.length; c++) {
      data[c] = cols[c].data().address();
      validity[c] = cols[c].validityAddress(BATCH);
      nulls[c] = cols[c].nullCount();
    }
    int status = kernel.run(data, validity, nulls, new long[] {out.data().address()},
        new long[] {out.validity().address()}, new int[0], lits, BATCH,
        VarkaEmitterTestSupport.scratch(kernel, BATCH));
    if (status != 0) {
      fail("the kernel declined a batch, status " + status);
    }
  }

  // -------------------------------------------------------------------------------------------
  // The tests
  // -------------------------------------------------------------------------------------------

  /** The method budget, which a decline of a shape too big for it names. */
  private static final String BUDGET_REASON = "method budget";

  /** The defaults, mathPortDispatch alone, and mathPortDispatch with every own flag. */
  private static Map<String, VarkaEmitOptions> configurations() {
    var configurations = new LinkedHashMap<String, VarkaEmitOptions>();
    configurations.put("defaults", portBase());
    configurations.put("dispatch", portBase().withMathPortDispatch(true));
    configurations.put("dispatch and own flags",
        ownFlags(portBase().withMathPortDispatch(true)));
    return configurations;
  }

  /**
   * Where a shape fuses, each of its functions whose port is Spark's bits is a finish and no
   * bare call (the dispatched form), the call being kept where the flags are off and at the
   * defaults.
   */
  private static void assertForms(Variant v, VarkaEmitOptions options,
      CompiledVarkaProjection p, String where) {
    for (MathFn fn : v.functions()) {
      if (!VarkaMathPort.answersSparksCall(fn)) {
        continue;
      }
      boolean finish = holds(p.outputs(), n -> finishOf(n, fn));
      boolean call = holds(p.outputs(), n -> callOf(n, fn));
      if (options.mathPortDispatch()) {
        assertTrue(finish && !call, where + ": " + fn + " is not a finish alone (finish "
            + finish + ", bare call " + call + ")");
      } else {
        assertTrue(!finish, where + ": " + fn + " is a finish with the dispatch off");
      }
    }
  }

  @Test
  @DisplayName("sinh, exp, sin, cos and atan2 in haversine-shaped trees are finishes under "
      + "mathPortDispatch where the tree fits the method budget, and decline naming it where not")
  void dispatchBuildsEveryFinishWhereTheBudgetAllows() {
    assumeTheFormsAreBuilt();
    int fused = 0;
    for (Variant v : VARIANTS) {
      for (var entry : configurations().entrySet()) {
        String where = v.name() + ", " + entry.getKey();
        Build build = compile(v.sql(), entry.getValue());
        System.out.println("ports together, " + where + ": "
            + (build.projection() == null ? "declined, " + build.declined() : "fused"));
        assertTrue(build.projection() != null || !entry.getKey().equals("defaults"),
            where + " declined: " + build.declined());
        if (build.projection() == null) {
          // The only reason a tree of these functions may decline is its size: the dispatched
          // bodies together are over HotSpot's method limit (8,628 bytes for the haversine query
          // alone when the test was written), which row 776 would cut.
          assertTrue(build.declined().contains(BUDGET_REASON),
              where + " declined for another reason: " + build.declined());
          continue;
        }
        fused++;
        assertForms(v, entry.getValue(), build.projection(), where);
      }
    }
    assertTrue(fused > 0, "no tree fused in any configuration");
  }

  @Test
  @DisplayName("with the method budget raised, the five ports in one tree are all finishes "
      + "under mathPortDispatch, with and without the own flags")
  void aRaisedBudgetBuildsAllFiveFinishes() {
    assumeTheFormsAreBuilt();
    Variant all = VARIANTS.get(0);
    for (boolean own : new boolean[] {false, true}) {
      VarkaEmitOptions options = raised(own);
      Build build = compile(all.sql(), options);
      assertTrue(build.projection() != null, "own flags " + own + ": " + build.declined());
      assertForms(all, options, build.projection(), "own flags " + own);
    }
  }

  /** Dispatch with or without the own flags, and a byte budget no tree here reaches. */
  private static VarkaEmitOptions raised(boolean own) {
    VarkaEmitOptions options = portBase().withMathPortDispatch(true)
        .withMethodByteBudget(1 << 20);
    return own ? ownFlags(options) : options;
  }

  @Test
  @DisplayName("every haversine-shaped tree that fuses answers the row engine's bits, at the "
      + "defaults, under mathPortDispatch and under it with the own flags")
  void fusedTreesAnswerTheRowEngineBitForBit() {
    assumeTheFormsAreBuilt();
    int bad = 0;
    int ran = 0;
    var firstFew = new ArrayList<String>();
    for (Variant v : VARIANTS) {
      for (var entry : configurations().entrySet()) {
        Build build = compile(v.sql(), entry.getValue());
        if (build.projection() == null) {
          continue;
        }
        ran++;
        var found = new ArrayList<String>();
        bad += mismatches(v.sql(), build.projection(), entry.getValue(), BATCHES, found);
        for (String line : found) {
          firstFew.add(v.name() + ", " + entry.getKey() + ": " + line);
        }
      }
    }
    assertTrue(ran > 0, "no tree fused in any configuration");
    assertEquals(0, bad, "mismatches: " + firstFew);
  }

  @Test
  @DisplayName("the five ports in one tree, over the method budget and so interpreted, answer "
      + "the row engine's bits under mathPortDispatch")
  void theFiveFinishesInOneTreeAnswerTheRowEngineBitForBit() {
    assumeTheFormsAreBuilt();
    Variant all = VARIANTS.get(0);
    int bad = 0;
    var firstFew = new ArrayList<String>();
    for (boolean own : new boolean[] {false, true}) {
      VarkaEmitOptions options = raised(own);
      Build build = compile(all.sql(), options);
      assertTrue(build.projection() != null, "own flags " + own + ": " + build.declined());
      bad += mismatches(all.sql(), build.projection(), options, INTERPRETED_BATCHES, firstFew);
    }
    assertEquals(0, bad, "mismatches: " + firstFew);
  }
}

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
import java.lang.foreign.*;
import java.nio.ByteOrder;
import java.util.*;
import jdk.incubator.vector.*;

/**
 * Three ways to run SELECT sum(price * qty) FROM t WHERE city = 'Paris' over Parquet pages: city is
 * dictionary codes packed in w bits, price and qty are plain doubles. No nulls.
 *   base  a scalar loop a value at a time: unpack, look the value up, compare, add
 *   L1    unpack a batch of codes, materialize the values, then a filter-and-sum kernel over them
 *   L2    unpack a batch of codes, then a kernel that compares the codes
 *   L3    one loop: unpack, compare, add, with no batch in between
 * The sum is taken in lanes in L1 to L3 alike, so only the decode differs.
 *
 * Arguments: rows, w, arm, the share of rows that pass, rounds. The arm L3mix runs L3 at every
 * width from 1 to 20 in one JVM.
 */
public final class Levels {
  static final VectorSpecies<Integer> I = IntVector.SPECIES_PREFERRED;
  static final VectorSpecies<Double> D = DoubleVector.SPECIES_PREFERRED;
  static final VectorSpecies<Byte> B = ByteVector.SPECIES_PREFERRED;
  static final int N = I.length(), H = D.length(), BATCH = 4096;
  static final ByteOrder LE = ByteOrder.LITTLE_ENDIAN;

  /** What one width needs: a vector of N codes is N*w bits, N/8*w bytes. */
  static final class Width {
    final int w, step;
    final VectorShuffle<Byte> pick;
    final IntVector shift;
    final int mask;

    Width(int w) {
      this.w = w;
      step = N * w / 8;
      mask = w == 32 ? -1 : (1 << w) - 1;
      int[] p = new int[B.length()];
      int[] s = new int[N];
      // Each lane takes the four bytes its code starts in, then shifts the odd bits away.
      for (int i = 0; i < N; i++) {
        int bit = i * w, first = bit >>> 3;
        s[i] = bit & 7;
        for (int b = 0; b < 4; b++) {
          p[4 * i + b] = Math.min(first + b, B.length() - 1);
        }
      }
      pick = VectorShuffle.fromArray(B, p, 0);
      shift = IntVector.fromArray(I, s, 0);
    }
  }

  static IntVector unpack(MemorySegment packed, long at, Width k) {
    return ByteVector.fromMemorySegment(B, packed, at, LE)
        .rearrange(k.pick)
        .reinterpretAsInts()
        .lanewise(VectorOperators.LSHR, k.shift)
        .and(k.mask);
  }

  static double base(MemorySegment packed, int w, int[] dict, int wanted, MemorySegment p,
      MemorySegment q, int rows) {
    double sum = 0;
    long mask = (1L << w) - 1;
    for (int i = 0; i < rows; i++) {
      long bit = (long) i * w;
      int code = (int) (packed.get(ValueLayout.JAVA_LONG_UNALIGNED, bit >>> 3)
          >>> (bit & 7) & mask);
      if (dict[code] == wanted) {
        sum += p.get(ValueLayout.JAVA_DOUBLE_UNALIGNED, 8L * i)
            * q.get(ValueLayout.JAVA_DOUBLE_UNALIGNED, 8L * i);
      }
    }
    return sum;
  }

  static void unpackBatch(MemorySegment packed, long at, Width k, int[] codes, int rows) {
    for (int i = 0; i < rows; i += N, at += k.step) {
      unpack(packed, at, k).intoArray(codes, i);
    }
  }

  static void lookup(int[] codes, int[] dict, int[] values, int rows) {
    for (int i = 0; i < rows; i += N) {
      IntVector.fromArray(I, dict, 0, codes, i).intoArray(values, i);
    }
  }

  static double kernel(int[] in, int wanted, MemorySegment p, MemorySegment q, long row,
      int rows) {
    DoubleVector sum = DoubleVector.zero(D);
    for (int i = 0; i < rows; i += N) {
      VectorMask<Integer> hit = IntVector.fromArray(I, in, i).compare(VectorOperators.EQ, wanted);
      long at = 8 * (row + i), bits = hit.toLong();
      // A vector of ints has two vectors of doubles' worth of rows.
      sum = add(sum, p, q, at, bits);
      sum = add(sum, p, q, at + 8L * H, bits >>> H);
    }
    return sum.reduceLanes(VectorOperators.ADD);
  }

  static DoubleVector add(DoubleVector sum, MemorySegment p, MemorySegment q, long at,
      long bits) {
    var m = VectorMask.fromLong(D, bits & (1L << H) - 1);
    return sum.add(DoubleVector.fromMemorySegment(D, p, at, LE)
        .mul(DoubleVector.fromMemorySegment(D, q, at, LE)), m);
  }

  static double l1(MemorySegment packed, Width k, int[] dict, int wanted, MemorySegment p,
      MemorySegment q, int rows, int[] codes, int[] values) {
    double sum = 0;
    for (int r = 0; r < rows; r += BATCH) {
      unpackBatch(packed, (long) (r / N) * k.step, k, codes, BATCH);
      lookup(codes, dict, values, BATCH);
      sum += kernel(values, wanted, p, q, r, BATCH);
    }
    return sum;
  }

  static double l2(MemorySegment packed, Width k, int code, MemorySegment p, MemorySegment q,
      int rows, int[] codes) {
    double sum = 0;
    for (int r = 0; r < rows; r += BATCH) {
      unpackBatch(packed, (long) (r / N) * k.step, k, codes, BATCH);
      sum += kernel(codes, code, p, q, r, BATCH);
    }
    return sum;
  }

  static double fused(MemorySegment packed, long from, Width k, int code, MemorySegment p,
      MemorySegment q, long row, int rows) {
    DoubleVector sum = DoubleVector.zero(D);
    for (int i = 0; i < rows; i += N, from += k.step) {
      long bits = unpack(packed, from, k).compare(VectorOperators.EQ, code).toLong(),
          at = 8 * (row + i);
      sum = add(sum, p, q, at, bits);
      sum = add(sum, p, q, at + 8L * H, bits >>> H);
    }
    return sum.reduceLanes(VectorOperators.ADD);
  }

  static double l3(MemorySegment packed, Width k, int code, MemorySegment p, MemorySegment q,
      int rows) {
    double sum = 0;
    for (int r = 0; r < rows; r += BATCH) {
      sum += fused(packed, (long) (r / N) * k.step, k, code, p, q, r, BATCH);
    }
    return sum;
  }

  /**
   * One JVM, one kernel class, every width from 1 to 20 in turn: is the fused loop as fast when
   * the width is data?
   */
  static void mix(int rows, int rounds) {
    var arena = Arena.global();
    var p = arena.allocate(8L * rows, 64);
    var q = arena.allocate(8L * rows, 64);
    var rnd = new SplittableRandom(7);
    for (int i = 0; i < rows; i++) {
      p.setAtIndex(ValueLayout.JAVA_DOUBLE, i, rnd.nextInt(1000));
      q.setAtIndex(ValueLayout.JAVA_DOUBLE, i, rnd.nextInt(10));
    }
    MemorySegment[] packed = new MemorySegment[21];
    double[] expected = new double[21];
    Width[] ks = new Width[21];
    for (int w = 1; w <= 20; w++) {
      ks[w] = new Width(w);
      packed[w] = arena.allocate((long) rows * w / 8 + 128, 64);
      for (int i = 0; i < rows; i++) {
        int c = rnd.nextDouble() < 0.05 ? 1 : rnd.nextInt(1 << w);
        long bit = (long) i * w;
        packed[w].set(ValueLayout.JAVA_LONG_UNALIGNED, bit >>> 3,
            packed[w].get(ValueLayout.JAVA_LONG_UNALIGNED, bit >>> 3) | (long) c << (bit & 7));
        if (c == 1) {
          expected[w] += p.getAtIndex(ValueLayout.JAVA_DOUBLE, i)
              * q.getAtIndex(ValueLayout.JAVA_DOUBLE, i);
        }
      }
    }
    double[][] t = new double[21][rounds];
    // The widths take turns in every round, so no width has the compiled code to itself.
    for (int r = 0; r < rounds; r++) {
      for (int w = 1; w <= 20; w++) {
        long t0 = System.nanoTime();
        double got = l3(packed[w], ks[w], 1, p, q, rows);
        t[w][r] = (System.nanoTime() - t0) / (double) rows;
        if (got != expected[w]) {
          throw new AssertionError("w=" + w);
        }
      }
    }
    var sb = new StringBuilder("L3 all widths in one kernel, lanes=" + N + ", ns/row:");
    for (int w = 1; w <= 20; w++) {
      double[] s = Arrays.copyOfRange(t[w], rounds / 2, rounds);
      Arrays.sort(s);
      sb.append(String.format(Locale.ROOT, " %d:%.3f", w, s[s.length / 2]));
    }
    System.out.println(sb);
  }

  public static void main(String[] a) {
    int rows = Integer.parseInt(a[0]), w = Integer.parseInt(a[1]);
    String arm = a[2];
    double pass = Double.parseDouble(a[3]);
    int rounds = Integer.parseInt(a[4]);
    var arena = Arena.global();
    int card = Math.min(1 << w, 100_000);
    var packed = arena.allocate((long) rows * w / 8 + 128, 64);
    var p = arena.allocate(8L * rows, 64);
    var q = arena.allocate(8L * rows, 64);
    var rnd = new SplittableRandom(7);
    int[] dict = new int[card];
    for (int i = 0; i < card; i++) {
      dict[i] = i * 31 + 5;
    }
    int code = card / 2;
    double expected = 0;
    for (int i = 0; i < rows; i++) {
      int c = rnd.nextDouble() < pass ? code : rnd.nextInt(card);
      long bit = (long) i * w;
      long old = packed.get(ValueLayout.JAVA_LONG_UNALIGNED, bit >>> 3);
      packed.set(ValueLayout.JAVA_LONG_UNALIGNED, bit >>> 3, old | (long) c << (bit & 7));
      double x = rnd.nextInt(1000), y = rnd.nextInt(10);
      p.setAtIndex(ValueLayout.JAVA_DOUBLE, i, x);
      q.setAtIndex(ValueLayout.JAVA_DOUBLE, i, y);
      if (c == code) {
        expected += x * y;
      }
    }
    if (arm.equals("L3mix")) {
      mix(rows, rounds);
      return;
    }
    var k = new Width(w);
    int[] codes = new int[BATCH + N], values = new int[BATCH + N];
    double[] t = new double[rounds];
    long begin = System.nanoTime();
    double settled = -1;
    for (int r = 0; r < rounds; r++) {
      long t0 = System.nanoTime();
      double got = switch (arm) {
        case "base" -> base(packed, w, dict, dict[code], p, q, rows);
        case "L1" -> l1(packed, k, dict, dict[code], p, q, rows, codes, values);
        case "L2" -> l2(packed, k, code, p, q, rows, codes);
        default -> l3(packed, k, code, p, q, rows);
      };
      t[r] = (System.nanoTime() - t0) / (double) rows;
      // Every round of every arm is checked against the sum taken while the data was made.
      if (got != expected) {
        throw new AssertionError(arm + " w=" + w + ": " + got + " is not " + expected);
      }
    }
    // The number reported is the median of the second half of the rounds, after warm-up.
    double[] s = Arrays.copyOfRange(t, rounds / 2, rounds);
    Arrays.sort(s);
    double med = s[s.length / 2], cum = 0;
    int first = 0;
    for (; first < rounds && t[first] > 1.5 * med; first++) {
      cum += t[first] * rows / 1e6;
    }
    System.out.printf(Locale.ROOT,
        "%-4s w=%-2d pass=%.2f rows=%d lanes=%d  %.3f ns/row  first pass %.2f  "
            + "settled after %d passes, %.0f ms%n",
        arm, w, pass, rows, N, med, t[0], first, cum);
  }
}

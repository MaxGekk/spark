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
 * The hard cases of SELECT sum(price * qty) WHERE city = 'Paris': nulls in city (a null takes no
 * code) and runs (Parquet's hybrid of repeated values and packed groups). price and qty have no
 * nulls.
 *   L1    codes to a row-wide array, look the values up, filter and sum
 *   L2    codes to a row-wide array, compare the codes, sum
 *   BIT   codes compared while packed, hits to a bitmap of rows, then a sum over the bitmap
 *   L3    one loop from packed codes to the sum
 *   L3x   L3 that spreads the codes over the nulls with a vector expand, not Long.expand
 *
 * Arguments: shape (packed, nulls<percent>, runs<mean length>), arm, w, pages, rounds.
 */
public final class Hard {
  static final VectorSpecies<Integer> I = IntVector.SPECIES_PREFERRED;
  static final VectorSpecies<Double> D = DoubleVector.SPECIES_PREFERRED;
  static final VectorSpecies<Byte> B = ByteVector.SPECIES_PREFERRED;
  static final int N = I.length(), H = D.length(), BATCH = 4096;
  static final ByteOrder LE = ByteOrder.LITTLE_ENDIAN;
  static final ValueLayout.OfLong L = ValueLayout.JAVA_LONG_UNALIGNED;

  /** Shuffles and shifts of a width for each bit of a byte that a vector of codes can begin at. */
  static final class Width {
    final int w, mask;
    @SuppressWarnings("unchecked")
    final VectorShuffle<Byte>[] pick = new VectorShuffle[8];
    final IntVector[] shift = new IntVector[8];

    Width(int w) {
      this.w = w;
      mask = (1 << w) - 1;
      for (int o = 0; o < 8; o++) {
        int[] p = new int[B.length()], s = new int[N];
        for (int i = 0; i < N; i++) {
          int bit = o + i * w;
          s[i] = bit & 7;
          for (int b = 0; b < 4; b++) {
            p[4 * i + b] = Math.min((bit >>> 3) + b, B.length() - 1);
          }
        }
        pick[o] = VectorShuffle.fromArray(B, p, 0);
        shift[o] = IntVector.fromArray(I, s, 0);
      }
    }
  }

  static IntVector unpack(MemorySegment m, long bit, Width k) {
    int o = (int) bit & 7;
    return ByteVector.fromMemorySegment(B, m, bit >>> 3, LE)
        .rearrange(k.pick[o])
        .reinterpretAsInts()
        .lanewise(VectorOperators.LSHR, k.shift[o])
        .and(k.mask);
  }

  static DoubleVector add(DoubleVector sum, MemorySegment p, MemorySegment q, long at,
      long bits) {
    return sum.add(
        DoubleVector.fromMemorySegment(D, p, at, LE)
            .mul(DoubleVector.fromMemorySegment(D, q, at, LE)),
        VectorMask.fromLong(D, bits & (1L << H) - 1));
  }

  /**
   * A column of codes: runs of {rows with a value, 0 for packed or 1 for repeated, first bit or
   * the code}.
   */
  record Column(MemorySegment packed, long[] runs, MemorySegment valid, boolean nulls,
      int rows) {}

  // ---- L1 and L2: a row-wide array of codes, -1 at a null

  /** The codes of the rows that have a value, one after the other. */
  static int dense(Column c, Width k, int[] out) {
    int n = 0;
    for (int r = 0; r < c.runs.length; r += 3) {
      int len = (int) c.runs[r];
      if (c.runs[r + 1] == 1) {
        fill(out, n, len, (int) c.runs[r + 2]);
      } else {
        unpackRun(c.packed, c.runs[r + 2], k, out, n, len);
      }
      n += len;
    }
    return n;
  }

  static void fill(int[] out, int at, int len, int v) {
    Arrays.fill(out, at, at + len, v);
  }

  static void unpackRun(MemorySegment m, long bit, Width k, int[] out, int at, int len) {
    for (int i = 0; i < len; i += N, bit += (long) N * k.w) {
      unpack(m, bit, k).intoArray(out, at + i);
    }
  }

  static void spread(int[] dense, MemorySegment valid, int[] out, int rows) {
    for (int i = 0, d = 0; i < rows; i += N) {
      long v = valid.get(L, i >>> 3) >>> (i & 7) & (1L << N) - 1;
      var m = VectorMask.fromLong(I, v);
      IntVector.broadcast(I, -1)
          .blend(IntVector.fromArray(I, dense, d).expand(m), m)
          .intoArray(out, i);
      d += Long.bitCount(v);
    }
  }

  static void lookup(int[] codes, int[] dict, int[] values, int rows) {
    for (int i = 0; i < rows; i += N) {
      IntVector.fromArray(I, dict, 0, codes, i).intoArray(values, i);
    }
  }

  static double kernel(int[] in, int wanted, MemorySegment p, MemorySegment q, int rows) {
    DoubleVector sum = DoubleVector.zero(D);
    for (int i = 0; i < rows; i += N) {
      long bits = IntVector.fromArray(I, in, i).compare(VectorOperators.EQ, wanted).toLong(),
          at = 8L * i;
      sum = add(sum, p, q, at, bits);
      sum = add(sum, p, q, at + 8L * H, bits >>> H);
    }
    return sum.reduceLanes(VectorOperators.ADD);
  }

  // ---- BIT: hits of the values that are there, a long at a time, spread to rows by the
  // validity bits

  static void hitsOfRun(MemorySegment m, long bit, Width k, int code, long[] hits, int at,
      int len) {
    for (int i = 0; i < len; i += N, bit += (long) N * k.w) {
      long h = unpack(m, bit, k).compare(VectorOperators.EQ, code).toLong();
      int left = len - i;
      if (left < N) {
        h &= (1L << left) - 1;
      }
      int pos = at + i, s = pos & 63;
      hits[pos >>> 6] |= h << s;
      // The group's bits may straddle two words of the bitmap.
      if (s > 64 - N) {
        hits[(pos >>> 6) + 1] |= h >>> 64 - s;
      }
    }
  }

  /** Sets the bits from, inclusive, to, exclusive: a repeated run of the wanted code. */
  static void ones(long[] hits, int from, int to) {
    if (from == to) {
      return;
    }
    int a = from >>> 6, b = to - 1 >>> 6;
    long first = -1L << from, last = -1L >>> -to;
    if (a == b) {
      hits[a] |= first & last;
      return;
    }
    hits[a] |= first;
    Arrays.fill(hits, a + 1, b, -1L);
    hits[b] |= last;
  }

  static void hits(Column c, Width k, int code, long[] hits) {
    Arrays.fill(hits, 0);
    int n = 0;
    for (int r = 0; r < c.runs.length; r += 3) {
      int len = (int) c.runs[r];
      if (c.runs[r + 1] == 1) {
        if (c.runs[r + 2] == code) {
          ones(hits, n, n + len);
        }
      } else {
        hitsOfRun(c.packed, c.runs[r + 2], k, code, hits, n, len);
      }
      n += len;
    }
  }

  static void toRows(long[] hits, MemorySegment valid, long[] out, int rows) {
    int d = 0;
    for (int w = 0; w < rows >>> 6; w++) {
      long v = valid.get(L, 8L * w);
      int s = d & 63;
      long h = hits[d >>> 6] >>> s;
      if (s != 0) {
        h |= hits[(d >>> 6) + 1] << 64 - s;
      }
      out[w] = Long.expand(h, v);
      d += Long.bitCount(v);
    }
  }

  static double sumOver(long[] hits, MemorySegment p, MemorySegment q, int rows) {
    DoubleVector sum = DoubleVector.zero(D);
    for (int w = 0; w < rows >>> 6; w++) {
      long h = hits[w];
      if (h == 0) {
        continue;
      }
      for (int i = 0; i < 64; i += H, h >>>= H) {
        sum = add(sum, p, q, 8L * (64L * w + i), h);
      }
    }
    return sum.reduceLanes(VectorOperators.ADD);
  }

  // ---- L3: no array and no bitmap; a repeated value skips or takes its rows whole

  static double fused(Column c, Width k, int code, MemorySegment p, MemorySegment q) {
    return c.nulls ? fusedNulls(c, k, code, p, q) : fusedRuns(c, k, code, p, q);
  }

  static double fusedRuns(Column c, Width k, int code, MemorySegment p, MemorySegment q) {
    double sum = 0;
    int row = 0;
    for (int r = 0; r < c.runs.length; r += 3) {
      int len = (int) c.runs[r];
      if (c.runs[r + 1] == 1) {
        if (c.runs[r + 2] == code) {
          sum += all(p, q, row, len);
        }
      } else {
        sum += packedRun(c.packed, c.runs[r + 2], k, code, p, q, row, len);
      }
      row += len;
    }
    return sum;
  }

  static double all(MemorySegment p, MemorySegment q, int row, int len) {
    DoubleVector sum = DoubleVector.zero(D);
    for (int i = 0; i < len; i += H) {
      sum = add(sum, p, q, 8L * (row + i), len - i < H ? (1L << len - i) - 1 : -1L);
    }
    return sum.reduceLanes(VectorOperators.ADD);
  }

  static double packedRun(MemorySegment m, long bit, Width k, int code, MemorySegment p,
      MemorySegment q, int row, int len) {
    DoubleVector sum = DoubleVector.zero(D);
    for (int i = 0; i < len; i += N, bit += (long) N * k.w) {
      long h = unpack(m, bit, k).compare(VectorOperators.EQ, code).toLong(), at = 8L * (row + i);
      if (len - i < N) {
        h &= (1L << len - i) - 1;
      }
      sum = add(sum, p, q, at, h);
      sum = add(sum, p, q, at + 8L * H, h >>> H);
    }
    return sum.reduceLanes(VectorOperators.ADD);
  }

  /**
   * With nulls: one packed run only here; a vector of rows takes as many codes as it has valid
   * rows.
   */
  static double fusedNulls(Column c, Width k, int code, MemorySegment p, MemorySegment q) {
    DoubleVector sum = DoubleVector.zero(D);
    long bit = c.runs[2];
    for (int i = 0; i < c.rows; i += N) {
      long v = c.valid.get(L, i >>> 3) >>> (i & 7) & (1L << N) - 1,
          h = Long.expand(unpack(c.packed, bit, k).compare(VectorOperators.EQ, code).toLong(), v),
          at = 8L * i;
      sum = add(sum, p, q, at, h);
      sum = add(sum, p, q, at + 8L * H, h >>> H);
      bit += (long) Long.bitCount(v) * k.w;
    }
    return sum.reduceLanes(VectorOperators.ADD);
  }

  /** L3 with nulls by the vector expand instead of Long.expand. */
  static double fusedExpand(Column c, Width k, int code, MemorySegment p, MemorySegment q) {
    DoubleVector sum = DoubleVector.zero(D);
    long bit = c.runs[2];
    for (int i = 0; i < c.rows; i += N) {
      long v = c.valid.get(L, i >>> 3) >>> (i & 7) & (1L << N) - 1, at = 8L * i;
      var m = VectorMask.fromLong(I, v);
      // The lanes of null rows hold nothing, so their hits are cleared by the validity bits.
      long h = unpack(c.packed, bit, k).expand(m).compare(VectorOperators.EQ, code).toLong() & v;
      sum = add(sum, p, q, at, h);
      sum = add(sum, p, q, at + 8L * H, h >>> H);
      bit += (long) Long.bitCount(v) * k.w;
    }
    return sum.reduceLanes(VectorOperators.ADD);
  }

  public static void main(String[] a) {
    String shape = a[0], arm = a[1];
    int w = Integer.parseInt(a[2]), pages = Integer.parseInt(a[3]),
        rounds = Integer.parseInt(a[4]);
    var arena = Arena.global();
    var rnd = new SplittableRandom(11);
    int card = Math.min(1 << w, 100_000), code = card / 2;
    var k = new Width(w);
    int[] dict = new int[card];
    for (int i = 0; i < card; i++) {
      dict[i] = i * 31 + 5;
    }
    Column[] cs = new Column[pages];
    MemorySegment[] p = new MemorySegment[pages], q = new MemorySegment[pages];
    double[] want = new double[pages];
    double nullShare = shape.startsWith("nulls")
        ? Integer.parseInt(shape.substring(5)) / 100.0 : 0;
    int mean = shape.startsWith("runs") ? Integer.parseInt(shape.substring(4)) : 0;
    for (int g = 0; g < pages; g++) {
      p[g] = arena.allocate(8L * BATCH + 128, 64);
      q[g] = arena.allocate(8L * BATCH + 128, 64);
      var packed = arena.allocate((long) BATCH * w / 8 + 256, 64);
      var valid = arena.allocate(BATCH / 8 + 64, 64);
      // A code a row, -1 for a null; about 1 value in 20 is the wanted code.
      int[] rowsCode = new int[BATCH];
      var dense = new ArrayList<Integer>();
      if (mean == 0) {
        for (int i = 0; i < BATCH; i++) {
          rowsCode[i] = rnd.nextDouble() < nullShare ? -1
              : rnd.nextDouble() < 0.05 ? code : rnd.nextInt(card);
        }
      } else {
        for (int i = 0; i < BATCH; ) {
          int len = 1 + rnd.nextInt(2 * mean),
              v = rnd.nextDouble() < 0.05 ? code : rnd.nextInt(card);
          for (int j = 0; j < len && i < BATCH; j++) {
            rowsCode[i++] = v;
          }
        }
      }
      for (int i = 0; i < BATCH; i++) {
        double x = rnd.nextInt(1000), y = rnd.nextInt(10);
        p[g].setAtIndex(ValueLayout.JAVA_DOUBLE, i, x);
        q[g].setAtIndex(ValueLayout.JAVA_DOUBLE, i, y);
        if (rowsCode[i] >= 0) {
          valid.set(ValueLayout.JAVA_BYTE, i >>> 3,
              (byte) (valid.get(ValueLayout.JAVA_BYTE, i >>> 3) | 1 << (i & 7)));
          dense.add(rowsCode[i]);
          if (rowsCode[i] == code) {
            want[g] += x * y;
          }
        }
      }
      // Parquet's hybrid as its writers make it: 8 or more repeats are a run, the rest packed in
      // groups of 8.
      var runs = new ArrayList<Long>();
      long bit = 0;
      int n = dense.size(), i = 0, open = -1;
      while (i < n) {
        int j = i;
        while (j < n && dense.get(j).equals(dense.get(i))) {
          j++;
        }
        int packedSoFar = open < 0 ? 0 : (int) (long) runs.get(open);
        if (mean > 0 && j - i >= 8 && packedSoFar % 8 == 0) {
          runs.add((long) (j - i));
          runs.add(1L);
          runs.add((long) dense.get(i));
          open = -1;
          i = j;
          continue;
        }
        if (open < 0) {
          // A packed run starts on a byte boundary; open is the place of its length.
          bit = bit + 7 & ~7L;
          open = runs.size();
          runs.add(0L);
          runs.add(0L);
          runs.add(bit);
        }
        packed.set(L, bit >>> 3, packed.get(L, bit >>> 3) | (long) dense.get(i) << (bit & 7));
        bit += w;
        runs.set(open, runs.get(open) + 1);
        i++;
      }
      cs[g] = new Column(packed, runs.stream().mapToLong(Long::longValue).toArray(), valid,
          nullShare > 0, BATCH);
    }
    int[] d = new int[BATCH + 64], codes = new int[BATCH + 64], values = new int[BATCH + 64];
    long[] h = new long[BATCH / 64 + 2], hr = new long[BATCH / 64 + 2];
    int[] dictN = Arrays.copyOf(dict, card + 1);
    double[] t = new double[rounds];
    double runsPage = 0;
    for (var c : cs) {
      runsPage += c.runs.length / 3.0 / pages;
    }
    for (int r = 0; r < rounds; r++) {
      long t0 = System.nanoTime();
      for (int g = 0; g < pages; g++) {
        var c = cs[g];
        double got;
        switch (arm) {
          case "L1", "L2" -> {
            int[] in = c.nulls ? d : codes;
            dense(c, k, in);
            if (c.nulls) {
              spread(d, c.valid, codes, BATCH);
            }
            if (arm.equals("L2")) {
              got = kernel(codes, code, p[g], q[g], BATCH);
            } else {
              clean(codes, card, BATCH);
              lookup(codes, dictN, values, BATCH);
              got = kernel(values, dict[code], p[g], q[g], BATCH);
            }
          }
          case "BIT" -> {
            hits(c, k, code, h);
            long[] out = h;
            if (c.nulls) {
              toRows(h, c.valid, hr, BATCH);
              out = hr;
            }
            got = sumOver(out, p[g], q[g], BATCH);
          }
          case "L3x" -> got = c.nulls
              ? fusedExpand(c, k, code, p[g], q[g]) : fusedRuns(c, k, code, p[g], q[g]);
          default -> got = fused(c, k, code, p[g], q[g]);
        }
        // Every page of every round is checked against the sum taken while it was made.
        if (got != want[g]) {
          throw new AssertionError(
              shape + " " + arm + " page " + g + ": " + got + " is not " + want[g]);
        }
      }
      t[r] = (System.nanoTime() - t0) / (double) ((long) BATCH * pages);
    }
    // The number reported is the median of the second half of the rounds, after warm-up.
    double[] s = Arrays.copyOfRange(t, rounds / 2, rounds);
    Arrays.sort(s);
    System.out.printf(Locale.ROOT, "%d %s %s w=%d runs/page=%.0f %.3f%n", B.vectorBitSize(),
        shape, arm, w, runsPage, s[s.length / 2]);
  }

  /** A null's code, -1, reads the spare entry of the dictionary. */
  static void clean(int[] codes, int spare, int rows) {
    for (int i = 0; i < rows; i += N) {
      var v = IntVector.fromArray(I, codes, i);
      v.blend(spare, v.compare(VectorOperators.LT, 0)).intoArray(codes, i);
    }
  }
}

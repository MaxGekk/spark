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
import java.nio.file.*;
import java.util.*;
import jdk.incubator.vector.*;

/**
 * Snap's decoder again, to see its warm-up: the time of chosen passes over one column's pages, and
 * what the thread allocates once warm. The output is not compared here; Snap does that.
 *
 * Arguments: the directory of pages that pages.py wrote, a column's name, passes.
 */
public final class Warm {
  static final ValueLayout.OfByte B = ValueLayout.JAVA_BYTE;
  static final ValueLayout.OfInt I =
      ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
  static final ValueLayout.OfLong L =
      ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
  static final VectorSpecies<Byte> V = ByteVector.SPECIES_256;
  static final int W = 32;
  static final ByteOrder LE = ByteOrder.LITTLE_ENDIAN;

  /** out needs 64 spare bytes after its end, in needs 64 readable ones. Returns bytes written. */
  static long decode(MemorySegment in, long at, long size, MemorySegment out, long to) {
    long end = at + size, total = 0;
    int s = 0, b;
    // The preamble is the output length as a varint.
    do {
      b = in.get(B, at++);
      total |= (long) (b & 127) << s;
      s += 7;
    } while (b < 0);
    long o = to, stop = to + total;
    while (at < end) {
      // The low two bits of a tag say what follows: 0 a literal, 1 to 3 a copy.
      int tag = in.get(B, at) & 255, len;
      long off;
      if ((tag & 3) == 0) {
        len = (tag >>> 2) + 1;
        at++;
        if (len > 60) {
          int n = len - 60;
          len = (in.get(I, at) & (int) (0xFFFFFFFFL >>> 32 - 8 * n)) + 1;
          at += n;
          if (len <= 0) {
            throw new IllegalStateException("literal");
          }
        }
        if (o + len > stop || at + len > end) {
          throw new IllegalStateException("literal past the end");
        }
        // Whole vectors may write past the literal's end, hence the spare bytes.
        ByteVector.fromMemorySegment(V, in, at, LE).intoMemorySegment(out, o, LE);
        if (len > W) {
          if (len > 256) {
            MemorySegment.copy(in, at + W, out, o + W, len - W);
          } else {
            for (int i = W; i < len; i += W) {
              ByteVector.fromMemorySegment(V, in, at + i, LE).intoMemorySegment(out, o + i, LE);
            }
          }
        }
        at += len;
        o += len;
        continue;
      }
      if ((tag & 3) == 1) {
        len = (tag >>> 2 & 7) + 4;
        off = (tag & 0xE0) << 3 | in.get(B, at + 1) & 255;
        at += 2;
      } else if ((tag & 3) == 2) {
        len = (tag >>> 2) + 1;
        off = in.get(I, at + 1) & 0xFFFF;
        at += 3;
      } else {
        len = (tag >>> 2) + 1;
        off = in.get(I, at + 1) & 0xFFFFFFFFL;
        at += 5;
      }
      long f = o - off;
      if (off == 0 || f < to || o + len > stop) {
        throw new IllegalStateException("copy out of bounds");
      }
      // A copy may overlap its own output, so the step must not exceed the offset.
      if (off >= W) {
        ByteVector.fromMemorySegment(V, out, f, LE).intoMemorySegment(out, o, LE);
        if (len > W) {
          ByteVector.fromMemorySegment(V, out, f + W, LE).intoMemorySegment(out, o + W, LE);
        }
      } else if (off >= 8) {
        for (int i = 0; i < len; i += 8) {
          out.set(L, o + i, out.get(L, f + i));
        }
      } else {
        for (int i = 0; i < len; i++) {
          out.set(B, o + i, out.get(B, f + i));
        }
      }
      o += len;
    }
    if (o != stop) {
      throw new IllegalStateException("short");
    }
    return total;
  }

  public static void main(String[] a) throws Exception {
    var ar = Arena.global();
    int rounds = Integer.parseInt(a[2]);
    var bean = (com.sun.management.ThreadMXBean)
        java.lang.management.ManagementFactory.getThreadMXBean();
    byte[] z = Files.readAllBytes(Path.of(a[0], a[1] + ".sz"));
    var idx = Files.readAllLines(Path.of(a[0], a[1] + ".idx"));
    int[] c = idx.stream()
        .mapToInt(l -> Integer.parseInt(l.substring(0, l.indexOf(' '))))
        .toArray();
    var in = ar.allocate(z.length + 128, 64);
    MemorySegment.copy(z, 0, in, B, 0, z.length);
    var out = ar.allocate((1 << 20) + 128, 64);
    double[] t = new double[rounds];
    long b0 = 0;
    for (int r = 0; r < rounds; r++) {
      // Allocation is counted over the second half only, after warm-up.
      if (r == rounds / 2) {
        b0 = bean.getCurrentThreadAllocatedBytes();
      }
      long t0 = System.nanoTime(), p = 0;
      for (int n : c) {
        decode(in, p, n, out, 0);
        p += n;
      }
      t[r] = (System.nanoTime() - t0) / 1e6;
    }
    long alloc = bean.getCurrentThreadAllocatedBytes() - b0;
    var o = new StringBuilder(a[1] + " ms by pass:");
    // Each entry is the median of a window that starts at the pass and grows with it.
    for (int r : new int[] {0, 1, 2, 5, 10, 20, 50, 100, 300, 600, 1200}) {
      if (r < rounds) {
        double[] w = Arrays.copyOfRange(t, r, Math.min(rounds, r + Math.max(1, r / 5)));
        Arrays.sort(w);
        o.append(String.format(Locale.ROOT, " %d:%.1f", r, w[w.length / 2]));
      }
    }
    double[] h = Arrays.copyOfRange(t, rounds / 2, rounds);
    Arrays.sort(h);
    System.out.printf(Locale.ROOT,
        "%s | second half median %.2f min %.2f | allocated %d bytes a pass%n",
        o, h[h.length / 2], h[0], alloc / (rounds - rounds / 2));
  }
}

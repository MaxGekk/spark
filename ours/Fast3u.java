import java.lang.foreign.*; import java.nio.ByteOrder; import java.nio.file.*; import java.util.*; import jdk.incubator.vector.*;
/** Snappy without a branch per piece: a table gives length and kind, and 64 bytes are always copied. */
public final class Fast3u {
  static final ValueLayout.OfByte B = ValueLayout.JAVA_BYTE;
  static final ValueLayout.OfInt I = ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
  static final ValueLayout.OfLong L = ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
  static final VectorSpecies<Byte> V = ByteVector.SPECIES_256; static final ByteOrder LE = ByteOrder.LITTLE_ENDIAN;
  static final MemorySegment ALL = MemorySegment.ofAddress(0).reinterpret(Long.MAX_VALUE);
  /** For each tag: length (bits 0-6), bytes after the tag to step over (8-15), literal (16), slow (17), offset's high bits (32-42), mask of the offset's low bits (43-...). */
  static final long[] T = new long[256]; static final long[] M = {0, 0xFF, 0xFFFF, 0, 0xFFFFFFFFL};
  static { for (int t = 0; t < 256; t++) { int k = t & 3, len, step; long hi = 0; boolean slow = false;
    if (k == 0) { len = (t >>> 2) + 1; step = 0; slow = len > 60; } else if (k == 1) { len = (t >>> 2 & 7) + 4; step = 1; hi = (long) (t & 0xE0) << 3; } else if (k == 2) { len = (t >>> 2) + 1; step = 2; } else { len = (t >>> 2) + 1; step = 4; }
    T[t] = len | (long) step << 8 | (k == 0 ? 1L << 16 : 0) | (slow ? 1L << 17 : 0) | hi << 32; } }
  @SuppressWarnings("unchecked") static final VectorShuffle<Byte>[] P0 = new VectorShuffle[32], P1 = new VectorShuffle[32];
  static { for (int d = 1; d < 32; d++) { int[] x = new int[32], y = new int[32]; for (int i = 0; i < 32; i++) { x[i] = i % d; y[i] = (i + 32) % d; } P0[d] = VectorShuffle.fromArray(V, x, 0); P1[d] = VectorShuffle.fromArray(V, y, 0); } }
  static final sun.misc.Unsafe U; static { try { var f = sun.misc.Unsafe.class.getDeclaredField("theUnsafe"); f.setAccessible(true); U = (sun.misc.Unsafe) f.get(null); } catch (Exception e) { throw new Error(e); } }
  static void copy16(long f, long t) { long a = U.getLong(f), b = U.getLong(f + 8); U.putLong(t, a); U.putLong(t + 8, b); }
  static void copy32(long f, long t) { ByteVector.fromMemorySegment(V, ALL, f, LE).intoMemorySegment(ALL, t, LE); }
  static long decode(long at, long size, long to) {
    long end = at + size, total = 0; int s = 0, b; do { b = ALL.get(B, at++); total |= (long) (b & 127) << s; s += 7; } while (b < 0);
    long o = to, stop = to + total; long[] tab = T, masks = M;
    while (true) {
      while (at < end - 80 && o < stop - 80) {
        long e = tab[U.getByte(at) & 255], len = e & 127, step = e >>> 8 & 7, lit = -(e >>> 16 & 1);
        long off = (e >>> 32) + (U.getInt(at + 1) & masks[(int) step]);
        long from = at + 1 & lit | o - off & ~lit;
        if (((e >>> 17 & 1) | (off - 1 & ~lit) >>> 63 | (from - to & ~lit) >>> 63) != 0) break;
        if ((off - 16 & ~lit) >= 0) { copy16(from, o); if (len > 16) { copy16(from + 16, o + 16); copy16(from + 32, o + 32); copy16(from + 48, o + 48); } }
        else { var v = ByteVector.fromMemorySegment(V, ALL, from, LE); v.rearrange(P0[(int) off]).intoMemorySegment(ALL, o, LE); if (len > 32) v.rearrange(P1[(int) off]).intoMemorySegment(ALL, o + 32, LE); } o += len; at += 1 + step + (len & lit);
      }
      if (at >= end) break;
      int tag = ALL.get(B, at) & 255, len; long off;                       // one piece the plain way
      if ((tag & 3) == 0) { len = (tag >>> 2) + 1; at++; if (len > 60) { int n = len - 60; len = (ALL.get(I, at) & (int) (0xFFFFFFFFL >>> 32 - 8 * n)) + 1; at += n; }
        if (len <= 0 || o + len > stop || at + len > end) throw new IllegalStateException("literal"); MemorySegment.copy(ALL, at, ALL, o, len); at += len; o += len; continue; }
      if ((tag & 3) == 1) { len = (tag >>> 2 & 7) + 4; off = (tag & 0xE0) << 3 | ALL.get(B, at + 1) & 255; at += 2; }
      else if ((tag & 3) == 2) { len = (tag >>> 2) + 1; off = ALL.get(I, at + 1) & 0xFFFF; at += 3; } else { len = (tag >>> 2) + 1; off = ALL.get(I, at + 1) & 0xFFFFFFFFL; at += 5; }
      long f = o - off; if (off == 0 || f < to || o + len > stop) throw new IllegalStateException("copy");
      if (off >= 8 && o + len + 8 <= stop) for (int i = 0; i < len; i += 8) ALL.set(L, o + i, ALL.get(L, f + i)); else for (int i = 0; i < len; i++) ALL.set(B, o + i, ALL.get(B, f + i));
      o += len;
    }
    if (o != stop) throw new IllegalStateException("short"); return total;
  }
  public static void main(String[] a) throws Exception {
    var ar = Arena.global(); int rounds = Integer.parseInt(a[2]); byte[] z = Files.readAllBytes(Path.of(a[0], a[1] + ".sz")), raw = Files.readAllBytes(Path.of(a[0], a[1] + ".raw")); var idx = Files.readAllLines(Path.of(a[0], a[1] + ".idx")).stream().map(l -> Arrays.stream(l.split(" ")).mapToInt(Integer::parseInt).toArray()).toList();
    var in = ar.allocate(z.length + 128, 64); MemorySegment.copy(z, 0, in, B, 0, z.length); var out = ar.allocate((1 << 20) + 128, 64); double[] t = new double[rounds];
    for (int r = 0; r < rounds; r++) { long t0 = System.nanoTime(), p = in.address(); for (int[] c : idx) { if (a[3].equals("table")) decode(p, c[0], out.address()); else org.xerial.snappy.Snappy.rawUncompress(p, c[0], out.address()); p += c[0]; } t[r] = (System.nanoTime() - t0) / 1e6; }
    long p = in.address(), q = 0; for (int[] c : idx) { out.fill((byte) 0); if (a[3].equals("table")) decode(p, c[0], out.address()); else org.xerial.snappy.Snappy.rawUncompress(p, c[0], out.address()); if (MemorySegment.mismatch(out, 0, c[1], MemorySegment.ofArray(raw), q, q + c[1]) != -1) throw new AssertionError("wrong bytes"); p += c[0]; q += c[1]; }
    double[] h = Arrays.copyOfRange(t, rounds / 2, rounds); Arrays.sort(h); System.out.printf(Locale.ROOT, "%-14s %-7s %5.2f GB/s (%.2f-%.2f)%n", a[1], a[3], raw.length / h[h.length / 2] / 1e6, raw.length / h[h.length - 1] / 1e6, raw.length / h[0] / 1e6);
  }
}

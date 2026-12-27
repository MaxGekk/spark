import java.lang.foreign.*; import java.nio.*; import java.nio.file.*; import java.util.*; import jdk.incubator.vector.*;
/** LZ4 blocks in Java: 32 bytes copied whatever the length, near repeats by a byte shuffle. */
public final class Lz4u {
  static final ValueLayout.OfByte B = ValueLayout.JAVA_BYTE; static final ByteOrder LE = ByteOrder.LITTLE_ENDIAN;
  static final ValueLayout.OfShort S = ValueLayout.JAVA_SHORT_UNALIGNED.withOrder(LE);
  static final VectorSpecies<Byte> V = ByteVector.SPECIES_256; static final MemorySegment ALL = MemorySegment.ofAddress(0).reinterpret(Long.MAX_VALUE);
  @SuppressWarnings("unchecked") static final VectorShuffle<Byte>[] P = new VectorShuffle[32]; static final int[] STEP = new int[32];
  static { for (int d = 1; d < 32; d++) { int[] x = new int[32]; for (int i = 0; i < 32; i++) x[i] = i % d; P[d] = VectorShuffle.fromArray(V, x, 0); STEP[d] = 32 / d * d; } }
  static final sun.misc.Unsafe U; static { try { var f = sun.misc.Unsafe.class.getDeclaredField("theUnsafe"); f.setAccessible(true); U = (sun.misc.Unsafe) f.get(null); } catch (Exception e) { throw new Error(e); } }
  static final ValueLayout.OfLong L8 = ValueLayout.JAVA_LONG_UNALIGNED.withOrder(LE);
  static void copy8(long f, long t) { U.putLong(t, U.getLong(f)); }
  static void copy32(long f, long t) { ByteVector.fromMemorySegment(V, ALL, f, LE).intoMemorySegment(ALL, t, LE); }
  static IllegalStateException bad(String s) { return new IllegalStateException(s); }
  static long decode(long at, long size, long to, long cap) {
    long end = at + size, stop = to + cap, o = to;
    while (true) {
      // Short pieces: at most 14 literals and a match of at most 18 bytes from 32 or more back. One test, almost always the same.
      while (at + 64 <= end && o + 96 <= stop) {
        int t = U.getByte(at) & 255; long l = t >>> 4, m = (t & 15) + 4, d = U.getShort(at + 1 + l) & 0xFFFF, f = o + l - d;
        if ((14 - l | 18 - m | d - 8 | f - to) < 0) break;
        copy8(at + 1, o); copy8(at + 9, o + 8); long w = o + l; copy8(f, w); copy8(f + 8, w + 8); U.putShort(w + 16, U.getShort(f + 16)); o = w + m; at += 3 + l;
      }
      if (at >= end) throw bad("no token");
      int tag = ALL.get(B, at++) & 255; long lit = tag >>> 4, len = (tag & 15) + 4;
      if (lit < 15 && at + 48 <= end && o + 96 <= stop) { copy32(at, o); }         // 14 literals at most, room for them and a short match
      else {
        if (lit == 15) { int b; do { if (at >= end) throw bad("length"); b = ALL.get(B, at++) & 255; lit += b; } while (b == 255); }
        if (lit > end - at || lit > stop - o) throw bad("literals");
        if (at + lit + 32 <= end && o + lit + 32 <= stop) for (long i = 0; i < lit; i += 32) copy32(at + i, o + i); else MemorySegment.copy(ALL, at, ALL, o, lit);
        if (at + lit == end) return o + lit - to;
        if (at + lit + 2 > end) throw bad("offset");
      }
      at += lit; o += lit; long off = ALL.get(S, at) & 0xFFFF, from = o - off; at += 2;
      if (off == 0 || from < to) throw bad("offset");
      if (len == 19) { int b; do { if (at >= end) throw bad("length"); b = ALL.get(B, at++) & 255; len += b; } while (b == 255); }
      if (len + 32 <= stop - o) {
        if (off >= 32) { copy32(from, o); for (long i = 32; i < len; i += 32) copy32(from + i, o + i); }
        else { var v = ByteVector.fromMemorySegment(V, ALL, from, LE).rearrange(P[(int) off]); v.intoMemorySegment(ALL, o, LE); int st = STEP[(int) off]; for (long i = st; i < len; i += st) v.intoMemorySegment(ALL, o + i, LE); }
      } else { if (len > stop - o) throw bad("match"); for (long i = 0; i < len; i++) ALL.set(B, o + i, ALL.get(B, from + i)); }
      o += len;
    }
  }
  public static void main(String[] a) throws Exception {
    var ar = Arena.global(); int rounds = Integer.parseInt(a[2]); boolean java = a[3].equals("java"); byte[] z = Files.readAllBytes(Path.of(a[0], a[1] + ".lz4_raw")), raw = Files.readAllBytes(Path.of(a[0], a[1] + ".raw")); var idx = Files.readAllLines(Path.of(a[0], a[1] + ".lz4_raw.idx")).stream().map(l -> Arrays.stream(l.split(" ")).mapToInt(Integer::parseInt).toArray()).toList();
    var in = ar.allocate(z.length, 64); MemorySegment.copy(z, 0, in, B, 0, z.length); var out = ar.allocate(1 << 20, 64); var ib = in.asByteBuffer(); var ob = out.asByteBuffer(); var nat = net.jpountz.lz4.LZ4Factory.nativeInstance().safeDecompressor(); double[] t = new double[rounds];
    for (int r = 0; r < rounds; r++) { long t0 = System.nanoTime(); int p = 0; for (int[] c : idx) { if (java) decode(in.address() + p, c[0], out.address(), c[1]); else nat.decompress(ib, p, c[0], ob, 0, c[1]); p += c[0]; } t[r] = (System.nanoTime() - t0) / 1e6; }
    int p = 0; long q = 0; for (int[] c : idx) { out.fill((byte) 0); long n = java ? decode(in.address() + p, c[0], out.address(), c[1]) : nat.decompress(ib, p, c[0], ob, 0, c[1]); if (n != c[1] || MemorySegment.mismatch(out, 0, c[1], MemorySegment.ofArray(raw), q, q + c[1]) != -1) throw new AssertionError("wrong bytes"); p += c[0]; q += c[1]; }
    double[] h = Arrays.copyOfRange(t, rounds / 2, rounds); Arrays.sort(h); System.out.printf(Locale.ROOT, "%-14s %-7s %5.2f GB/s (%.2f-%.2f) first %.0f ms%n", a[1], a[3], raw.length / h[h.length / 2] / 1e6, raw.length / h[h.length - 1] / 1e6, raw.length / h[0] / 1e6, t[0]);
  }
}

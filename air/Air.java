import java.lang.foreign.*; import java.nio.*; import java.nio.file.*; import java.util.*;
/** Native libraries against aircompressor's Java, all writing into the memory of one MemorySegment. */
public final class Air {
  interface D { void run(ByteBuffer in, int at, int n, ByteBuffer out, int m) throws Exception; }
  public static void main(String[] a) throws Exception {
    String dir = a[0], col = a[1], codec = a[2]; int rounds = Integer.parseInt(a[3]); var ar = Arena.global();
    byte[] z = Files.readAllBytes(Path.of(dir, col + "." + codec)), raw = Files.readAllBytes(Path.of(dir, col + ".raw")); var idx = Files.readAllLines(Path.of(dir, col + "." + codec + ".idx")).stream().map(l -> Arrays.stream(l.split(" ")).mapToInt(Integer::parseInt).toArray()).toList();
    var in = ar.allocate(z.length + 128, 64); MemorySegment.copy(z, 0, in, ValueLayout.JAVA_BYTE, 0, z.length); var out = ar.allocate((1 << 20) + 128, 64); var ib = in.asByteBuffer(); var ob = out.asByteBuffer();
    io.airlift.compress.Decompressor air = switch (codec) { case "snappy" -> new io.airlift.compress.snappy.SnappyDecompressor(); case "zstd" -> new io.airlift.compress.zstd.ZstdDecompressor(); default -> new io.airlift.compress.lz4.Lz4Decompressor(); };
    D nat = switch (codec) {
      case "snappy" -> (i, p, n, o, m) -> { i.limit(p + n).position(p); o.clear(); org.xerial.snappy.Snappy.uncompress(i, o); i.clear(); };
      case "zstd" -> (i, p, n, o, m) -> { long r = com.github.luben.zstd.Zstd.decompressDirectByteBuffer(o, 0, m, i, p, n); if (r != m) throw new IllegalStateException("zstd " + r); };
      default -> { var l = net.jpountz.lz4.LZ4Factory.nativeInstance().safeDecompressor(); yield (i, p, n, o, m) -> l.decompress(i, p, n, o, 0, m); } };
    D jav = (i, p, n, o, m) -> { i.limit(p + n).position(p); o.clear().limit(m + 0); air.decompress(i, o); i.clear(); o.clear(); };
    var arms = new LinkedHashMap<String, D>(); if (a[4].equals("native")) arms.put("native", nat); else arms.put("aircompressor", jav);
    for (var e : arms.entrySet()) { double[] t = new double[rounds];
      for (int r = 0; r < rounds; r++) { long t0 = System.nanoTime(); int p = 0; for (int[] c : idx) { e.getValue().run(ib, p, c[0], ob, c[1]); p += c[0]; } t[r] = (System.nanoTime() - t0) / 1e6; }
      int p = 0; long q = 0; for (int[] c : idx) { out.fill((byte) 0); e.getValue().run(ib, p, c[0], ob, c[1]); if (MemorySegment.mismatch(out, 0, c[1], MemorySegment.ofArray(raw), q, q + c[1]) != -1) throw new AssertionError("wrong bytes"); p += c[0]; q += c[1]; }
      double[] h = Arrays.copyOfRange(t, rounds / 2, rounds); Arrays.sort(h); System.out.printf(Locale.ROOT, "%-7s %-14s %-13s ratio %5.2f %6.2f GB/s (best %.2f)  first pass %.1f ms, warm %.2f ms%n", codec, col, e.getKey(), raw.length / (double) z.length, raw.length / h[h.length / 2] / 1e6, raw.length / h[0] / 1e6, t[0], h[h.length / 2]); }
  }
}

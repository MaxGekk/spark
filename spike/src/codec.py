# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""What decompressing costs per row, for pages like those of a sales table, on one core."""

import statistics as st
import time

import numpy as np
import pyarrow as pa

N = 1_000_000
g = np.random.default_rng(11)


def pack(c, w):
    """The codes c packed in w bits each, low bit first, as Parquet packs them."""
    bits = ((c[:, None] >> np.arange(w)) & 1).astype(np.uint8)
    return np.packbits(bits, bitorder="little").tobytes()


zipf = np.minimum(g.zipf(1.3, N) - 1, 8191)
# The order of the entries is the order of the draws from g.
cols = {
    "codes, 13 bits, even": pack(g.integers(0, 8192, N), 13),
    "codes, 13 bits, skewed": pack(zipf, 13),
    "codes, 6 bits, even": pack(g.integers(0, 50, N), 6),
    "plain double, cents": (g.integers(100, 10_000_000, N) / 100).tobytes(),
    "plain long, sorted-ish": (np.cumsum(g.integers(0, 5, N)) + 10**9).astype(np.int64).tobytes(),
}
PAGE = 1 << 20
print("%-24s %-7s %10s %8s %18s" % ("column", "codec", "bytes/row", "ratio", "ns/row (min-max)"))
for name, raw in cols.items():
    pages = [raw[i : i + PAGE] for i in range(0, len(raw), PAGE)]
    for codec in ("snappy", "zstd", "lz4_raw"):
        k = pa.Codec(codec)
        z = [k.compress(p, asbytes=True) for p in pages]
        t = []
        # Only decompression is timed.
        for _ in range(25):
            t0 = time.perf_counter_ns()
            for p, q in zip(z, pages):
                k.decompress(p, len(q))
            t.append((time.perf_counter_ns() - t0) / N)
        size = sum(map(len, z))
        print(
            "%-24s %-7s %10.2f %8.2f %8.3f (%.2f-%.2f)"
            % (name, codec, size / N, len(raw) / size, st.median(t), min(t), max(t))
        )

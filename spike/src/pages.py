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
"""Pages of 1 MiB like those of a sales table, compressed with Snappy.

Writes <name>.raw, <name>.sz and <name>.idx (compressed and plain size of each page) into the
directory given as the argument.
"""

import sys

import numpy as np
import pyarrow as pa

N = 1_000_000
# A fixed seed: the pages are generated again at each run, not committed.
g = np.random.default_rng(11)
out = sys.argv[1]
k = pa.Codec("snappy")


def pack(c, w):
    """The codes c packed in w bits each, low bit first, as Parquet packs them."""
    bits = ((c[:, None] >> np.arange(w)) & 1).astype(np.uint8)
    return np.packbits(bits, bitorder="little").tobytes()


words = [
    b"the ",
    b"quick ",
    b"packages ",
    b"haggle ",
    b"carefully ",
    b"final ",
    b"deposits ",
    b"furiously ",
    b"across ",
    b"accounts ",
]
text = b"".join(words[i] for i in g.integers(0, len(words), 1_200_000))[:8_000_000]
# The order of the entries is the order of the draws from g.
cols = {
    "codes13even": pack(g.integers(0, 8192, N), 13),
    "codes13skewed": pack(np.minimum(g.zipf(1.3, N) - 1, 8191), 13),
    "doublecents": (g.integers(100, 10_000_000, N) / 100).tobytes(),
    "longsorted": (np.cumsum(g.integers(0, 5, N)) + 10**9).astype(np.int64).tobytes(),
    "text": text,
}
for n, raw in cols.items():
    ps = [raw[i : i + (1 << 20)] for i in range(0, len(raw), 1 << 20)]
    z = [k.compress(p, asbytes=True) for p in ps]
    with open(f"{out}/{n}.raw", "wb") as f:
        f.write(b"".join(ps))
    with open(f"{out}/{n}.sz", "wb") as f:
        f.write(b"".join(z))
    with open(f"{out}/{n}.idx", "w") as f:
        f.write("\n".join(f"{len(a)} {len(b)}" for a, b in zip(z, ps)))

import sys, numpy as np, pyarrow as pa
N = 1_000_000; g = np.random.default_rng(11); out = sys.argv[1]
def pack(c, w): return np.packbits(((c[:, None] >> np.arange(w)) & 1).astype(np.uint8), bitorder='little').tobytes()
words = [b'the ', b'quick ', b'packages ', b'haggle ', b'carefully ', b'final ', b'deposits ', b'furiously ', b'across ', b'accounts ']
cols = {'codes13skewed': pack(np.minimum(g.zipf(1.3, N) - 1, 8191), 13), 'doublecents': (g.integers(100, 10_000_000, N) / 100).tobytes(),
        'longsorted': (np.cumsum(g.integers(0, 5, N)) + 10**9).astype(np.int64).tobytes(), 'text': b''.join(words[i] for i in g.integers(0, len(words), 1_200_000))[:8_000_000]}
for n, raw in cols.items():
  open(f'{out}/{n}.raw', 'wb').write(raw); ps = [raw[i:i + (1 << 20)] for i in range(0, len(raw), 1 << 20)]
  for c in ('snappy', 'zstd', 'lz4_raw'):
    k = pa.Codec(c); z = [k.compress(p, asbytes=True) for p in ps]
    open(f'{out}/{n}.{c}', 'wb').write(b''.join(z)); open(f'{out}/{n}.{c}.idx', 'w').write('\n'.join(f'{len(a)} {len(b)}' for a, b in zip(z, ps)))

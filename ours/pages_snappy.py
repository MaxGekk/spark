"""Pages of 1 MiB like those of a sales table, compressed with Snappy: <name>.raw, <name>.sz and page sizes."""
import sys, numpy as np, pyarrow as pa
N = 1_000_000; g = np.random.default_rng(11); out = sys.argv[1]; k = pa.Codec('snappy')
def pack(c, w): return np.packbits(((c[:, None] >> np.arange(w)) & 1).astype(np.uint8), bitorder='little').tobytes()
words = [b'the ', b'quick ', b'packages ', b'haggle ', b'carefully ', b'final ', b'deposits ', b'furiously ', b'across ', b'accounts ']
text = b''.join(words[i] for i in g.integers(0, len(words), 1_200_000))[:8_000_000]
cols = {'codes13even': pack(g.integers(0, 8192, N), 13), 'codes13skewed': pack(np.minimum(g.zipf(1.3, N) - 1, 8191), 13),
        'doublecents': (g.integers(100, 10_000_000, N) / 100).tobytes(),
        'longsorted': (np.cumsum(g.integers(0, 5, N)) + 10**9).astype(np.int64).tobytes(), 'text': text}
for n, raw in cols.items():
  ps = [raw[i:i + (1 << 20)] for i in range(0, len(raw), 1 << 20)]; z = [k.compress(p, asbytes=True) for p in ps]
  open(f'{out}/{n}.raw', 'wb').write(b''.join(ps)); open(f'{out}/{n}.sz', 'wb').write(b''.join(z))
  open(f'{out}/{n}.idx', 'w').write('\n'.join(f'{len(a)} {len(b)}' for a, b in zip(z, ps)))

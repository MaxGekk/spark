# VARKA-776: One output over a method's limits, emitted as a chain of groups

Row 776 is in `m8/PLAN.md` section 3. It was filed on 13 December 2026 from `m8/VARKA-770.md` 3.4,
moved to milestone 10 on 14 December (`m10/SCOPE.md` item 142), and came back on 16 December 2026
by the owner's rule of that day: every part that improves the numbers in the blog posts is finished
in milestone 8. Its trigger is met. This is its task plan; the row's own text is the input.

## 1. Where this came from

`VarkaEmitBudget` measures each emitted method against 8,000 bytes (`HugeMethodLimit`, past which
HotSpot never compiles a method, `m6/VARKA-87.md` 2.3) and an output's tree against a depth cap
(`chainDepthCap`: 64 for a tree that holds a port, 16 for a double tree). A group over the bytes is
split by outputs, and once every group is one output a method still over declines
("output [n] cannot be regrouped smaller"); a tree over the cap is refused before any byte is
counted. Nothing splits one output.

`VARKA-770.md` 3.4 found the limit reachable with the composite `sinh(x) + cosh(x) + tanh(x)` (9,016
bytes). On 16 December 2026 a real query hit it: the haversine kernel of row 770b with the Intel
`sin` and `cos` ports (row 774) and the `atan2` port is 79 levels high and 9,570 bytes in its masked
loop (`VARKA-774.md` 9, 774c). The compiler therefore keeps the `atan2` call, and 774c's all-port
arms are left out. The haversine post (row 782) times that kernel.

## 2. The admission check, done

* `fitsBudgets` checks structure (depth, columns, fused nodes) and never bytes. The all-port tree
  was refused there on its depth, 79 over 64, before the byte budget was reached: 774c measured
  9,570 bytes with the cap lifted. Both limits bind, so both are cut (3.3).
* A kernel has four bodies per group (dense and masked, loop and epilogue); the size loop measures
  all four and reads the largest.
* The existing decline tests use integer shapes with guards (`make_date`, `add_months`), which the
  chain leaves declined (3.2); the option `chainOutputs` pins the old form for the rest.

## 3. The design

### 3.1 A chain of methods is a chain of groups

A group is a loop method and an epilogue over the whole batch; the driver calls the groups in order,
all loops and then all epilogues, as it does for VARKA-198's materialized calendar prefix. A chain
is a group per piece of one output, each piece writing the values that cross a cut to the kernel's
scratch (the address `run` takes; `scratchBytesPerRow()` says how much), the next piece reading
them. No vector is an argument of any call: a value crosses as a plane of the batch's length, stored
with `intoMemorySegment` and loaded with `fromMemorySegment`, as the strip (VARKA-784) and the
prefix do. The variant the row names, vectors as arguments of a method C2 does not inline, is not
built: a `Vector` crossing such a call boxes, which the row counts as failure.

A piece is made at the IR, so the grouping, the budgets, the drivers and the cost model see
ordinary outputs and columns:

* Cutting at node `X` of output `o` appends a **hidden output** (the root `X`, writing its values
  and its validity bits to two planes of the scratch at the drive lane's stride, no destination)
  and rewrites `o`'s tree with each `X` replaced by a **hidden column** (a `ColumnRef` past the
  kernel's real inputs, read from those planes as a column with nulls). Hidden outputs are the last
  outputs and hidden columns the last columns, so every array the caller passes keeps its meaning.
* The hidden outputs' groups come before the real outputs' and in dependency order, so a piece's
  loop and epilogue find the rows their producer stored.
* Only the masked body writes and reads the validity plane; the producer's loop zeroes it before
  its first lane group ORs into it, as the driver does a real output's. A dense batch is valid on
  every row, and no dense body reads a word.

### 3.2 Where to cut, and when

Only where the output is stuck, or over its depth cap: where it declined or was refused. Every
kernel that fits keeps its bytes. The option `chainOutputs` (default on) turns it off.

A cut node is a value node with operands whose lane takes one 64-bit plane and has the drive lane's
count (a `DOUBLE` value in a long-driven kernel qualifies, an `INT` one does not), and is not a
reinterpretation, conversion, widening or narrowing: the haversine kernel cut at a reinterpretation
boxed a vector a lane group in every piece, and cut a node away from it did not. No node of the
tree may be guarded (`Analysis.refusals`): a guard under an `IfElse` arm condemns by the lanes the
arm selects, which the piece that holds it alone cannot know. The cut is the one that minimizes
the larger piece, the producer being the subtree of `X` and the consumer the rest with `X` a leaf,
by weight (`VarkaEmitBudget.weightOf`) for bytes, by height for depth; a piece still over is cut
again (a hidden output is an output). Each cut shrinks both pieces, so the chain ends; 8 links at
most.

### 3.3 The depth cap

The cap is a policy on one method's depth, so it holds per piece. An output over it is cut by
height at the start of the emission (`chainToDepth`), each piece keeping the cap of its output (a
piece without a port would take the lane's 16), and `fitsBudgets` answers yes for such an output
exactly where that cut exists, by asking the emission's own cut. Without the option the refusal is
what it was.

### 3.4 What is deliberately unchanged

A kernel whose groups fit (no hidden output, no scratch, the same bytes and shape hash); the
drivers, the stages and the status OR; the all-null shortcut, which reads real columns alone (a
hidden column is never dead); the cost model, which a chain emission leaves off (its predictions
index the outputs in order).

### 3.5 Costs

Register pressure falls, since each piece keeps fewer vectors live; the price is a store and a load
of each crossing vector per lane group, 8 bytes a row a plane, in L1 for a 4,096-row batch (32 KiB a
plane), and a validity word write and read in the masked body. Inlining limits are per method, so
each piece starts with the JIT's budget whole, which is the point.

## 4. Files

`VarkaOutputChain.java` (the cut), `VarkaLoopEmitter.java` (the size loop and the depth cut),
`Analysis.java`, `Slots.java`, `VarkaBodyEmitter.java` (the planes, the hidden columns and outputs),
`VarkaEmitOptions.java`, `VarkaEmitOption.java` (`chainOutputs`), `VarkaOutputChainSuite.java`,
`VarkaHaversineBenchmark.java` (the arms).

## 5. Tests

`VarkaOutputChainSuite`: a synthetic body of `sqrt(v * v + c * c)` levels over a small
`methodByteBudget` at 2, 4 and 8 lanes, each piece under it and every answer the single method's
and the scalar reference's, bit for bit and with validity, on the dense and masked loops and the
epilogue, at lengths around every lane count, with nulls in either column or all rows; a body of
three budgets in more than two pieces beside a real output; the decline kept under
`chainOutputs=false` and for a guarded tree; an output over its depth cap cut by height; and no
allocation in a warmed batch. The emitted-bytes and budget suites and the option suites run with
the option; the coverage and fuzz suites draw it.

## 6. The measurement

### 6.1 Predictions, registered before the run

1. The haversine all-port kernel emits as two or three pieces, every method under 8,000 bytes.
2. It is bit-identical to Spark on every class of `VarkaHaversineBenchmark` and allocates 0 bytes a
   warmed batch at the defaults and under `isa=avx2`.
3. The all-port arm runs in 24 to 40 ns a row at 256 bits on the EPYC 7763 (row 774's prediction);
   the planes cost under 1 ns. Unscored until a committed run exists.

## 7. Risks

1. A hidden column's word read where the liveness pass missed a reader: a build failure
   (`assertWordsLive`), not a wrong answer.
2. A piece C2 compiles worse than the whole: the arms measure it.
3. The scratch holds, in order, the prefixes', the strip's and the chain's planes.

## 8. Sequencing

Part 776a: the plan, the option, the byte cut and its suite. Part 776b, stacked on it: the depth cut,
the haversine arms and the outcome. Neither is over 1,000 counted lines.

## 9. Outcome

*16 December 2026, the laptop (a Ryzen AI 9 HX PRO 370, 512-bit species); not measurements.* Parts
776a and 776b are built. The design differs from 3.1 as first written in three places, each found
by running it: the validity word crosses as a plane of the scratch (a constant or a word rebuilt
from input words would not do for a tree whose word is computed, as the `atan2` port's is); the
depth cap binds before the byte limit for the haversine kernel (79 levels over 64), so 776b cuts
by height; and a node that changes its operand's lane is never the cut (a cut at a reinterpretation
boxed a vector in every piece, a cut one node away did not).

The haversine kernel with all five ports emits as three groups: masked loops of 4,662, 3,497 and
6,076 bytes at 256 bits and 5,098, 3,822 and 6,182 at 512 (dense 2,849 to 4,239; epilogues a little
more), every method under 8,000. Each piece carries 311 to 471 Vector API call sites, over C1's
93, so C1 refuses every piece and each runs interpreted until C2 compiles it, as the kernel with
the `atan2` call does (`-XX:+PrintCompilation`). Its bits equal vanilla Spark's on 33,696 rows of
random, special and null inputs at lengths 1 to 4,099 (three NaN-payload rows differ, as they do
without the chain), and on all 8,192 rows of the benchmark's classes. After C2 a warmed 4,096-row
batch allocates 0 bytes in the dense loops, at 512 bits and under `-XX:UseAVX=2
-XX:MaxVectorSize=32`; the masked loops allocate 1.7 KB a batch (1.8 KB at AVX2), about 0.6 KB a
method call, as the unchained kernel's one method does, under the sampler's allowance. A 256-bit
species on an AVX-512 host boxes in the masked loops with or without the chain (3.2 MB against
9.5 MB over 64 batches): left, it is that arm's, not the chain's.

Predictions of 6.1: 1 holds (three pieces). 2 holds for the bits and the dense loops, and the
masked loops are not 0 but are the single method's per-call cost. 3 is unscored: no run on a quiet
machine or the EPYC exists, and the one timing taken (50 to 58 ns a row, while the machine was
loaded and before the lane-change fix) was of a kernel that boxed.

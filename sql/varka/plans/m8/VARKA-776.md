# VARKA-776: One output over the method budget, emitted as a chain of methods

Row 776 is in `m8/PLAN.md` section 3. It was filed on 13 December 2026 from `m8/VARKA-770.md` 3.4,
moved to milestone 10 on 14 December (`m10/SCOPE.md` item 142), and came back on 16 December 2026
by the owner's rule of that day: every part that improves the numbers in the blog posts is finished
in milestone 8. Its trigger is met. This is its task plan; the row's own text is the input.

## 1. Where this came from

`VarkaEmitBudget` measures each emitted method against 8,000 bytes (`HugeMethodLimit`, past which
HotSpot never compiles a method, `m6/VARKA-87.md` 2.3). A group over it is split by outputs, and
once every group is one output a method still over the limit declines (`VarkaLoopEmitter`,
"output [n] cannot be regrouped smaller"). Nothing splits the body of one output.

`VARKA-770.md` 3.4 found the limit reachable with the composite `sinh(x) + cosh(x) + tanh(x)` (9,016
bytes) and filed this row to start when a real query hit it. On 16 December 2026 one did: the
haversine kernel of row 770b with the Intel `sin` and `cos` ports (row 774, parts 774a2 and 774c) and
the `atan2` port is 9,570 bytes in its masked loop (`VARKA-774.md` 9). The compiler therefore keeps
the `atan2` call, and 774c's all-port arms are left out. The haversine post (row 782) times that
kernel, so the row is built now.

## 2. The admission check, done

* `fitsBudgets` checks structure (depth, columns, fused nodes) and never bytes, so it did not drop
  the port. The emission declines (`VarkaEmitDeclined`, read by `VarkaSizeAdmission.admit`), and the
  benchmark's `arm` built the class the compiler kept.
* A kernel has four bodies per group (dense and masked, loop and epilogue). The size loop already
  measures all four and reads the largest.
* The chain must keep four things: bits, no allocation, no vector across a call, and the bytes of
  every kernel that fits today.

## 3. The design

### 3.1 A chain of methods is a chain of groups

A group is a loop method and an epilogue over the whole batch; the driver calls the groups in order,
all loops and then all epilogues, as it does for VARKA-198's materialized calendar prefix. A chain
is a group per piece of one output, the earlier pieces writing the values that cross a cut into
the kernel's scratch (the address `run` already takes; `VarkaFusedKernel.scratchBytesPerRow()`
says how much), the next piece reading them. No vector is an argument of any call: a value crosses
as a plane of the batch's length, stored with `intoMemorySegment` and loaded with
`fromMemorySegment`, the forms the strip (VARKA-784) and the prefix already use. The variant the
row names, vectors as arguments of a non-inlined method, is not built: a `Vector` crossing a call C2
does not inline boxes, which is the failure the row counts.

A piece is made at the IR, so the grouping, the budgets, the drivers and the cost model see
ordinary outputs and ordinary columns:

* Cutting at node `X` of output `o` appends a **hidden output** (the root `X`, written to its
  planes of the scratch: its values at the driving lane's stride and its validity bits, no
  destination) and rewrites `o`'s tree with each use of `X` replaced by a **hidden column** (a
  `ColumnRef` of an ordinal past the kernel's real inputs, read from those planes, its validity
  bits read as a column with nulls). Hidden outputs are the last outputs and hidden columns the
  last columns, so every array the caller passes keeps its meaning.
* The hidden outputs' groups are placed before the groups of the real outputs, and in dependency
  order among themselves, so a piece's loop and its epilogue find the rows their producer stored
  (all loops, then all epilogues, in group order).
* Only the masked body writes and reads the validity plane; the producer's loop method zeroes it
  before the first lane group ORs into it, as the driver does for a real output. A dense batch is
  valid on every row, and no dense body reads a word.

### 3.2 Where to cut, and when

Only where the output is stuck: a single-output group still over the byte budget, where it declined
today, or an output over its depth cap (3.3). Every kernel that fits keeps its bytes, and the
option `chainOutputs` (default on) turns the chain off, so the tests that show the decline pin it
off and the matrix runs both values.

A cut node `X` is a value node with operands at the 64-bit stride the scratch planes take, whose
lane count is the drive lane's (so a `DOUBLE` value in a kernel driven at the long lane qualifies,
an `INT` one does not). The chain is taken only where no node of the output's tree is guarded
(`Analysis.refusals`): a guard under an `IfElse` arm condemns by the lanes the arm selects, which
the piece that holds it alone cannot know. The cut chosen is the one that minimizes the larger of
the two pieces: by weight (`VarkaEmitBudget.weightOf`) for the byte budget, by height for the depth
cap, the producer being the subtree of `X` and the consumer the rest with `X` a leaf. A piece still
over is cut again by the same rule (a hidden output is an output). Each cut shrinks both pieces,
so the chain ends; at most 8 links.

### 3.3 The depth cap

`VarkaEmitBudget.chainDepthCap` (64 for a tree that holds a port, 16 for a double tree) bounds one
method's depth "by policy", and the compiler's `fitsBudgets` asks it before the emitter does. The
haversine kernel with all five ports is 79 levels high, over 64, so the compile kept the `atan2`
call for that reason before the byte budget was reached (774c measured the 9,570 bytes with the
cap lifted). The cap is a property of a method, so it holds per piece: an output over it is cut by
height (`chainToDepth`), each piece keeping the cap of the output it was cut from, and
`fitsBudgets` answers yes for such an output exactly where that cut exists, by asking the
emission's own cut. A piece without a port would otherwise take the lane's 16.

### 3.4 What is deliberately unchanged

* A kernel whose groups all fit: no hidden output, no scratch, the same bytes and shape hash.
* The drivers, the stages, the all-null shortcut (a hidden column is never dead, so it counts
  for no output: the shortcut reads real columns), the status OR and the group naming.
* The cost model: a chain emission groups without the prediction and the exact grouping, which
  index outputs in order.

### 3.5 Costs

Register pressure falls (each piece keeps fewer live vectors); the price is one store and one load
of the crossing vector per lane group and plane, 8 bytes a row each, in L1 for a 4,096-row batch
(32 KiB a plane). The inlining limits are per method, so each piece starts with the JIT's budget
whole, which is the point of the split.

## 4. Files

| file | what |
|---|---|
| `E/VarkaOutputChain.java` | the cut: candidates, the choice, the rewrite |
| `E/VarkaLoopEmitter.java` | the size loop asks the chain before it declines; group order |
| `E/Analysis.java`, `Slots.java`, `VarkaBodyEmitter.java` | the hidden columns' segment and word, the hidden outputs' segment, the scratch planes |
| `E/VarkaEmitOptions.java`, `VarkaEmitOption.java` | `chainOutputs` |
| `T/java/.../VarkaOutputChainSuite.java` | the suite of 5 |
| `sql/catalyst/src/test/java/org/apache/spark/sql/VarkaHaversineBenchmark.java` | the all-port arms |

`E` is `sql/catalyst/src/main/java/org/apache/spark/sql/catalyst/expressions/codegen/varka/`.

## 5. Tests, and what each is for

`VarkaOutputChainSuite`: synthetic bodies over a small `methodByteBudget` at 2, 4 and 8 lanes (each
cut chain emitted under budget and equal to the single-method form under a raised budget, bit for
bit), with null rows and chunk boundaries (lengths one less, equal to and one more than a lane
multiple, a batch of one lane group) on the masked and the dense loop and on the epilogue; the
decline kept where no cut exists and under `chainOutputs=false`; zero bytes allocated in a warmed
batch. The emitted-bytes and budget suites and the coverage composition fuzz run under small
`methodByteBudget` configurations (the existing ones, with the chain on).

## 6. The measurement

### 6.1 Predictions, registered before the run

1. The haversine all-port kernel (four `sin` and `cos`, one `atan2`) emits as two pieces, each
   loop and epilogue under 8,000 bytes, with one plane of scratch (8 bytes a row).
2. Bit-identical to Spark on every class of `VarkaHaversineBenchmark`, 0 bytes a warmed batch at the
   defaults and under `isa=avx2`.
3. The all-port arm runs in 24 to 40 ns a row at 256 bits on the EPYC 7763 (row 774's prediction),
   the plane's store and load costing under 1 ns. Unscored until the committed run exists.

## 7. Risks

1. The word plumbing misses a reader of a hidden column's word, which the liveness check
   (`assertWordsLive`) would show as a build failure, not a wrong answer.
2. The validity plane is zeroed by the producer's loop method, whose masked body is the only
   writer; a kernel whose producer's loop were skipped (the all-null shortcut) never reaches its
   consumers either.
3. A cut inside a piece that C2 inlines worse than the whole: measured by the arms, not assumed.
4. The scratch planes of a chain and of the strip or the prefix share one layout; the order is
   prefixes, strip planes, chain planes.

## 8. Sequencing

Part 776a: the plan, the option, the cut, the depth cap, the emitter changes and
`VarkaOutputChainSuite`. Part 776b: the haversine arms re-enabled and dry-run, the plan's outcome. The size is under 1,000
counted lines against `varka-774c`; where it is not, 776b is its own pull request.

## 9. Outcome

Not yet built.

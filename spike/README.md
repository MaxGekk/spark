# Scanning Parquet pages with vectors: decode, filter, sum
How far should decoding be fused with the kernel in `SELECT sum(price * qty) WHERE city = 'Paris'`,
`city` being dictionary codes packed in `w` bits? And what does decompression cost?
- **Levels** (no nulls): `base`, a scalar loop; `L1`, codes, then values, then a kernel; `L2`,
  codes, then a kernel on codes; `L3`, one loop from packed codes to the sum.
- **Hard** (nulls, runs; `w` 13): `L1`, `L2`, `L3`; `BIT`, hits to a bitmap, then a sum; `L3x`, `L3`
  with nulls spread by `IntVector.expand` instead of `Long.expand`.

Run `./run.sh levels|hard|codec|snappy`, with `JAVA_HOME` a JDK 25, `SNAPPY_JAR` the snappy-java jar
and `PYTHON` one with numpy and pyarrow; `CORES` overrides the pinned cores.
**Levels**, ns a row, median and range of 3 starts; `bits`: vector size; `results/levels.txt`.
```
bits    rows  w  base              L1                L2                L3
512   65536  3  .777 .666-.865    .593 .515-.602    .198 .190-.221    .130 .125-.137
512   65536  8  .903 .888-.925    .513 .498-.575    .217 .199-.218    .137 .132-.139
512   65536 13  .911 .906-1.034   .632 .565-.736    .203 .199-.249    .137 .133-.158
512   65536 17  1.014 1.009-1.045 .663 .630-.710    .211 .201-.232    .151 .145-.163
512 4194304  3  2.293 2.059-2.343 .946 .897-1.067   .617 .609-.837    .453 .444-.473
512 4194304  8  3.060 2.814-3.232 1.095 .972-1.115  .688 .619-.832    .475 .467-.603
512 4194304 13  3.230 3.206-4.034 1.111 1.031-1.198 .711 .710-.925    .665 .528-1.211
512 4194304 17  3.825 3.824-4.800 1.155 1.110-1.258 .690 .677-.834    .693 .509-1.134
256   65536  3  .834 .811-.929    .651 .612-.685    .372 .371-.441    .366 .317-.367
256   65536  8  1.000 .900-1.620  .711 .662-1.028   .434 .375-.477    .355 .321-.393
256   65536 13  1.016 .915-1.067  .763 .668-.823    .444 .373-.501    .373 .323-.385
256   65536 17  1.140 .986-1.759  .811 .700-.850    .440 .377-.454    .380 .319-.389
256 4194304  3  2.290 2.280-2.898 .849 .833-1.071   .600 .578-.799    .672 .531-.700
256 4194304  8  3.232 3.039-4.017 1.196 1.056-1.750 .794 .586-.801    .551 .550-.841
256 4194304 13  4.398 3.499-4.695 1.186 .913-1.214  .868 .646-.872    .773 .577-.778
256 4194304 17  5.048 3.913-5.240 1.270 1.054-1.441 .835 .670-.921    .580 .569-.748
```
One kernel for all widths loses nothing: `results/levels-mix.txt`.
**Hard**, same units. Last column: best simpler arm (`L2` or `BIT` by median), ratio to `L3x`.
```
shape       L1             L2             BIT            L3                L3x            / L3x
512 packed  .656 .651-.688 .310 .290-.311 .343 .335-.347 .263 .258-.297    .255 .254-.288 1.22 L2
512 nulls10 .715 .684-.759 .361 .353-.370 .542 .520-.553 1.052 1.020-1.078 .281 .276-.285 1.28 L2
512 nulls50 .653 .645-.669 .309 .295-.324 .437 .436-.442 1.009 .937-1.015  .263 .259-.267 1.17 L2
512 runs4   .678 .553-.686 .335 .322-.351 .267 .265-.281 .242 .241-.247    .274 .243-.303 0.97 BIT
512 runs20  .706 .704-.712 .339 .336-.355 .143 .140-.144 .096 .092-.106    .096 .095-.107 1.49 BIT
512 runs500 .557 .551-.574 .252 .244-.334 .198 .192-.205 .199 .194-.213    .208 .188-.216 0.95 BIT
256 packed  .808 .773-.814 .520 .516-.533 .585 .542-.632 .448 .433-.467    .431 .422-.490 1.21 L2
256 nulls10 .878 .841-.920 .657 .633-.673 .786 .783-.794 2.080 1.936-2.133 .584 .517-.631 1.13 L2
256 nulls50 .876 .856-.916 .606 .605-.608 .627 .625-.635 1.917 1.836-1.925 .499 .497-.520 1.21 L2
256 runs4   .872 .840-.913 .546 .534-.552 .435 .429-.459 .401 .391-.414    .437 .431-.465 1.00 BIT
256 runs20  .829 .817-.877 .529 .496-.580 .177 .175-.206 .086 .086-.092    .089 .086-.094 1.99 BIT
256 runs500 .658 .644-.700 .406 .388-.423 .132 .129-.138 .117 .116-.156    .124 .122-.138 1.06 BIT
```
**Keep `L3x`, not `L3`:** with nulls `L3` (`Long.expand`) is slow, behind every other arm. Without
nulls the two run the same code. Raw: `results/hard.txt`, `codec.txt`, `snappy.txt`.
**Codec** (pyarrow; ns a row, 25 repeats, ratio) and **Snappy** (Java or native; ms a column):
```
column                  snappy                    zstd                      lz4_raw
codes, 13 bits, even    0.043 0.04-0.73 x1.00     0.042 0.04-0.39 x1.00     0.045 0.04-0.06 x1.00
codes, 13 bits, skewed  2.593 2.58-2.64 x1.13     1.068 1.05-1.24 x1.61     0.518 0.51-0.57 x1.09
codes, 6 bits, even     0.017 0.02-0.03 x1.00     0.017 0.02-0.03 x1.00     0.017 0.02-0.02 x1.00
plain double, cents     12.135 11.41-20.04 x1.38  6.974 6.60-7.68 x1.25     2.579 2.49-3.57 x1.40
plain long, sorted-ish  12.556 11.98-23.49 x2.35  12.212 10.80-13.69 x8.73  6.859 6.73-7.13 x2.40
column         ratio  Java, ms                native, ms              Java/native
codes13even    1.00   0.078 0.051-6.354       0.052 0.049-2.149       1.50
codes13skewed  1.13   4.390 4.029-6.413       2.951 2.650-4.381       1.49
doublecents    1.38   22.414 15.903-30.379    12.704 11.692-14.963    1.76
longsorted     2.35   14.933 13.284-20.896    14.384 12.725-20.255    1.04
text           4.06   12.923 12.053-19.145    5.347 4.699-10.530      2.42
```
The Java decoder was warm: it settled after about 10 passes, compiled by C2, with no allocation; the
first pass took 0.42 to 0.56 s (`results/snappy-warm.txt`, three of the columns).

**Not measured:** disk; real Parquet files; any machine but one laptop (AMD Ryzen AI 9 HX PRO 370,
with other work running). The payload columns are plain and without nulls. Reading run headers and
null levels is not part of the timed work. The Snappy and codec tables come from one start only.

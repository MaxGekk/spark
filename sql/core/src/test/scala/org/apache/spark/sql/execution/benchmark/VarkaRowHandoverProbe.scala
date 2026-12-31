/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.execution.benchmark

import java.lang.management.ManagementFactory

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import org.apache.arrow.memory.BoundsChecking
import org.apache.arrow.vector.{BaseFixedWidthVector, DecimalVector, NullCheckingForGet}

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.execution.{ColumnarToRowExec, InputAdapter, SparkPlan,
  UnaryExecNode, VarkaColumnarToRowExec, WholeStageCodegenExec}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, DecimalType}
import org.apache.spark.sql.vectorized.{ArrowColumnVector, ColumnarBatch}
import org.apache.spark.unsafe.Platform

/**
 * A scratch probe of row 680: where a row's time goes when a projection's consumer reads rows, on
 * Spark's row path and on Varka. Each arm ends in `rdd.count()`, as the never-slower gate's do.
 */
object VarkaRowHandoverProbe {

  /** The rows of `batches`, each a view of its batch: the row iterator and no copy. */
  private class ViewRows(batches: Iterator[ColumnarBatch]) extends Iterator[InternalRow] {
    private var rows: java.util.Iterator[InternalRow] = java.util.Collections.emptyIterator()
    override def hasNext: Boolean = {
      while (!rows.hasNext && batches.hasNext) rows = batches.next().rowIterator()
      rows.hasNext
    }
    override def next(): InternalRow = rows.next()
  }

  /** The rows of `batches` copied one at a time by the projection the Varka node uses. */
  private class CopiedRows(batches: Iterator[ColumnarBatch], output: Seq[Attribute])
      extends Iterator[InternalRow] {
    private val toRow = UnsafeProjection.create(output, output)
    private val views = new ViewRows(batches)
    override def hasNext: Boolean = views.hasNext
    override def next(): InternalRow = toRow(views.next())
  }

  /** The rows of `batches` written a block at a time from the Arrow buffers. */
  private class BlockRows(batches: Iterator[ColumnarBatch], fields: Int)
      extends Iterator[InternalRow] {
    private val rowBytes = UnsafeRow.calculateBitSetWidthInBytes(fields) + 8 * fields
    private val blockRows = 32768 / rowBytes
    private val block = new Array[Byte](blockRows * rowBytes)
    private val row = new UnsafeRow(fields)
    private var batch: ColumnarBatch = _
    private var batchRows = 0
    private var from = 0
    private var filled = 0
    private var at = 0

    require(fields <= 64, "one null word")

    override def hasNext: Boolean = at < filled || refill()

    override def next(): InternalRow = {
      row.pointTo(block, Platform.BYTE_ARRAY_OFFSET + at.toLong * rowBytes, rowBytes)
      at += 1
      row
    }

    private def refill(): Boolean = {
      from += filled
      filled = 0
      at = 0
      while (from >= batchRows) {
        if (!batches.hasNext) {
          batchRows = 0
          from = 0
          return false
        }
        batch = batches.next()
        batchRows = batch.numRows()
        from = 0
      }
      val n = math.min(blockRows, batchRows - from)
      var r = 0
      while (r < n) {
        Platform.putLong(block, Platform.BYTE_ARRAY_OFFSET + r.toLong * rowBytes, 0L)
        r += 1
      }
      var f = 0
      while (f < fields) {
        val vector = batch.column(f).asInstanceOf[ArrowColumnVector].getValueVector
          .asInstanceOf[BaseFixedWidthVector]
        val data = vector.getDataBuffer.memoryAddress()
        val validity = vector.getValidityBuffer.memoryAddress()
        vector match {
          case _: DecimalVector => write8(data, validity, 16, f, n)
          case _ if vector.getTypeWidth == 8 => write8(data, validity, 8, f, n)
          case _ if vector.getTypeWidth == 4 => write4(data, validity, f, n)
          case _ => throw new IllegalStateException("no block writer for " + vector.getClass)
        }
        f += 1
      }
      filled = n
      true
    }

    private def write8(data: Long, validity: Long, width: Int, f: Int, n: Int): Unit = {
      var r = 0
      var to = Platform.BYTE_ARRAY_OFFSET.toLong
      while (r < n) {
        val i = from + r
        val valid = (Platform.getByte(null, validity + (i >> 3)) >> (i & 7)) & 1L
        Platform.putLong(block, to + 8 + 8 * f,
          Platform.getLong(null, data + i.toLong * width) & -valid)
        Platform.putLong(block, to, Platform.getLong(block, to) | ((valid ^ 1L) << f))
        to += rowBytes
        r += 1
      }
    }

    private def write4(data: Long, validity: Long, f: Int, n: Int): Unit = {
      var r = 0
      var to = Platform.BYTE_ARRAY_OFFSET.toLong
      while (r < n) {
        val i = from + r
        val valid = (Platform.getByte(null, validity + (i >> 3)) >> (i & 7)) & 1L
        Platform.putLong(block, to + 8 + 8 * f,
          (Platform.getInt(null, data + i.toLong * 4) & 0xFFFFFFFFL) & -valid)
        Platform.putLong(block, to, Platform.getLong(block, to) | ((valid ^ 1L) << f))
        to += rowBytes
        r += 1
      }
    }
  }

  /** The rows of a columnar `child`, by the block or one at a time through one flat iterator. */
  private case class FlatRows(child: SparkPlan, byBlock: Boolean) extends UnaryExecNode {
    override def output: Seq[Attribute] = child.output
    override protected def doExecute(): RDD[InternalRow] = {
      val (attributes, block) = (child.output, byBlock)
      child.executeColumnar().mapPartitions { b =>
        if (block) new BlockRows(b, attributes.size) else new CopiedRows(b, attributes)
      }
    }
    override protected def withNewChildInternal(newChild: SparkPlan): FlatRows =
      copy(child = newChild)
  }

  private case class Arm(name: String, rdd: RDD[_])

  private def property(name: String, default: String): String =
    System.getProperty("varka.rowProbe." + name, default)

  private def list(name: String, default: String): Seq[String] =
    property(name, default).split(";").toSeq.map(_.trim).filter(_.nonEmpty)

  private def note(line: String): Unit = {
    // scalastyle:off println
    println(line)
    // scalastyle:on println
  }

  private def run(rdd: RDD[_]): Long = {
    val start = System.nanoTime()
    rdd.count()
    System.nanoTime() - start
  }

  private def time(table: String, expression: String, arms: Seq[Arm], rounds: Int): Unit = {
    arms.foreach { arm =>
      val start = System.nanoTime()
      while (System.nanoTime() - start < 1000000000L) arm.rdd.count()
    }
    val runs = arms.map(_ => new ArrayBuffer[Long]())
    for (_ <- 0 until rounds; k <- arms.indices) runs(k) += run(arms(k).rdd)
    arms.zip(runs).foreach { case (arm, times) =>
      val sorted = times.sorted
      note(Seq("arm", table, expression, arm.name, sorted.head, sorted(sorted.size / 2))
        .mkString("\t"))
      if (rounds > 400) {
        // How the arm settles: the median of each stretch of rounds, in the order they ran.
        val at = Seq(0 -> 21, 21 -> 100, 100 -> 200, 200 -> 400, 400 -> rounds)
        note(("settle" +: table +: expression +: arm.name +: at.map { case (from, to) =>
          val stretch = times.slice(from, to).sorted
          stretch(stretch.size / 2).toString
        }).mkString("\t"))
      }
    }
  }

  /** The number of rows and a hash of them in their order. */
  private def digest(rdd: RDD[InternalRow]): Seq[(Long, Long)] = rdd.mapPartitions { rows =>
    var n = 0L
    var h = 0L
    while (rows.hasNext) {
      h = h * 31 + rows.next().hashCode()
      n += 1
    }
    Iterator((n, h))
  }.collect().toSeq

  private def scan(plan: SparkPlan): InMemoryTableScanExec =
    plan.collectFirst { case s: InMemoryTableScanExec => s }.get

  /** `plan` with each Varka row node replaced by its columnar twin under Spark's transition. */
  private def generated(plan: SparkPlan): SparkPlan = plan match {
    case v: VarkaColumnarToRowExec =>
      WholeStageCodegenExec(ColumnarToRowExec(InputAdapter(v.columnarSibling)))(1)
    case _ => plan.transformUp {
      case InputAdapter(v: VarkaColumnarToRowExec) =>
        ColumnarToRowExec(InputAdapter(v.columnarSibling))
    }
  }

  /** `plan` with each Varka row node replaced by `FlatRows` over its columnar twin. */
  private def flat(plan: SparkPlan, byBlock: Boolean): SparkPlan = plan.transformUp {
    case v: VarkaColumnarToRowExec => FlatRows(v.columnarSibling, byBlock)
  }

  private def hasBlockWriter(dataType: DataType): Boolean = dataType match {
    case d: DecimalType => d.precision <= 18
    case other => other.defaultSize == 4 || other.defaultSize == 8
  }

  private def session(name: String, on: Boolean): SparkSession = {
    val s = VarkaArrowSessions.createSession(name, on)
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    VarkaNeverSlowerBenchmark.configure(s)
    s
  }

  private def table(s: SparkSession, name: String, rows: Int, batch: Int): Unit = {
    s.conf.set(SQLConf.COLUMN_BATCH_SIZE.key, batch.toString)
    s.sql(VarkaNeverSlowerBenchmark.tableSql(rows, VarkaNeverSlowerBenchmark.Values.WIDE))
      .createOrReplaceTempView(name)
    VarkaArrowSessions.cache(s, name)
  }

  def main(args: Array[String]): Unit = {
    val expressions = list("expressions",
      "date_add(d, 3);CAST(l AS TIMESTAMP);x / 3.0D;dayofweek(d);coalesce(d9, d9s4);" +
        "CAST(l AS DECIMAL(38, 4))")
    val tables = list("tables", "m10k;one;m1k")
    val only = list("arms", "").toSet
    val rounds = property("rounds", "21").toInt
    note("jvm\t" + ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filterNot(_.startsWith("--add")).mkString(" "))
    // Arrow's allocator keeps a history of each buffer under assertions or this property.
    note(s"arrow\tdebug=${System.getProperty("arrow.memory.debug.allocator")} " +
      s"assertions=${classOf[BoundsChecking].desiredAssertionStatus()} " +
      s"bounds=${BoundsChecking.BOUNDS_CHECKING_ENABLED} " +
      s"nullCheck=${NullCheckingForGet.NULL_CHECKING_ENABLED}")
    val off = session("row-probe-off", false)
    val on = session("row-probe-on", true)
    // The empty query of the gate's floor line, on each session.
    Seq("off" -> off, "on" -> on).foreach { case (name, s) =>
      time("-", "SELECT 1", Seq(Arm(name, s.sql("SELECT 1 AS v").queryExecution.toRdd)), rounds)
    }
    val shapes = Map("m10k" -> (1000000, 10000), "one" -> (10000, 10000), "m1k" -> (1000000, 1000))
    for (t <- tables; (rows, batch) = shapes(t); s <- Seq(off, on)) table(s, t, rows, batch)
    for (t <- tables; e <- expressions) {
      val query = s"SELECT $e AS v FROM $t"
      val names = if (e.contains(" AS a,")) Seq("a", "b", "c", "v") else Seq("v")
      val folded = names.map(n => s"max($n)").mkString("SELECT ", ", ", s" FROM ($query)")
      SparkSession.setActiveSession(off)
      val rowPlan = off.sql(query).queryExecution.executedPlan
      val rowFolded = off.sql(folded).queryExecution.executedPlan
      val rowArms = Seq(
        Arm("spark: scan to rows", scan(rowPlan).execute()),
        Arm("spark: row path", rowPlan.execute()),
        Arm("spark: max", rowFolded.execute()))
      SparkSession.setActiveSession(on)
      val varkaPlan = on.sql(query).queryExecution.executedPlan
      val varkaFolded = on.sql(folded).queryExecution.executedPlan
      val node = varkaPlan.collectFirst { case v: VarkaColumnarToRowExec => v }.get
      def columns(): RDD[ColumnarBatch] = node.columnarSibling.executeColumnar()
      val output = node.output
      val fields = output.size
      if (t == tables.head) {
        note("# " + e + "\n" + Seq(rowPlan, varkaPlan, generated(varkaPlan), rowFolded,
          varkaFolded, generated(varkaFolded)).map(_.treeString).mkString("\n")
          .linesIterator.map("#   " + _).mkString("\n"))
      }
      val blocks = if (hasBlockWriter(output.head.dataType)) {
        Seq(Arm("varka: columns, rows by the block",
          columns().mapPartitions(b => new BlockRows(b, fields): Iterator[InternalRow])),
          Arm("varka: max, rows by the block", flat(varkaFolded, byBlock = true).execute()))
      } else {
        Nil
      }
      val varkaArms = Seq(
        Arm("varka: scan to batches", node.child.executeColumnar()),
        Arm("varka: columns", columns()),
        Arm("varka: columns, row views",
          columns().mapPartitions(b => new ViewRows(b): Iterator[InternalRow])),
        Arm("varka: columns, rows one at a time",
          columns().mapPartitions(b => new CopiedRows(b, output): Iterator[InternalRow])),
        Arm("varka: row node", varkaPlan.execute()),
        Arm("varka: columns, generated rows", generated(varkaPlan).execute()),
        Arm("varka: max", varkaFolded.execute()),
        Arm("varka: max, rows one at a time", flat(varkaFolded, byBlock = false).execute()),
        Arm("varka: max, generated rows", generated(varkaFolded).execute())) ++ blocks
      val arms = (rowArms ++ varkaArms).filter(a => only.isEmpty || only(a.name))
      if (t == tables.head && only.isEmpty) {
        val expected = digest(rowPlan.execute())
        (Seq(arms.find(_.name == "varka: row node").get,
          arms.find(_.name == "varka: columns, generated rows").get) ++
          blocks.take(1)).foreach { a =>
          val same = digest(a.rdd.asInstanceOf[RDD[InternalRow]]) == expected
          note(s"check\t$e\t${a.name}\t${if (same) "same rows" else "OTHER ROWS"}")
        }
      }
      time(t, e, arms, rounds)
      SparkSession.clearActiveSession()
    }
    off.stop()
    on.stop()
  }
}

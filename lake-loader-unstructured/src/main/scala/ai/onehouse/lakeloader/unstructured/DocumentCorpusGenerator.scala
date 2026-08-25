/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ai.onehouse.lakeloader.unstructured

import ai.onehouse.lakeloader.unstructured.configs.CorpusGeneratorConfig
import ai.onehouse.lakeloader.unstructured.corpus.{CorpusPlanner, DocumentWriter, RoundPlan, SizeTier, TierAllocation}
import ai.onehouse.lakeloader.unstructured.parser.DocumentCorpusGeneratorParser
import ai.onehouse.lakeloader.unstructured.util.SerializableHadoopConf
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession

import java.io.BufferedOutputStream

case class RoundCorpusSummary(
    round: Int,
    inserts: Long,
    updates: Long,
    shrinks: Long,
    bytesWritten: Long,
    elapsedMillis: Long)

/**
 * Materialises a document corpus in a single folder that grows across rounds.
 *
 * A directory per round is deliberately not used: pointing every sync at the same folder is what
 * makes the source list the whole corpus each time, which is both what production does and the
 * path that reaches the driver-side listing limit worth measuring.
 */
class DocumentCorpusGenerator(val spark: SparkSession) extends Serializable {

  def plan(config: CorpusGeneratorConfig): (Seq[RoundPlan], Seq[TierAllocation]) =
    CorpusPlanner.plan(
      numRounds = config.numRounds,
      bytesPerRound = config.bytesPerRound,
      tiers = config.tiers,
      updateRatio = config.updateRatio,
      shrinkRatio = config.shrinkRatio,
      seed = config.seed)

  def generate(config: CorpusGeneratorConfig): Seq[RoundCorpusSummary] = {
    val (plans, allocations) = plan(config)
    printPlan(config, plans, allocations)
    val serializableConf = SerializableHadoopConf(spark.sparkContext.hadoopConfiguration)
    plans
      .filter(p => p.round >= config.startRound)
      .map(p => generateRound(config, p, allocations, serializableConf))
  }

  def generateRound(
      config: CorpusGeneratorConfig,
      plan: RoundPlan,
      allocations: Seq[TierAllocation],
      serializableConf: SerializableHadoopConf): RoundCorpusSummary = {
    val startedAt = System.currentTimeMillis()
    val work = plan.touched.map(index => (index, plan.isShrink(index)))
    if (work.isEmpty) {
      return RoundCorpusSummary(plan.round, 0, 0, 0, 0, 0)
    }

    val parallelism = Math.max(1, Math.min(config.parallelism, work.size))
    val root = config.path
    val round = plan.round
    val formatMix = config.formatMix
    val density = config.textDensityPerKb
    val mtimeSpread = config.mtimeSpreadSeconds
    val baseMtime =
      config.baseModificationTimeMillis + round.toLong * CorpusPlanner.roundMtimeStride(mtimeSpread)
    val allocationList = allocations.toList

    val bytesWritten = spark.sparkContext
      .parallelize(work, parallelism)
      .mapPartitions { partition =>
        val conf = serializableConf.value
        var written = 0L
        partition.foreach { case (index, shrink) =>
          val tier = CorpusPlanner.tierFor(index, allocationList)
          val extension = DocumentWriter.extensionFor(index, formatMix)
          val textChars = DocumentWriter.textCharsFor(tier.sizeBytes, extension, density, shrink)
          val path = new Path(DocumentWriter.pathFor(root, index, extension))
          val fs = path.getFileSystem(conf)
          val out = new BufferedOutputStream(fs.create(path, true), 1 << 16)
          try {
            DocumentWriter.write(out, index, round, tier.sizeBytes, extension, textChars)
          } finally {
            out.close()
          }
          if (mtimeSpread > 0) {
            // Spreading modification times is only meaningful where the filesystem lets us set
            // them; object stores stamp their own, so the spread there is whatever upload takes.
            val offset = Math.abs(DocumentWriter.mix64(index)) % (mtimeSpread * 1000L)
            try {
              fs.setTimes(path, baseMtime + offset, -1L)
            } catch {
              case _: UnsupportedOperationException => ()
              case _: java.io.IOException => ()
            }
          }
          written += tier.sizeBytes
        }
        Iterator.single(written)
      }
      .reduce(_ + _)

    val summary = RoundCorpusSummary(
      round = plan.round,
      inserts = plan.inserts.size.toLong,
      updates = plan.updates.size.toLong,
      shrinks = plan.shrinks.size.toLong,
      bytesWritten = bytesWritten,
      elapsedMillis = System.currentTimeMillis() - startedAt)
    println(
      f"[corpus] round ${summary.round}%d: ${summary.inserts}%,d inserts, ${summary.updates}%,d updates " +
        f"(${summary.shrinks}%,d shrinking), ${summary.bytesWritten}%,d bytes in ${summary.elapsedMillis}%,d ms")
    summary
  }

  def printPlan(
      config: CorpusGeneratorConfig,
      plans: Seq[RoundPlan],
      allocations: Seq[TierAllocation]): Unit = {
    val totalDocs = plans.map(_.inserts.size.toLong).sum
    val totalBytes = allocations.map(a => a.count * a.tier.sizeBytes).sum
    println(s"""
                |${"=" * 90}
                |Corpus plan for ${config.path}
                |  rounds            ${config.numRounds} (starting at ${config.startRound})
                |  documents         $totalDocs
                |  bytes             $totalBytes
                |  tiers             ${config.tiers
                .map(t => s"${t.name}=${t.byteShare}")
                .mkString(",")}
                |  formats           ${config.formatMix
                .map { case (e, w) => s"$e=$w" }
                .mkString(",")}
                |  update ratio      ${config.updateRatio} (shrink ${config.shrinkRatio})
                |  text density      ${config.textDensityPerKb} chars/KB
                |${"=" * 90}
                |""".stripMargin)
    allocations
      .groupBy(_.tier.name)
      .toSeq
      .sortBy(_._1)
      .foreach { case (name, group) =>
        println(f"  tier $name%-8s ${group.map(_.count).sum}%,12d documents")
      }
  }
}

object DocumentCorpusGenerator {

  def main(args: Array[String]): Unit = {
    val config = DocumentCorpusGeneratorParser.parse(args)
    val spark = SparkSession.builder().appName("lake-loader-unstructured-corpus").getOrCreate()
    try {
      new DocumentCorpusGenerator(spark).generate(config)
    } finally {
      spark.stop()
    }
  }
}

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

import ai.onehouse.lakeloader.unstructured.configs.UnstructuredLoaderConfig
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

case class PipelineMetrics(
    assetRows: Long,
    chunkRows: Long,
    fanOut: Double,
    parseStatusCounts: Map[String, Long],
    inlineBlobs: Long,
    pointerBlobs: Long,
    orphanChunks: Long,
    partitionSkew: Seq[(String, Long)])

object UnstructuredMetricsReporter {

  def report(
      spark: SparkSession,
      config: UnstructuredLoaderConfig,
      assetPath: String,
      chunkPath: String,
      rounds: Seq[RoundLoadSummary]): PipelineMetrics = {
    val assets = spark.read.format("hudi").load(assetPath)
    val chunks =
      if (config.skipChunkTable) None else Some(spark.read.format("hudi").load(chunkPath))
    val metrics = collect(assets, chunks)
    print(config, metrics, rounds)
    metrics
  }

  def collect(assets: DataFrame, chunks: Option[DataFrame]): PipelineMetrics = {
    val assetRows = assets.count()
    val chunkRows = chunks.map(_.count()).getOrElse(0L)

    PipelineMetrics(
      assetRows = assetRows,
      chunkRows = chunkRows,
      fanOut = if (assetRows == 0) 0.0 else chunkRows.toDouble / assetRows.toDouble,
      parseStatusCounts = GuardRails.parseStatusCounts(assets),
      inlineBlobs = assets.filter(col("content.type") === "INLINE").count(),
      pointerBlobs = assets.filter(col("content.type") === "OUT_OF_LINE").count(),
      orphanChunks = chunks.map(orphanChunkCount(assets, _)).getOrElse(0L),
      partitionSkew = chunks.map(partitionSkew).getOrElse(Seq.empty))
  }

  /**
   * A shrunk document leaves its surplus chunk rows behind: job 2 upserts segment ids 0..N-1 for
   * the new version and never touches N..M-1, so those survive pointing past the end of the current
   * text and queries return them as current. The asset table is the source of truth for the current
   * length, so no side manifest is needed.
   */
  def orphanChunkCount(assets: DataFrame, chunks: DataFrame): Long = {
    val currentLengths = assets
      .select(
        col("path").as("a_path"),
        coalesce(length(col("extracted_text")), lit(0)).as("text_len"))
    chunks
      .join(currentLengths, chunks("asset_path") === currentLengths("a_path"), "inner")
      .filter(col("char_start") >= col("text_len"))
      .count()
  }

  def partitionSkew(chunks: DataFrame): Seq[(String, Long)] = {
    import chunks.sparkSession.implicits._
    chunks
      .groupBy("extension")
      .count()
      .as[(String, Long)]
      .collect()
      .toSeq
      .sortBy(-_._2)
  }

  private def print(
      config: UnstructuredLoaderConfig,
      metrics: PipelineMetrics,
      rounds: Seq[RoundLoadSummary]): Unit = {
    val line = "=" * 90
    println(s"\n$line\nUnstructured ingestion summary${if (config.experimentId.isEmpty) ""
      else s" [${config.experimentId}]"}\n$line")

    println(
      f"${"round"}%-8s${"asset ms"}%12s${"chunk ms"}%12s${"asset rows"}%14s${"chunk rows"}%14s")
    rounds.foreach { r =>
      println(
        f"${r.round}%-8d${r.assetSyncMillis}%,12d${r.chunkSyncMillis}%,12d${r.assetRows}%,14d${r.chunkRows}%,14d")
    }

    println(f"\nassets              ${metrics.assetRows}%,d")
    println(f"chunks              ${metrics.chunkRows}%,d")
    println(f"fan-out             ${metrics.fanOut}%.2fx")
    println(
      f"blob placement      ${metrics.inlineBlobs}%,d inline / ${metrics.pointerBlobs}%,d pointer")
    println(
      s"parse status        ${metrics.parseStatusCounts.toSeq.sortBy(-_._2).map { case (k, v) => s"$k=$v" }.mkString(", ")}")
    println(f"orphan chunks       ${metrics.orphanChunks}%,d")

    if (metrics.partitionSkew.nonEmpty) {
      val total = metrics.partitionSkew.map(_._2).sum
      val top = metrics.partitionSkew.head
      println(
        f"chunk partitions    ${metrics.partitionSkew.size}%d, largest '${top._1}%s' at ${top._2 * 100.0 / total}%.1f%% of rows")
    }
    println(line)
  }
}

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

import ai.onehouse.lakeloader.metrics.MetricsCollector
import ai.onehouse.lakeloader.unstructured.configs.UnstructuredLoaderConfig
import ai.onehouse.lakeloader.unstructured.parser.UnstructuredIncrementalLoaderParser
import org.apache.hudi.common.config.TypedProperties
import org.apache.hudi.common.model.WriteOperationType
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.utilities.streamer.HoodieStreamer
import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.sql.SparkSession

import java.time.Instant
import java.util.{ArrayList => JArrayList}

import scala.collection.JavaConverters._

object TableRoles {
  val AssetRecordKey = "path"
  val AssetPartitionPath = "extension"
  val PrecombineField = "modification_time"
  val ChunkRecordKey = "asset_path,segment_id"

  val UnstructuredSource = "org.apache.hudi.utilities.sources.UnstructuredFileDFSSource"
  val IncrSource = "org.apache.hudi.utilities.sources.HoodieIncrSource"
  val SqlTransformer = "org.apache.hudi.utilities.transform.SqlQueryBasedTransformer"
  val EmbeddingTransformer = "org.apache.hudi.utilities.transform.embedding.EmbeddingTransformer"
  val ComplexKeyGenerator = "org.apache.hudi.keygen.ComplexKeyGenerator"

  /**
   * The fan-out. A Hudi transformer is Dataset to Dataset, so it may return more rows than it
   * received, which is the entire mechanism turning one asset row into many chunk rows.
   */
  val ChunkFanOutSql: String =
    "SELECT path AS asset_path, file_name, extension, modification_time, " +
      "CAST(c.chunk_id AS INT) AS segment_id, c.text AS text, " +
      "CAST(c.char_start AS INT) AS char_start " +
      "FROM <SRC> LATERAL VIEW explode(chunks) t AS c"
}

case class RoundLoadSummary(
    round: Int,
    assetSyncMillis: Long,
    chunkSyncMillis: Long,
    assetRows: Long,
    chunkRows: Long)

/**
 * Drives both HoodieStreamer jobs once per round and times each.
 *
 * Both run in-process rather than through spark-submit: the properties override takes precedence
 * over any props file, so nothing has to be staged on disk, and wall-clock boundaries are exact.
 */
class UnstructuredIncrementalLoader(val spark: SparkSession) extends Serializable {

  val assetMetrics: MetricsCollector = new MetricsCollector()
  val chunkMetrics: MetricsCollector = new MetricsCollector()

  def run(config: UnstructuredLoaderConfig): Seq[RoundLoadSummary] = {
    GuardRails.requireBatchFileCountBound()

    val jssc = JavaSparkContext.fromSparkContext(spark.sparkContext)
    val assetPath = s"${trimTrailingSlash(config.outputPath)}/${config.assetTableName}"
    val chunkPath = s"${trimTrailingSlash(config.outputPath)}/${config.chunkTableName}"

    val summaries = (config.startRound until config.numRounds).map { round =>
      runRound(config, round, assetPath, chunkPath, jssc)
    }

    UnstructuredMetricsReporter.report(spark, config, assetPath, chunkPath, summaries)
    summaries
  }

  def assetPathOf(config: UnstructuredLoaderConfig): String =
    s"${trimTrailingSlash(config.outputPath)}/${config.assetTableName}"

  def chunkPathOf(config: UnstructuredLoaderConfig): String =
    s"${trimTrailingSlash(config.outputPath)}/${config.chunkTableName}"

  /** One round is one sync of each job. Kept public so an orchestrator can interleave it with generation. */
  def runRound(
      config: UnstructuredLoaderConfig,
      round: Int,
      assetPath: String,
      chunkPath: String,
      jssc: JavaSparkContext): RoundLoadSummary = {
    GuardRails.requireFreeSpace(
      new java.io.File(localRootOf(config.outputPath)),
      config.minFreeSpaceBytes)

    val assetStart = Instant.now()
    runAssetSync(config, assetPath, jssc)
    val assetEnd = Instant.now()
    assetMetrics.recordBatch(round, assetStart, assetEnd, success = true)

    var chunkMillis = 0L
    if (!config.skipChunkTable) {
      val chunkStart = Instant.now()
      runChunkSync(config, assetPath, chunkPath, jssc)
      val chunkEnd = Instant.now()
      chunkMetrics.recordBatch(round, chunkStart, chunkEnd, success = true)
      chunkMillis = java.time.Duration.between(chunkStart, chunkEnd).toMillis
    }

    if (round == config.startRound) {
      verifyFirstRound(config, assetPath, chunkPath)
    }

    val summary = RoundLoadSummary(
      round = round,
      assetSyncMillis = java.time.Duration.between(assetStart, assetEnd).toMillis,
      chunkSyncMillis = chunkMillis,
      assetRows = countRows(assetPath),
      chunkRows = if (config.skipChunkTable) 0L else countRows(chunkPath))
    println(
      f"[load] round ${summary.round}%d: assets ${summary.assetRows}%,d in ${summary.assetSyncMillis}%,d ms, " +
        f"chunks ${summary.chunkRows}%,d in ${summary.chunkSyncMillis}%,d ms")
    summary
  }

  def runAssetSync(
      config: UnstructuredLoaderConfig,
      assetPath: String,
      jssc: JavaSparkContext): Unit = {
    val props = baseWriteProps(config)
    props.setProperty("hoodie.streamer.source.dfs.root", config.corpusPath)
    props.setProperty("hoodie.datasource.write.recordkey.field", TableRoles.AssetRecordKey)
    props.setProperty("hoodie.datasource.write.partitionpath.field", TableRoles.AssetPartitionPath)
    props.setProperty("hoodie.datasource.write.precombine.field", TableRoles.PrecombineField)

    val prefix = "hoodie.streamer.source.unstructured."
    props.setProperty(prefix + "blob.inline.max.bytes", config.blobInlineMaxBytes.toString)
    props.setProperty(prefix + "max.files.per.batch", config.maxFilesPerBatch.toString)
    props.setProperty(prefix + "parse.enabled", config.parseEnabled.toString)
    props.setProperty(prefix + "parse.max.bytes", config.parseMaxBytes.toString)
    props.setProperty(prefix + "parse.max.text.chars", config.parseMaxTextChars.toString)
    props.setProperty(prefix + "chunk.size.chars", config.chunkSizeChars.toString)
    props.setProperty(prefix + "chunk.overlap.chars", config.chunkOverlapChars.toString)

    val cfg = new HoodieStreamer.Config()
    cfg.targetBasePath = assetPath
    cfg.targetTableName = config.assetTableName
    cfg.tableType = "COPY_ON_WRITE"
    cfg.sourceClassName = TableRoles.UnstructuredSource
    cfg.sourceOrderingFields = TableRoles.PrecombineField
    cfg.operation = WriteOperationType.UPSERT
    cfg.enableHiveSync = false
    cfg.enableMetaSync = false

    sync(cfg, props, jssc)
  }

  def runChunkSync(
      config: UnstructuredLoaderConfig,
      assetPath: String,
      chunkPath: String,
      jssc: JavaSparkContext): Unit = {
    val props = baseWriteProps(config)
    props.setProperty("hoodie.streamer.source.hoodieincr.path", assetPath)
    props.setProperty(
      "hoodie.streamer.source.hoodieincr.missing.checkpoint.strategy",
      "READ_UPTO_LATEST_COMMIT")
    props.setProperty("hoodie.streamer.transformer.sql", TableRoles.ChunkFanOutSql)

    val prefix = "hoodie.streamer.transformer.embedding."
    props.setProperty(prefix + "provider.class", config.embeddingProvider)
    props.setProperty(prefix + "source.column", "text")
    props.setProperty(prefix + "target.column", "embedding")
    props.setProperty(prefix + "dimension", config.embeddingDimension.toString)
    props.setProperty(prefix + "batch.size", config.embeddingBatchSize.toString)
    props.setProperty(prefix + "max.inflight.requests", config.embeddingMaxInflight.toString)
    props.setProperty(prefix + "max.concurrent.requests", config.embeddingMaxConcurrent.toString)

    props.setProperty("hoodie.datasource.write.recordkey.field", TableRoles.ChunkRecordKey)
    props.setProperty("hoodie.datasource.write.keygenerator.class", TableRoles.ComplexKeyGenerator)
    props.setProperty("hoodie.datasource.write.partitionpath.field", TableRoles.AssetPartitionPath)
    props.setProperty("hoodie.datasource.write.precombine.field", TableRoles.PrecombineField)

    val cfg = new HoodieStreamer.Config()
    cfg.targetBasePath = chunkPath
    cfg.targetTableName = config.chunkTableName
    cfg.tableType = "COPY_ON_WRITE"
    cfg.sourceClassName = TableRoles.IncrSource
    cfg.sourceOrderingFields = TableRoles.PrecombineField
    cfg.operation = WriteOperationType.UPSERT
    cfg.enableHiveSync = false
    cfg.enableMetaSync = false
    val transformers = new JArrayList[String]()
    transformers.add(TableRoles.SqlTransformer)
    transformers.add(TableRoles.EmbeddingTransformer)
    cfg.transformerClassNames = transformers

    sync(cfg, props, jssc)
  }

  private def sync(
      cfg: HoodieStreamer.Config,
      props: TypedProperties,
      jssc: JavaSparkContext): Unit = {
    val streamer = new HoodieStreamer(cfg, jssc, HOption.of(props))
    streamer.sync()
  }

  /** Table services are off by scope, so nothing but the ingest write itself is being timed. */
  private def baseWriteProps(config: UnstructuredLoaderConfig): TypedProperties = {
    val props = new TypedProperties()
    props.setProperty("hoodie.compact.inline", "false")
    props.setProperty("hoodie.compact.schedule.inline", "false")
    props.setProperty("hoodie.clustering.inline", "false")
    props.setProperty("hoodie.clustering.async.enabled", "false")
    props.setProperty("hoodie.clean.automatic", "false")
    config.streamerOptions.foreach { case (k, v) => props.setProperty(k, v) }
    props
  }

  def verifyFirstRound(
      config: UnstructuredLoaderConfig,
      assetPath: String,
      chunkPath: String): Unit = {
    val assets = spark.read.format("hudi").load(assetPath)
    GuardRails.requireNonZeroParseSuccess(GuardRails.parseStatusCounts(assets))
    GuardRails.requireLogicalType(assets.schema, "content", "BLOB")
    if (!config.skipChunkTable) {
      val chunks = spark.read.format("hudi").load(chunkPath)
      GuardRails.requireLogicalType(
        chunks.schema,
        "embedding",
        s"VECTOR(${config.embeddingDimension})")
    }
    println("[guard] parse rate, BLOB and VECTOR logical types all verified after the first round")
  }

  private def countRows(path: String): Long =
    try {
      spark.read.format("hudi").load(path).count()
    } catch {
      case _: Exception => 0L
    }

  def trimTrailingSlash(path: String): String =
    if (path.endsWith("/")) path.dropRight(1) else path

  /** Free space only means something for a local path; object stores have none to report. */
  private def localRootOf(path: String): String =
    if (path.contains("://")) System.getProperty("java.io.tmpdir") else path
}

object UnstructuredIncrementalLoader {

  def main(args: Array[String]): Unit = {
    val config = UnstructuredIncrementalLoaderParser.parse(args)
    val spark = SparkSession.builder().appName("lake-loader-unstructured-load").getOrCreate()
    try {
      new UnstructuredIncrementalLoader(spark).run(config)
    } finally {
      spark.stop()
    }
  }
}

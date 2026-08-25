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

import ai.onehouse.lakeloader.unstructured.configs.{CorpusGeneratorConfig, UnstructuredLoaderConfig}
import ai.onehouse.lakeloader.unstructured.corpus.SizeTier
import ai.onehouse.lakeloader.unstructured.parser.FormatMix
import ai.onehouse.lakeloader.unstructured.util.SerializableHadoopConf
import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.sql.SparkSession
import scopt.OptionParser

case class BenchmarkConfig(
    corpus: CorpusGeneratorConfig = CorpusGeneratorConfig(),
    loader: UnstructuredLoaderConfig = UnstructuredLoaderConfig(),
    interleaved: Boolean = true)

/**
 * Runs generation and ingestion together, which is the only way the upsert path executes.
 *
 * Because the corpus is a single folder that grows, generating every round before loading leaves
 * the source facing the final state on its first sync: one bulk round followed by empty ones, and
 * no upsert ever happens. Interleaving each generation round with its sync is what makes round N's
 * rewrites arrive as updates.
 *
 * The drain mode is the deliberate exception. It generates the whole corpus first and then syncs
 * repeatedly until the source reports no new data, which is what exercises the file-count bound and
 * the resumable checkpoint. That workload is pure insert by construction.
 */
object UnstructuredBenchmark {

  val parser: OptionParser[BenchmarkConfig] =
    new scopt.OptionParser[BenchmarkConfig]("lake-loader | unstructured benchmark") {
      head("Generates a document corpus and ingests it into the asset and chunk tables")

      opt[String]('c', "corpus-path")
        .required()
        .action((x, c) =>
          c.copy(corpus = c.corpus.copy(path = x), loader = c.loader.copy(corpusPath = x)))
        .text("Corpus root, a single folder that grows across rounds")

      opt[String]('o', "output-path")
        .required()
        .action((x, c) => c.copy(loader = c.loader.copy(outputPath = x)))
        .text("Root under which the asset and chunk tables are written")

      opt[Int]("number-rounds")
        .action((x, c) =>
          c.copy(corpus = c.corpus.copy(numRounds = x), loader = c.loader.copy(numRounds = x)))
        .text("Rounds to generate and ingest. Default: 3")

      opt[String]("bytes-per-round")
        .action((x, c) =>
          c.copy(corpus =
            c.corpus.copy(bytesPerRound = x.split(",").map(s => SizeTier.parseSize(s.trim)).toSeq)))
        .text("Bytes of NEW documents per round, comma separated. The last value repeats.")

      opt[String]("size-tiers")
        .action((x, c) => c.copy(corpus = c.corpus.copy(tiers = SizeTier.parseTiers(x))))
        .text("Byte share per size tier. Default: 1MB=0.5,100MB=0.4,1GB=0.1")

      opt[String]("format-mix")
        .action((x, c) => c.copy(corpus = c.corpus.copy(formatMix = FormatMix.parse(x))))
        .text("Extension weights, which set write skew directly")

      opt[Double]("update-ratio")
        .action((x, c) => c.copy(corpus = c.corpus.copy(updateRatio = x)))
        .text("Fraction of the existing population rewritten each round")

      opt[Double]("shrink-ratio")
        .action((x, c) => c.copy(corpus = c.corpus.copy(shrinkRatio = x)))
        .text("Fraction of updates that shrink, leaving stale chunk rows behind")

      opt[Double]("text-density")
        .action((x, c) => c.copy(corpus = c.corpus.copy(textDensityPerKb = x)))
        .text("Extractable characters per KB of file, which sets chunk fan-out")

      opt[Long]("mtime-spread-seconds")
        .action((x, c) => c.copy(corpus = c.corpus.copy(mtimeSpreadSeconds = x)))
        .text("Modification-time jitter within a round; 0 forces the degenerate case")

      opt[Int]("parallelism")
        .action((x, c) => c.copy(corpus = c.corpus.copy(parallelism = x)))
        .text("Spark parallelism for corpus writes")

      opt[Int]("max-files-per-batch")
        .action((x, c) => c.copy(loader = c.loader.copy(maxFilesPerBatch = x)))
        .text("Files ingested per sync. Bounds processing, not listing.")

      opt[String]("blob-inline-max-bytes")
        .action((x, c) =>
          c.copy(loader = c.loader.copy(blobInlineMaxBytes = SizeTier.parseSize(x))))
        .text("Inline versus pointer blob threshold. Default: 1MB")

      opt[Int]("embedding-dimension")
        .action((x, c) => c.copy(loader = c.loader.copy(embeddingDimension = x)))
        .text("Vector dimension. Default: 768")

      opt[Boolean]("parse-enabled")
        .action((x, c) => c.copy(loader = c.loader.copy(parseEnabled = x)))
        .text("Toggles Tika parsing, for the A/B that isolates parse cost")

      opt[Unit]("skip-chunk-table")
        .action((_, c) => c.copy(loader = c.loader.copy(skipChunkTable = true)))
        .text("Run job 1 only, leaving the vector table untouched")

      opt[String]('e', "experiment-id")
        .action((x, c) => c.copy(loader = c.loader.copy(experimentId = x)))
        .text("Run identifier used in the summary")

      opt[Boolean]("interleaved")
        .action((x, c) => c.copy(interleaved = x))
        .text(
          "true generates each round then ingests it, exercising upserts. false generates the " +
            "whole corpus first and drains it over repeated syncs, which is pure insert. Default: true")
    }

  def main(args: Array[String]): Unit = {
    val config = parser
      .parse(args, BenchmarkConfig())
      .getOrElse(throw new IllegalArgumentException("Invalid benchmark arguments"))

    val spark = SparkSession.builder().appName("lake-loader-unstructured-benchmark").getOrCreate()
    try {
      run(spark, config)
    } finally {
      spark.stop()
    }
  }

  def run(spark: SparkSession, config: BenchmarkConfig): Seq[RoundLoadSummary] = {
    val generator = new DocumentCorpusGenerator(spark)
    val loader = new UnstructuredIncrementalLoader(spark)
    GuardRails.requireBatchFileCountBound()

    val jssc = JavaSparkContext.fromSparkContext(spark.sparkContext)
    val assetPath = loader.assetPathOf(config.loader)
    val chunkPath = loader.chunkPathOf(config.loader)
    val (plans, allocations) = generator.plan(config.corpus)
    generator.printPlan(config.corpus, plans, allocations)
    val serializableConf = SerializableHadoopConf(spark.sparkContext.hadoopConfiguration)

    val summaries =
      if (config.interleaved) {
        plans.map { plan =>
          generator.generateRound(config.corpus, plan, allocations, serializableConf)
          loader.runRound(config.loader, plan.round, assetPath, chunkPath, jssc)
        }
      } else {
        plans.foreach(plan =>
          generator.generateRound(config.corpus, plan, allocations, serializableConf))
        (0 until config.loader.numRounds).map(round =>
          loader.runRound(config.loader, round, assetPath, chunkPath, jssc))
      }

    UnstructuredMetricsReporter.report(spark, config.loader, assetPath, chunkPath, summaries)
    summaries
  }
}

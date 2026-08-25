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

package ai.onehouse.lakeloader.unstructured.parser

import ai.onehouse.lakeloader.unstructured.configs.{CorpusGeneratorConfig, UnstructuredLoaderConfig}
import ai.onehouse.lakeloader.unstructured.corpus.SizeTier
import scopt.OptionParser

object FormatMix {

  /** Parses `html=0.6,txt=0.3,xml=0.1`. Weights must sum to 1 so skew is stated, not implied. */
  def parse(spec: String): Seq[(String, Double)] = {
    val mix = spec
      .split(",")
      .map(_.trim)
      .filter(_.nonEmpty)
      .map { entry =>
        entry.split("=") match {
          case Array(ext, weight) => (ext.trim.toLowerCase, weight.trim.toDouble)
          case _ =>
            throw new IllegalArgumentException(
              s"Cannot parse format '$entry'. Expected <extension>=<weight>, e.g. html=0.6.")
        }
      }
      .toSeq
    require(mix.nonEmpty, "Format mix must not be empty")
    val total = mix.map(_._2).sum
    require(Math.abs(total - 1.0) < 1e-6, s"Format weights must sum to 1.0, got $total")
    mix
  }
}

object DocumentCorpusGeneratorParser {

  val parser: OptionParser[CorpusGeneratorConfig] =
    new scopt.OptionParser[CorpusGeneratorConfig]("lake-loader | document corpus generator") {
      head("Document corpus generator usage")

      opt[String]('p', "path")
        .required()
        .action((x, c) => c.copy(path = x))
        .text("Corpus root. A single folder that grows across rounds, not one folder per round.")

      opt[Int]("number-rounds")
        .action((x, c) => c.copy(numRounds = x))
        .text("Number of rounds to generate. Default: 3")

      opt[Int]("start-round")
        .action((x, c) => c.copy(startRound = x))
        .text("First round to materialise, for resuming. Default: 0")

      opt[String]("bytes-per-round")
        .action((x, c) =>
          c.copy(bytesPerRound = x.split(",").map(s => SizeTier.parseSize(s.trim)).toSeq))
        .text(
          "Bytes of NEW documents per round, comma separated. The last value repeats. Default: 1GB")

      opt[String]("size-tiers")
        .action((x, c) => c.copy(tiers = SizeTier.parseTiers(x)))
        .text("Byte share per document size tier. Default: 1MB=0.5,100MB=0.4,1GB=0.1")

      opt[String]("format-mix")
        .action((x, c) => c.copy(formatMix = FormatMix.parse(x)))
        .text("Extension weights, which set write skew directly. Default: html=0.6,txt=0.3,xml=0.1")

      opt[Double]("update-ratio")
        .action((x, c) => c.copy(updateRatio = x))
        .text("Fraction of the existing population rewritten each round. Default: 0.2")

      opt[Double]("shrink-ratio")
        .action((x, c) => c.copy(shrinkRatio = x))
        .text(
          "Fraction of updates that shrink the document, leaving stale chunk rows. Default: 0.0")

      opt[Double]("text-density")
        .action((x, c) => c.copy(textDensityPerKb = x))
        .text("Extractable characters per KB of file, which sets chunk fan-out. Default: 69")

      opt[Long]("mtime-spread-seconds")
        .action((x, c) => c.copy(mtimeSpreadSeconds = x))
        .text(
          "Modification-time jitter within a round. 0 forces the degenerate single-mtime case. Default: 60")

      opt[Long]("seed")
        .action((x, c) => c.copy(seed = x))
        .text("Generator seed. Content is a pure function of (index, round, seed).")

      opt[Int]("parallelism")
        .action((x, c) => c.copy(parallelism = x))
        .text("Spark parallelism for corpus writes. Default: 32")
    }

  def parse(args: Array[String]): CorpusGeneratorConfig =
    parser
      .parse(args, CorpusGeneratorConfig())
      .getOrElse(throw new IllegalArgumentException("Invalid corpus generator arguments"))
}

object UnstructuredIncrementalLoaderParser {

  val parser: OptionParser[UnstructuredLoaderConfig] =
    new scopt.OptionParser[UnstructuredLoaderConfig](
      "lake-loader | unstructured incremental loader") {
      head("Unstructured incremental loader usage")

      opt[String]('i', "corpus-path")
        .required()
        .action((x, c) => c.copy(corpusPath = x))
        .text("Corpus root produced by the document corpus generator")

      opt[String]('o', "output-path")
        .required()
        .action((x, c) => c.copy(outputPath = x))
        .text("Root under which the asset and chunk tables are written")

      opt[Int]("number-rounds")
        .action((x, c) => c.copy(numRounds = x))
        .text("Number of rounds (syncs) to run. Default: 3")

      opt[Int]("start-round")
        .action((x, c) => c.copy(startRound = x))
        .text("First round to run. Default: 0")

      opt[String]('e', "experiment-id")
        .action((x, c) => c.copy(experimentId = x))
        .text("Run identifier used in the summary")

      opt[String]("asset-table-name")
        .action((x, c) => c.copy(assetTableName = x))
        .text("Asset table name. Default: assets")

      opt[String]("chunk-table-name")
        .action((x, c) => c.copy(chunkTableName = x))
        .text("Chunk table name. Default: chunks")

      opt[String]("embedding-provider")
        .action((x, c) => c.copy(embeddingProvider = x))
        .text(
          "EmbeddingProvider class. Defaults to the synthetic provider, which makes no HTTP call.")

      opt[Int]("embedding-dimension")
        .action((x, c) => c.copy(embeddingDimension = x))
        .text("Vector dimension. Default: 768")

      opt[Int]("embedding-batch-size")
        .action((x, c) => c.copy(embeddingBatchSize = x))
        .text("Texts per embedding request. Default: 128")

      opt[Int]("embedding-max-concurrent")
        .action((x, c) => c.copy(embeddingMaxConcurrent = x))
        .text("JVM-wide cap on embedding requests in flight. Default: 4")

      opt[Int]("max-files-per-batch")
        .action((x, c) => c.copy(maxFilesPerBatch = x))
        .text("Files ingested per sync. Bounds processing, not listing. Default: 10000")

      opt[String]("blob-inline-max-bytes")
        .action((x, c) => c.copy(blobInlineMaxBytes = SizeTier.parseSize(x)))
        .text("Inline versus pointer blob threshold. Default: 1MB")

      opt[Boolean]("parse-enabled")
        .action((x, c) => c.copy(parseEnabled = x))
        .text("Toggles Tika parsing, for the A/B that isolates parse cost. Default: true")

      opt[String]("parse-max-bytes")
        .action((x, c) => c.copy(parseMaxBytes = SizeTier.parseSize(x)))
        .text("Largest file Tika will attempt; above it the row is still ingested. Default: 128MB")

      opt[Int]("parse-max-text-chars")
        .action((x, c) => c.copy(parseMaxTextChars = x))
        .text("Extracted text kept before TRUNCATED. Default: 1000000")

      opt[Int]("chunk-size-chars")
        .action((x, c) => c.copy(chunkSizeChars = x))
        .text("Chunk width. Default: 2000")

      opt[Int]("chunk-overlap-chars")
        .action((x, c) => c.copy(chunkOverlapChars = x))
        .text("Chunk overlap. Default: 200")

      opt[Unit]("skip-chunk-table")
        .action((_, c) => c.copy(skipChunkTable = true))
        .text("Run job 1 only, leaving the vector table untouched")

      opt[String]("min-free-space")
        .action((x, c) => c.copy(minFreeSpaceBytes = SizeTier.parseSize(x)))
        .text("Abort before a round if free space is below this. Cleaning is off, so storage only grows.")

      opt[Map[String, String]]("streamer-options")
        .action((x, c) => c.copy(streamerOptions = x))
        .text("Arbitrary Hudi properties, as key=value,key=value")
    }

  def parse(args: Array[String]): UnstructuredLoaderConfig =
    parser
      .parse(args, UnstructuredLoaderConfig())
      .getOrElse(throw new IllegalArgumentException("Invalid loader arguments"))
}

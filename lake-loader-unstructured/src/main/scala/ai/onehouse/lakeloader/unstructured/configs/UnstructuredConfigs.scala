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

package ai.onehouse.lakeloader.unstructured.configs

import ai.onehouse.lakeloader.unstructured.corpus.SizeTier

/**
 * @param bytesPerRound bytes of NEW documents per round; the last entry repeats if the list is
 *                      shorter than the round count, mirroring --number-records-per-round
 * @param updateRatio   fraction of the population existing at the start of a round that it rewrites
 * @param textDensityPerKb extractable characters per KB of file, which decouples document size
 *                      from chunk fan-out. Ignored for txt, which is all text by definition.
 */
case class CorpusGeneratorConfig(
    path: String = "",
    numRounds: Int = 3,
    startRound: Int = 0,
    bytesPerRound: Seq[Long] = Seq(1024L * 1024L * 1024L),
    tiers: Seq[SizeTier] = SizeTier.parseTiers("1MB=0.5,100MB=0.4,1GB=0.1"),
    formatMix: Seq[(String, Double)] = Seq("html" -> 0.6, "txt" -> 0.3, "xml" -> 0.1),
    updateRatio: Double = 0.2,
    shrinkRatio: Double = 0.0,
    textDensityPerKb: Double = 69.0,
    mtimeSpreadSeconds: Long = 60L,
    baseModificationTimeMillis: Long = 1700000000000L,
    seed: Long = 378294793957830L,
    parallelism: Int = 32)

/**
 * @param embeddingProvider fully qualified EmbeddingProvider implementation; the synthetic default
 *                          removes the HTTP term that otherwise dominates pipeline wall clock
 * @param maxFilesPerBatch  bounds a batch by file count. Its absence is what lets the driver-side
 *                          listing exhaust heap, so the loader refuses to run without support for it.
 */
case class UnstructuredLoaderConfig(
    corpusPath: String = "",
    outputPath: String = "",
    numRounds: Int = 3,
    startRound: Int = 0,
    experimentId: String = "",
    assetTableName: String = "assets",
    chunkTableName: String = "chunks",
    embeddingProvider: String =
      "ai.onehouse.lakeloader.unstructured.embedding.SyntheticEmbeddingProvider",
    embeddingDimension: Int = 768,
    embeddingBatchSize: Int = 128,
    embeddingMaxInflight: Int = 2,
    embeddingMaxConcurrent: Int = 4,
    maxFilesPerBatch: Int = 10000,
    blobInlineMaxBytes: Long = 1024L * 1024L,
    parseEnabled: Boolean = true,
    parseMaxBytes: Long = 128L * 1024L * 1024L,
    parseMaxTextChars: Int = 1000000,
    chunkSizeChars: Int = 2000,
    chunkOverlapChars: Int = 200,
    skipChunkTable: Boolean = false,
    minFreeSpaceBytes: Long = 0L,
    streamerOptions: Map[String, String] = Map.empty)

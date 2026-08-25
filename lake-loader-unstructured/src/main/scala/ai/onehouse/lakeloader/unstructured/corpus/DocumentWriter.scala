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

package ai.onehouse.lakeloader.unstructured.corpus

import java.io.OutputStream
import java.nio.charset.StandardCharsets

/**
 * Generates document bytes deterministically from `(index, round)` and streams them out.
 *
 * Nothing is materialised whole: the largest tier is a gigabyte per document, so content is
 * emitted in fixed-size blocks.
 */
object DocumentWriter {

  val SupportedExtensions: Seq[String] = Seq("txt", "html", "xml")

  private val BlockBytes = 64 * 1024
  private val ShrinkFactor = 0.25

  private val Vocabulary: Array[String] = Array(
    "storage",
    "ingestion",
    "commit",
    "timeline",
    "partition",
    "record",
    "vector",
    "embedding",
    "document",
    "chunk",
    "index",
    "cluster",
    "compaction",
    "snapshot",
    "lakehouse",
    "throughput",
    "latency",
    "checkpoint",
    "manifest",
    "schema",
    "column",
    "predicate",
    "segment",
    "payload",
    "retrieval",
    "similarity",
    "pipeline",
    "executor",
    "parallelism",
    "batch",
    "shuffle",
    "cache")

  /** Deterministic, and stable for the document's lifetime because both tables partition by it. */
  def extensionFor(index: Long, formatMix: Seq[(String, Double)]): String = {
    require(formatMix.nonEmpty, "format mix must not be empty")
    val bucket = nonNegative(mix64(index * 0x2545f4914f6cdd1dL)).toDouble / Long.MaxValue.toDouble
    var cumulative = 0.0
    val chosen = formatMix.find { case (_, weight) =>
      cumulative += weight
      bucket < cumulative
    }
    chosen.map(_._1).getOrElse(formatMix.last._1)
  }

  /**
   * Two hash-derived levels keep any one directory small, which matters for object-store listing
   * and for HDFS alike.
   */
  def pathFor(root: String, index: Long, extension: String): String = {
    val h = nonNegative(mix64(index))
    val first = f"${h % 64}%02d"
    val second = f"${(h / 64) % 64}%02d"
    val base = if (root.endsWith("/")) root.dropRight(1) else root
    s"$base/$first/$second/doc-$index.$extension"
  }

  /**
   * `txt` is all extractable text by definition, so density applies only to the markup formats
   * where padding can be hidden from the parser.
   */
  def textCharsFor(
      sizeBytes: Long,
      extension: String,
      textDensityPerKb: Double,
      shrink: Boolean): Int = {
    val full =
      if (extension == "txt") sizeBytes
      else (sizeBytes.toDouble / 1024.0 * textDensityPerKb).toLong
    val scaled = if (shrink) (full * ShrinkFactor).toLong else full
    Math.max(1L, Math.min(scaled, Int.MaxValue.toLong)).toInt
  }

  def write(
      out: OutputStream,
      index: Long,
      round: Int,
      sizeBytes: Long,
      extension: String,
      textChars: Int): Unit = {
    val seed = mix64(index * 0x9e3779b97f4a7c15L ^ (round.toLong + 1))
    extension match {
      case "txt" => writeText(out, seed, sizeBytes)
      case "html" => writeMarkup(out, seed, sizeBytes, textChars, HtmlLayout)
      case "xml" => writeMarkup(out, seed, sizeBytes, textChars, XmlLayout)
      case other => throw new IllegalArgumentException(s"Unsupported generated extension: $other")
    }
  }

  private case class Layout(
      header: String,
      footer: String,
      openText: String,
      closeText: String,
      padOpen: String,
      padClose: String)

  private val HtmlLayout = Layout(
    "<html><head><title>generated</title></head><body>\n",
    "</body></html>\n",
    "<p>",
    "</p>\n",
    "<!-- ",
    " -->\n")

  private val XmlLayout = Layout(
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<doc>\n",
    "</doc>\n",
    "<text>",
    "</text>\n",
    "<!-- ",
    " -->\n")

  private def writeText(out: OutputStream, seed: Long, sizeBytes: Long): Unit =
    streamProse(out, seed, sizeBytes)

  /**
   * Padding goes in comments so the parser does not see it, which is what lets file size and
   * extracted-text length be set independently.
   */
  private def writeMarkup(
      out: OutputStream,
      seed: Long,
      sizeBytes: Long,
      textChars: Int,
      layout: Layout): Unit = {
    val header = layout.header.getBytes(StandardCharsets.UTF_8)
    val footer = layout.footer.getBytes(StandardCharsets.UTF_8)
    val openText = layout.openText.getBytes(StandardCharsets.UTF_8)
    val closeText = layout.closeText.getBytes(StandardCharsets.UTF_8)

    out.write(header)
    out.write(openText)
    streamProse(out, seed, textChars.toLong)
    out.write(closeText)

    val written = header.length + openText.length + textChars.toLong + closeText.length
    val remaining = sizeBytes - written - footer.length
    if (remaining > 0) {
      writePadding(out, seed ^ 0x5deece66dL, remaining, layout)
    }
    out.write(footer)
  }

  private def writePadding(
      out: OutputStream,
      seed: Long,
      totalBytes: Long,
      layout: Layout): Unit = {
    val open = layout.padOpen.getBytes(StandardCharsets.UTF_8)
    val close = layout.padClose.getBytes(StandardCharsets.UTF_8)
    val overhead = open.length + close.length
    var left = totalBytes
    var state = seed
    while (left > overhead) {
      val body = Math.min(left - overhead, BlockBytes.toLong).toInt
      out.write(open)
      val buffer = new Array[Byte](body)
      var i = 0
      while (i < body) {
        state = mix64(state)
        // hex keeps the padding free of comment terminators
        buffer(i) = "0123456789abcdef".charAt(((state >>> (i % 16 * 4)) & 0xf).toInt).toByte
        i += 1
      }
      out.write(buffer)
      out.write(close)
      left -= (body + overhead)
    }
    if (left > 0) {
      out.write(Array.fill(left.toInt)(' '.toByte))
    }
  }

  private def streamProse(out: OutputStream, seed: Long, totalBytes: Long): Unit = {
    var left = totalBytes
    var state = seed
    val builder = new StringBuilder(BlockBytes + 32)
    while (left > 0) {
      builder.setLength(0)
      while (builder.length < BlockBytes && builder.length < left) {
        state = mix64(state)
        val word = Vocabulary((nonNegative(state) % Vocabulary.length).toInt)
        builder.append(word)
        // a sentence break every few words keeps the chunker's boundary search realistic
        if ((state & 0xf) == 0) builder.append(". ") else builder.append(' ')
      }
      val block = builder.toString.getBytes(StandardCharsets.UTF_8)
      val take = Math.min(block.length.toLong, left).toInt
      out.write(block, 0, take)
      left -= take
    }
  }

  /** Math.abs(Long.MinValue) is itself negative, which would give a negative array index. */
  def nonNegative(value: Long): Long = value & Long.MaxValue

  def mix64(input: Long): Long = {
    var z = input + 0x9e3779b97f4a7c15L
    z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L
    z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL
    z ^ (z >>> 31)
  }
}

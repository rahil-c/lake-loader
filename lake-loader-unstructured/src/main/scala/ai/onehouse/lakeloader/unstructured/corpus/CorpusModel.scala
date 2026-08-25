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

/**
 * Size tiers rather than a continuous distribution, because the behaviour worth measuring sits at
 * three fixed thresholds: the inline blob cutoff, the parse byte guard, and the extracted-text cap.
 */
case class SizeTier(name: String, sizeBytes: Long, byteShare: Double) {
  require(sizeBytes > 0, s"tier $name must have a positive size")
  require(byteShare > 0.0, s"tier $name must have a positive byte share")
}

object SizeTier {

  private val SizePattern = """(?i)^\s*(\d+(?:\.\d+)?)\s*(B|KB|MB|GB)\s*$""".r

  def parseSize(text: String): Long = text match {
    case SizePattern(value, unit) =>
      val multiplier = unit.toUpperCase match {
        case "B" => 1L
        case "KB" => 1024L
        case "MB" => 1024L * 1024L
        case "GB" => 1024L * 1024L * 1024L
      }
      val bytes = (value.toDouble * multiplier).toLong
      require(bytes > 0, s"size must be positive: $text")
      bytes
    case _ =>
      throw new IllegalArgumentException(
        s"Cannot parse size '$text'. Expected forms like 512KB, 1MB, 100MB, 1GB.")
  }

  /** Parses `1MB=0.5,100MB=0.4,1GB=0.1`, where the values are shares of total bytes. */
  def parseTiers(spec: String): List[SizeTier] = {
    val tiers = spec
      .split(",")
      .map(_.trim)
      .filter(_.nonEmpty)
      .map { entry =>
        entry.split("=") match {
          case Array(size, share) => SizeTier(size.trim, parseSize(size), share.trim.toDouble)
          case _ =>
            throw new IllegalArgumentException(
              s"Cannot parse tier '$entry'. Expected <size>=<byte share>, e.g. 1MB=0.5.")
        }
      }
      .toList
    require(tiers.nonEmpty, "At least one size tier is required")
    val total = tiers.map(_.byteShare).sum
    require(Math.abs(total - 1.0) < 1e-6, s"Size tier byte shares must sum to 1.0, got $total")
    tiers
  }
}

/**
 * A document's identity and shape. Derived purely from its index, so every attribute except
 * content is fixed for the document's lifetime.
 *
 * The extension in particular must never change: both tables partition by extension, so a change
 * would move the partition path and a non-globally-indexed table would insert a duplicate rather
 * than update.
 */
case class DocumentSpec(
    index: Long,
    tierName: String,
    sizeBytes: Long,
    extension: String,
    textChars: Int)

/** What a single round does to the corpus folder. */
case class RoundPlan(round: Int, inserts: Seq[Long], updates: Seq[Long], shrinks: Set[Long]) {
  def touched: Seq[Long] = inserts ++ updates
  def isShrink(index: Long): Boolean = shrinks.contains(index)
}

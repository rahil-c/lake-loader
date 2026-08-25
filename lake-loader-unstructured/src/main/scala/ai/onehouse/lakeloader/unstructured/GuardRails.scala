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

import org.apache.hudi.common.config.ConfigProperty
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.StructType

class GuardRailFailure(message: String) extends RuntimeException(message)

/**
 * Each check turns a known silent failure into a loud one. All of these produce a job that exits 0
 * while measuring nothing, which is worse at scale than an outright crash.
 */
object GuardRails {

  val VectorTypeMetadataKey = "hudi_type"

  /**
   * The runtime Hudi jar is `provided`, so it can differ from the one compiled against. Without the
   * file-count bound every eligible file is materialised on the driver before any cap applies.
   */
  def requireBatchFileCountBound(): Unit = {
    val configClass =
      try {
        Class.forName("org.apache.hudi.utilities.config.UnstructuredFileSourceConfig")
      } catch {
        case _: ClassNotFoundException =>
          throw new GuardRailFailure(
            "The Hudi on the classpath has no unstructured file source. Build and depend on " +
              "hudi-internal branch feature-unstructured-ingestion.")
      }
    val supported = configClass.getDeclaredFields.exists { field =>
      classOf[ConfigProperty[_]].isAssignableFrom(field.getType) && {
        field.setAccessible(true)
        Option(field.get(null).asInstanceOf[ConfigProperty[_]])
          .exists(_.key().endsWith("max.files.per.batch"))
      }
    }
    if (!supported) {
      throw new GuardRailFailure(
        "The Hudi on the classpath does not support max.files.per.batch, so the source would " +
          "list every eligible file on the driver before any cap applies. Use hudi-internal " +
          "branch feature-unstructured-ingestion.")
    }
  }

  /**
   * A bundle registering no Tika parsers extracts nothing, so every row is EMPTY with no chunks and
   * the job still exits 0. Parsers must come from tika-parsers-standard-package, not a bundle that
   * shades them, which also relocates commons-io and breaks the text and HTML parsers.
   */
  def requireNonZeroParseSuccess(statusCounts: Map[String, Long]): Unit = {
    val success = statusCounts.getOrElse("SUCCESS", 0L)
    val total = statusCounts.values.sum
    if (total > 0 && success == 0) {
      throw new GuardRailFailure(
        s"No document parsed successfully out of $total (${statusCounts.mkString(", ")}). " +
          "Tika parsers are almost certainly missing from the classpath; add " +
          "--packages org.apache.tika:tika-parsers-standard-package:3.3.2.")
    }
  }

  /**
   * printSchema renders a VECTOR as array<float> and a BLOB as a plain struct, so only the field
   * metadata proves the logical types survived into the table.
   */
  def requireLogicalType(schema: StructType, column: String, expected: String): Unit = {
    val field = schema.fields
      .find(_.name == column)
      .getOrElse(throw new GuardRailFailure(s"Column '$column' is absent from the written table"))
    val actual =
      if (field.metadata.contains(VectorTypeMetadataKey))
        field.metadata.getString(VectorTypeMetadataKey)
      else ""
    if (actual != expected) {
      throw new GuardRailFailure(
        s"Column '$column' carries $VectorTypeMetadataKey='$actual', expected '$expected'. " +
          "The logical type did not survive into the table, so no index can consume it.")
    }
  }

  /** Cleaning is off by design, so table storage only grows and a run can exhaust the disk. */
  def requireFreeSpace(path: java.io.File, minFreeBytes: Long): Unit = {
    if (minFreeBytes > 0) {
      val usable = path.getUsableSpace
      if (usable < minFreeBytes) {
        throw new GuardRailFailure(
          f"Only $usable%,d bytes free under ${path.getAbsolutePath}, below the configured floor " +
            f"of $minFreeBytes%,d. Stopping before a commit fails part-way.")
      }
    }
  }

  def parseStatusCounts(assets: DataFrame): Map[String, Long] = {
    import assets.sparkSession.implicits._
    assets
      .groupBy("parse_status")
      .count()
      .as[(String, Long)]
      .collect()
      .toMap
  }
}

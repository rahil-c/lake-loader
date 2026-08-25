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

import ai.onehouse.lakeloader.unstructured.corpus.DocumentWriter
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.ByteArrayOutputStream

class DocumentWriterTest extends AnyFunSuite with Matchers {

  private val mix = Seq("html" -> 0.6, "txt" -> 0.3, "xml" -> 0.1)

  private def bytesOf(
      index: Long,
      round: Int,
      size: Long,
      ext: String,
      textChars: Int): Array[Byte] = {
    val out = new ByteArrayOutputStream()
    DocumentWriter.write(out, index, round, size, ext, textChars)
    out.toByteArray
  }

  test("content is identical for the same index and round") {
    bytesOf(42L, 0, 8192L, "html", 400) shouldBe bytesOf(42L, 0, 8192L, "html", 400)
  }

  test("a rewrite in a later round changes the content") {
    bytesOf(42L, 0, 8192L, "html", 400) should not equal bytesOf(42L, 1, 8192L, "html", 400)
  }

  test("different documents in the same round differ") {
    bytesOf(42L, 0, 8192L, "html", 400) should not equal bytesOf(43L, 0, 8192L, "html", 400)
  }

  test("extension is stable for a document's lifetime") {
    // both tables partition by extension, so a change would move the partition path and a
    // non-globally-indexed table would insert a duplicate rather than update
    val first = DocumentWriter.extensionFor(1234L, mix)
    (0 until 50).foreach(_ => DocumentWriter.extensionFor(1234L, mix) shouldBe first)
  }

  test("extension assignment tracks the configured weights") {
    val counts =
      (0L until 20000L).map(DocumentWriter.extensionFor(_, mix)).groupBy(identity).mapValues(_.size)
    counts("html").toDouble / 20000 shouldBe 0.6 +- 0.02
    counts("txt").toDouble / 20000 shouldBe 0.3 +- 0.02
    counts("xml").toDouble / 20000 shouldBe 0.1 +- 0.02
  }

  test("a skewed format mix concentrates documents, reproducing the observed write skew") {
    val skewed = Seq("html" -> 0.9, "txt" -> 0.1)
    val counts = (0L until 10000L)
      .map(DocumentWriter.extensionFor(_, skewed))
      .groupBy(identity)
      .mapValues(_.size)
    counts("html").toDouble / 10000 shouldBe 0.9 +- 0.02
  }

  test("paths fan out over two directory levels and stay stable") {
    val path = DocumentWriter.pathFor("/corpus", 99L, "html")
    path should fullyMatch regex """/corpus/\d{2}/\d{2}/doc-99\.html"""
    DocumentWriter.pathFor("/corpus/", 99L, "html") shouldBe path
  }

  test("paths spread across many directories rather than piling into one") {
    val dirs = (0L until 5000L).map(i =>
      DocumentWriter.pathFor("/c", i, "txt").split("/").slice(2, 4).mkString("/"))
    dirs.distinct.size should be > 500
  }

  test("text density decouples extracted text from file size for markup formats") {
    val oneMb = 1024L * 1024L
    DocumentWriter.textCharsFor(oneMb, "html", 69.0, shrink = false) shouldBe 70656
    // txt is all extractable text by definition, so density does not apply
    DocumentWriter.textCharsFor(oneMb, "txt", 69.0, shrink = false) shouldBe oneMb.toInt
  }

  test("shrinking reduces the extracted text, which is what strands chunk rows") {
    val full = DocumentWriter.textCharsFor(1024L * 1024L, "html", 69.0, shrink = false)
    val shrunk = DocumentWriter.textCharsFor(1024L * 1024L, "html", 69.0, shrink = true)
    shrunk should be < full
    shrunk shouldBe full / 4
  }

  test("generated documents hit their target size") {
    Seq("html", "xml").foreach { ext =>
      val bytes = bytesOf(7L, 0, 65536L, ext, 2000)
      bytes.length.toLong shouldBe 65536L +- 64L
    }
    bytesOf(7L, 0, 65536L, "txt", 65536).length shouldBe 65536
  }

  test("markup padding stays inside comments so a parser does not read it as text") {
    val html = new String(bytesOf(3L, 0, 65536L, "html", 500), "UTF-8")
    html should startWith("<html>")
    html should endWith("</body></html>\n")
    val visible = html.substring(html.indexOf("<p>") + 3, html.indexOf("</p>"))
    visible.length shouldBe 500
    // the bulk of the file is comment padding, invisible to the parser
    html.count(_ == '<') should be > 10
  }

  test("an unsupported extension fails loudly rather than writing nothing") {
    an[IllegalArgumentException] should be thrownBy bytesOf(1L, 0, 1024L, "pdf", 100)
  }

  test("hashes are never negative, whatever the mix produces") {
    // Math.abs(Long.MinValue) is negative, which would give a negative array index
    DocumentWriter.nonNegative(Long.MinValue) should be >= 0L
    DocumentWriter.nonNegative(-1L) should be >= 0L
    DocumentWriter.nonNegative(Long.MaxValue) shouldBe Long.MaxValue
  }

  test("no document index produces a malformed path or an out-of-range format") {
    val exts = DocumentWriter.SupportedExtensions.toSet
    Seq(0L, 1L, Long.MaxValue, 123456789L).foreach { i =>
      DocumentWriter.pathFor(
        "/c",
        i,
        "txt") should fullyMatch regex """/c/\d{2}/\d{2}/doc-.+\.txt"""
      exts should contain(DocumentWriter.extensionFor(i, mix))
    }
  }
}

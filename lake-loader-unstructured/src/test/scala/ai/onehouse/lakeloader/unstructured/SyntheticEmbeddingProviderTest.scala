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

import ai.onehouse.lakeloader.unstructured.embedding.SyntheticEmbeddingProvider
import org.apache.hudi.common.config.TypedProperties
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.collection.JavaConverters._

class SyntheticEmbeddingProviderTest extends AnyFunSuite with Matchers {

  private def providerOf(dimension: Int): SyntheticEmbeddingProvider = {
    val props = new TypedProperties()
    props.setProperty(SyntheticEmbeddingProvider.DIMENSION_KEY, dimension.toString)
    val provider = new SyntheticEmbeddingProvider()
    provider.init(props)
    provider
  }

  test("vectors have the configured dimension") {
    providerOf(768).embed(List("hello").asJava).get(0) should have length 768
    providerOf(64).embed(List("hello").asJava).get(0) should have length 64
  }

  test("identical text yields an identical vector") {
    // an unchanged chunk must upsert to an identical row, or write accounting is meaningless
    val a = providerOf(128).embed(List("the same passage").asJava).get(0)
    val b = providerOf(128).embed(List("the same passage").asJava).get(0)
    a shouldBe b
  }

  test("changed text yields a different vector") {
    val provider = providerOf(128)
    val vectors = provider.embed(List("passage one", "passage two").asJava)
    vectors.get(0) should not equal vectors.get(1)
  }

  test("vectors are unit norm") {
    val vector = providerOf(256).embed(List("normalise me").asJava).get(0)
    val norm = Math.sqrt(vector.map(v => v.toDouble * v.toDouble).sum)
    norm shouldBe 1.0 +- 1e-5
  }

  test("batch order is preserved") {
    val provider = providerOf(32)
    val texts = (0 until 20).map(i => s"text $i")
    val batch = provider.embed(texts.asJava).asScala
    val individually = texts.map(t => provider.embed(List(t).asJava).get(0))
    batch.zip(individually).foreach { case (fromBatch, alone) => fromBatch shouldBe alone }
  }

  test("empty and null text do not produce a degenerate vector") {
    val provider = providerOf(64)
    val vectors = provider.embed(List("", null).asJava.asInstanceOf[java.util.List[String]])
    vectors.asScala.foreach { v =>
      v.exists(_ != 0.0f) shouldBe true
    }
  }

  test("distinct texts do not collide across a large sample") {
    val provider = providerOf(64)
    val texts = (0 until 5000).map(i => s"chunk body number $i")
    val firstComponents = provider.embed(texts.asJava).asScala.map(_.head).toSet
    firstComponents.size should be > 4990
  }

  test("a non-positive dimension is rejected at init") {
    val props = new TypedProperties()
    props.setProperty(SyntheticEmbeddingProvider.DIMENSION_KEY, "0")
    an[IllegalArgumentException] should be thrownBy new SyntheticEmbeddingProvider().init(props)
  }

  test("defaults to 768 dimensions when unset") {
    val provider = new SyntheticEmbeddingProvider()
    provider.init(new TypedProperties())
    provider.embed(List("default").asJava).get(0) should have length 768
  }
}

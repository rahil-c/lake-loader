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

import ai.onehouse.lakeloader.unstructured.corpus.{CorpusPlanner, SizeTier}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class CorpusPlanningTest extends AnyFunSuite with Matchers {

  private val GB = 1024L * 1024L * 1024L
  private val MB = 1024L * 1024L

  test("parses sizes in every supported unit") {
    SizeTier.parseSize("512B") shouldBe 512L
    SizeTier.parseSize("4KB") shouldBe 4096L
    SizeTier.parseSize("1MB") shouldBe MB
    SizeTier.parseSize("1GB") shouldBe GB
    SizeTier.parseSize(" 100 MB ") shouldBe 100 * MB
  }

  test("rejects a tier spec whose byte shares do not sum to one") {
    an[IllegalArgumentException] should be thrownBy SizeTier.parseTiers("1MB=0.5,100MB=0.2")
  }

  test("tier counts follow byte shares, not document counts") {
    val tiers = SizeTier.parseTiers("1MB=0.5,100MB=0.4,1GB=0.1")
    val counts = CorpusPlanner.tierCounts(100 * GB, tiers).toMap

    counts(tiers.head) shouldBe 51200L // 50 GB of 1 MB documents
    counts(tiers(1)) shouldBe 409L // 40 GB of 100 MB documents
    counts(tiers(2)) shouldBe 10L // 10 GB of 1 GB documents
  }

  test("the blob-heavy mix yields far fewer files than a small-file mix at the same size") {
    val blobHeavy =
      CorpusPlanner.tierCounts(100 * GB, SizeTier.parseTiers("1MB=0.5,100MB=0.4,1GB=0.1"))
    val smallFiles = CorpusPlanner.tierCounts(100 * GB, SizeTier.parseTiers("64KB=1.0"))

    // file count, not byte size, is what reaches the driver-side listing limit
    blobHeavy.map(_._2).sum shouldBe 51619L
    smallFiles.map(_._2).sum shouldBe 1638400L
  }

  test("a budget smaller than the cheapest tier still produces one document") {
    val tiers = SizeTier.parseTiers("1MB=0.5,1GB=0.5")
    CorpusPlanner.tierCounts(1024L, tiers).map(_._2).sum shouldBe 1L
  }

  test("round zero is pure insert and later rounds carry updates") {
    val tiers = SizeTier.parseTiers("1MB=1.0")
    val (plans, _) = CorpusPlanner.plan(
      numRounds = 3,
      bytesPerRound = Seq(100 * MB),
      tiers = tiers,
      updateRatio = 0.2,
      shrinkRatio = 0.0,
      seed = 42L)

    plans.head.updates shouldBe empty
    plans.head.inserts should have size 100
    plans(1).updates should have size 20 // 20% of the 100 that existed
    plans(2).updates should have size 40 // 20% of the 200 that existed by then
  }

  test("updates only ever target already-existing documents") {
    val (plans, _) = CorpusPlanner.plan(
      numRounds = 4,
      bytesPerRound = Seq(10 * MB),
      tiers = SizeTier.parseTiers("1MB=1.0"),
      updateRatio = 0.5,
      shrinkRatio = 0.0,
      seed = 7L)

    var population = 0L
    plans.foreach { plan =>
      plan.updates.foreach(index => index should be < population)
      population += plan.inserts.size
    }
  }

  test("shrinks are a subset of updates and honour the ratio") {
    val (plans, _) = CorpusPlanner.plan(
      numRounds = 2,
      bytesPerRound = Seq(100 * MB),
      tiers = SizeTier.parseTiers("1MB=1.0"),
      updateRatio = 0.5,
      shrinkRatio = 0.4,
      seed = 11L)

    val round1 = plans(1)
    round1.updates should have size 50
    round1.shrinks should have size 20
    round1.shrinks.subsetOf(round1.updates.toSet) shouldBe true
  }

  test("planning is reproducible from the seed alone") {
    def planWith(seed: Long) = CorpusPlanner
      .plan(
        numRounds = 3,
        bytesPerRound = Seq(50 * MB),
        tiers = SizeTier.parseTiers("1MB=1.0"),
        updateRatio = 0.3,
        shrinkRatio = 0.1,
        seed = seed)
      ._1

    planWith(99L) shouldBe planWith(99L)
    planWith(99L) should not be planWith(100L)
  }

  test("sampling returns distinct in-range indices") {
    val sample = CorpusPlanner.sampleDistinct(population = 1000L, count = 300L, seed = 5L)
    sample should have size 300
    sample.distinct should have size 300
    all(sample) should (be >= 0L and be < 1000L)
  }

  test("sampling cannot ask for more than the population holds") {
    CorpusPlanner.sampleDistinct(population = 10L, count = 50L, seed = 5L) should have size 10
  }

  test("a document's tier is recoverable from its index") {
    val tiers = SizeTier.parseTiers("1MB=0.5,100MB=0.5")
    val (plans, allocations) = CorpusPlanner.plan(
      numRounds = 1,
      bytesPerRound = Seq(10L * GB),
      tiers = tiers,
      updateRatio = 0.0,
      shrinkRatio = 0.0,
      seed = 3L)

    plans.head.inserts.foreach { index =>
      noException should be thrownBy CorpusPlanner.tierFor(index, allocations)
    }
  }

  test("consecutive rounds never overlap in modification time") {
    // otherwise a later round's files land below the previous round's checkpoint and the
    // source silently never sees them, which shows up as a table that stops growing
    val spread = 120L
    val stride = CorpusPlanner.roundMtimeStride(spread)
    stride should be > spread * 1000L

    val roundZeroLatest = 0 * stride + spread * 1000L
    val roundOneEarliest = 1 * stride
    roundOneEarliest should be > roundZeroLatest
  }

  test("the stride holds even with no spread configured") {
    CorpusPlanner.roundMtimeStride(0L) should be > 0L
  }

  test("a dense ratio stays distinct and exact") {
    // the branch that used to materialise and shuffle the whole population
    val sample = CorpusPlanner.sampleDistinct(population = 200000L, count = 100000L, seed = 2L)
    sample should have size 100000
    sample.distinct should have size 100000
    all(sample) should (be >= 0L and be < 200000L)
  }

  test("a dense sample is still distinct and complete") {
    val sample = CorpusPlanner.sampleDistinct(population = 100L, count = 100L, seed = 8L)
    sample shouldBe (0L until 100L).toList
  }
}

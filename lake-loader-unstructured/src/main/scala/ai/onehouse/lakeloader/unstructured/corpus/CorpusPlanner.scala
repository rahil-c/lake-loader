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

import scala.collection.mutable
import scala.util.Random

/** Contiguous index range owned by one size tier, so a document's tier is recoverable from its index. */
case class TierAllocation(startIndex: Long, endIndex: Long, tier: SizeTier) {
  def contains(index: Long): Boolean = index >= startIndex && index < endIndex
  def count: Long = endIndex - startIndex
}

/**
 * Turns generator parameters into an exact, reproducible schedule.
 *
 * Everything here is a pure function of the parameters and the seed, so the generator never has to
 * list the corpus to know what exists, and expected row counts are arithmetic rather than observed.
 */
object CorpusPlanner {

  /** Documents of each tier needed to fill a byte budget, following the tiers' byte shares. */
  def tierCounts(budgetBytes: Long, tiers: Seq[SizeTier]): Seq[(SizeTier, Long)] = {
    require(budgetBytes >= 0, "byte budget cannot be negative")
    val counts = tiers.map(tier => tier -> (budgetBytes * tier.byteShare / tier.sizeBytes).toLong)
    if (budgetBytes > 0 && counts.forall(_._2 == 0)) {
      // budget smaller than the cheapest tier: still emit one document so a round is never empty
      val cheapest = tiers.minBy(_.sizeBytes)
      counts.map { case (tier, n) => tier -> (if (tier == cheapest) 1L else n) }
    } else {
      counts
    }
  }

  /**
   * Builds the whole schedule up front.
   *
   * @param bytesPerRound bytes of NEW documents per round; the last value repeats if the list is short
   * @param updateRatio   fraction of the population existing at the start of a round that it rewrites
   * @param shrinkRatio   fraction of those updates that shrink the document
   */
  def plan(
      numRounds: Int,
      bytesPerRound: Seq[Long],
      tiers: Seq[SizeTier],
      updateRatio: Double,
      shrinkRatio: Double,
      seed: Long): (Seq[RoundPlan], Seq[TierAllocation]) = {
    require(numRounds > 0, "numRounds must be positive")
    require(bytesPerRound.nonEmpty, "bytesPerRound must not be empty")
    require(updateRatio >= 0.0 && updateRatio <= 1.0, "updateRatio must be in [0, 1]")
    require(shrinkRatio >= 0.0 && shrinkRatio <= 1.0, "shrinkRatio must be in [0, 1]")

    val allocations = mutable.ListBuffer.empty[TierAllocation]
    val plans = mutable.ListBuffer.empty[RoundPlan]
    var nextIndex = 0L

    (0 until numRounds).foreach { round =>
      val budget = bytesPerRound(Math.min(round, bytesPerRound.size - 1))
      val populationBefore = nextIndex

      val inserts = mutable.ListBuffer.empty[Long]
      tierCounts(budget, tiers).foreach { case (tier, count) =>
        if (count > 0) {
          allocations += TierAllocation(nextIndex, nextIndex + count, tier)
          (0L until count).foreach(offset => inserts += nextIndex + offset)
          nextIndex += count
        }
      }

      // round 0 has nothing to update, which also makes it the bulk-load round
      val updateCount =
        if (round == 0) 0L else Math.min((populationBefore * updateRatio).toLong, populationBefore)
      val updates = sampleDistinct(populationBefore, updateCount, seed ^ (round.toLong << 32))
      val shrinkCount = (updates.size * shrinkRatio).toLong
      val shrinks = updates.take(shrinkCount.toInt).toSet

      plans += RoundPlan(round, inserts.toList, updates, shrinks)
    }

    (plans.toList, allocations.toList)
  }

  /** Deterministic sample of `count` distinct indices from `[0, population)`. */
  def sampleDistinct(population: Long, count: Long, seed: Long): Seq[Long] = {
    if (count <= 0 || population <= 0) {
      return Seq.empty
    }
    val wanted = Math.min(count, population)
    val random = new Random(seed)
    // Floyd's algorithm: O(wanted) memory whatever the population is. Materialising the
    // population instead would put the driver under memory pressure in exactly the
    // many-small-files run whose purpose is to find the driver's real listing limit.
    val picked = mutable.LinkedHashSet.empty[Long]
    var i = population - wanted
    while (i < population) {
      val candidate = (random.nextDouble() * (i + 1)).toLong
      if (picked.contains(candidate)) picked += i else picked += candidate
      i += 1
    }
    picked.toList.sorted
  }

  /**
   * Rounds must be separated by more than the within-round spread, or a later round's documents
   * land below the previous round's modification-time checkpoint and the source never sees them.
   */
  def roundMtimeStride(mtimeSpreadSeconds: Long): Long = mtimeSpreadSeconds * 1000L + 1000L

  def tierFor(index: Long, allocations: Seq[TierAllocation]): SizeTier =
    allocations
      .find(_.contains(index))
      .map(_.tier)
      .getOrElse(throw new IllegalArgumentException(s"No tier allocated for document index $index"))
}

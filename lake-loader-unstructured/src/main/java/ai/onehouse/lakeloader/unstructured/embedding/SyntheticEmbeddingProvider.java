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

package ai.onehouse.lakeloader.unstructured.embedding;

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.utilities.transform.embedding.EmbeddingProvider;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Derives a vector from the text itself rather than calling an embedding service.
 *
 * <p>Determinism is a correctness requirement, not an optimisation: re-embedding unchanged text
 * must yield an identical row so that an upsert of an untouched chunk is genuinely a no-change
 * upsert and the write accounting stays honest.
 */
public class SyntheticEmbeddingProvider implements EmbeddingProvider {

  public static final String DIMENSION_KEY = "hoodie.streamer.transformer.embedding.dimension";
  public static final String LATENCY_MILLIS_KEY =
      "ai.onehouse.lakeloader.unstructured.embedding.synthetic.latency.ms";

  private static final long FNV_OFFSET_BASIS = 0xcbf29ce484222325L;
  private static final long FNV_PRIME = 0x100000001b3L;

  private int dimension = 768;
  private long latencyMillis = 0L;

  @Override
  public void init(TypedProperties props) {
    this.dimension = Integer.parseInt(props.getProperty(DIMENSION_KEY, "768"));
    this.latencyMillis = Long.parseLong(props.getProperty(LATENCY_MILLIS_KEY, "0"));
    if (dimension <= 0) {
      throw new IllegalArgumentException(DIMENSION_KEY + " must be positive, got " + dimension);
    }
  }

  @Override
  public List<float[]> embed(List<String> texts) {
    if (latencyMillis > 0) {
      try {
        Thread.sleep(latencyMillis);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException("Interrupted while injecting synthetic embedding latency", e);
      }
    }
    List<float[]> out = new ArrayList<>(texts.size());
    for (String text : texts) {
      out.add(vectorFor(text, dimension));
    }
    return out;
  }

  /**
   * Stable across JVMs: String.hashCode would collide too readily at billions of chunks, so the
   * seed is an FNV-1a hash of the UTF-8 bytes expanded through SplitMix64.
   */
  static float[] vectorFor(String text, int dimension) {
    long state = hash64(text == null ? "" : text);
    float[] vector = new float[dimension];
    double sumOfSquares = 0.0;
    for (int i = 0; i < dimension; i++) {
      state = state + 0x9e3779b97f4a7c15L;
      long z = state;
      z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
      z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
      z = z ^ (z >>> 31);
      // 53-bit mantissa mapped to [-1, 1)
      double unit = ((z >>> 11) * 0x1.0p-53) * 2.0 - 1.0;
      vector[i] = (float) unit;
      sumOfSquares += unit * unit;
    }
    double norm = Math.sqrt(sumOfSquares);
    if (norm > 0.0) {
      for (int i = 0; i < dimension; i++) {
        vector[i] = (float) (vector[i] / norm);
      }
    }
    return vector;
  }

  static long hash64(String text) {
    byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
    long hash = FNV_OFFSET_BASIS;
    for (byte b : bytes) {
      hash ^= (b & 0xffL);
      hash *= FNV_PRIME;
    }
    // an all-zero seed would emit a degenerate vector
    return hash == 0L ? FNV_OFFSET_BASIS : hash;
  }
}

# Lake Loader Unstructured

Benchmarks Apache Hudi's unstructured ingestion path: documents become an asset table carrying a
`BLOB` column, which feeds a chunk table carrying a top-level `VECTOR` column.
Both stages are `HoodieStreamer`, driven in process.

## Why this is a separate module

It builds against an unreleased Hudi that carries the unstructured ingestion stack.
`lake-loader` itself stays on a released Hudi so existing benchmarks stay reproducible.

## Prerequisites

Build the Hudi that carries the ingestion stack, from `onehouseinc/hudi-internal` branch
`feature-unstructured-ingestion`, under JDK 11:

```bash
find ~/.m2/repository -name "*.lastUpdated" -delete
mvn clean install -DskipTests -Dspark3.5 -Dscala-2.12 -pl packaging/hudi-utilities-bundle -am
```

Clear the `*.lastUpdated` markers **before each build**.
The root `pom.xml` on this line declares a CodeArtifact repository, so local Maven runs fail
authentication against it and leave markers that suppress later resolution, which surfaces as
compile errors in files unrelated to any change.

Then install `lake-loader` itself, which this module depends on for its utility layer:

```bash
cd .. && mvn -DskipTests install
```

## Running

```bash
spark-submit \
  --master 'local[4]' --driver-memory 4g \
  --conf spark.driver.host=127.0.0.1 \
  --conf spark.sql.catalogImplementation=in-memory \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --conf "spark.driver.extraClassPath=$MODULE_JAR:$TIKA_JARS:$HUDI_BUNDLE" \
  --conf "spark.executor.extraClassPath=$MODULE_JAR:$TIKA_JARS:$HUDI_BUNDLE" \
  --jars "$HUDI_BUNDLE,$MODULE_JAR" \
  --class ai.onehouse.lakeloader.unstructured.UnstructuredBenchmark \
  target/lake-loader-unstructured-0.2.jar \
  -c /path/to/corpus -o /path/to/tables -e my-run \
  --number-rounds 3 --bytes-per-round 60MB,20MB,20MB \
  --size-tiers "256KB=0.4,2MB=0.6" --format-mix "html=0.6,txt=0.3,xml=0.1" \
  --update-ratio 0.3 --shrink-ratio 0.5
```

`UnstructuredBenchmark` generates and ingests together.
`DocumentCorpusGenerator` and `UnstructuredIncrementalLoader` can also be run on their own.

## Four things that are not optional

**The module jar must be on `extraClassPath`, not only `--jars`.**
Hudi resolves `provider.class` through a bare `Class.forName`, which uses the classloader that
defined `ReflectionUtils`, so a custom `EmbeddingProvider` reachable only from the application jar
fails with `ClassNotFoundException` on the executor.

**Tika parsers must come from `org.apache.tika:tika-parsers-standard-package:3.3.2`.**
The utilities bundle ships `tika-core` and no parsers, so without them every row is `EMPTY`, no
chunks are produced, and the job still exits 0.
A bundle with the parsers shaded in is worse, because it relocates `org.apache.commons.io` and
Tika's text and HTML parsers then fail on `UnsynchronizedBufferedReader`, which cannot be fixed
from `extraClassPath`.

**Spark must keep its own jackson, log4j and slf4j.**
The Tika closure carries newer ones, and putting them ahead of Spark's produces a
`NoSuchMethodError` in log4j or a Jackson version assertion before any work starts.
Its `commons-compress` and `commons-io` must win, however, so filter by artifact rather than
excluding the whole closure.

**Generation and ingestion must interleave to exercise upserts.**
The corpus is a single folder that grows, so generating every round before loading leaves the
source facing the final state on its first sync: one bulk round, then empty ones, and no upsert.
`--interleaved false` deliberately does generate-then-drain, which exercises the file-count bound
and the resumable checkpoint instead, and is pure insert by construction.

## What a run reports

Per round: sync wall time and row count for each table.
Overall: chunk fan-out, blob placement across the inline threshold, the `parse_status` histogram,
orphan chunk count, and chunk partition skew.

Orphan chunks measure the stale-chunk defect directly.
Shrinking a document leaves its surplus chunk rows behind, because job 2 upserts segment ids
`0..N-1` for the new version and never touches `N..M-1`, so those survive pointing past the end of
the current text and queries return them as current.
Raise `--shrink-ratio` to grow it deliberately.

## Guard rails

Each turns a known silent failure into a loud one, and all are checked after the first round:
a non-zero parse success rate, `hudi_type=BLOB` on the asset table's `content` column,
`hudi_type=VECTOR(n)` on the chunk table's `embedding` column, support for `max.files.per.batch` on
the Hudi actually on the classpath, and a configurable free-space floor.

The logical-type checks read field metadata rather than `printSchema`, which renders a `VECTOR` as
`array<float>` and a `BLOB` as a plain struct and so proves nothing.

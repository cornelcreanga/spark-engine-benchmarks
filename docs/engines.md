# Spark compaction engines

Choose the runtime separately from the workload and resource preset.
These are the Kubernetes compaction profiles used by `scripts/bench`.

| Runtime | Spark | Iceberg | Deployment |
|---|---|---|---|
| [OSS](../config/engines/oss.properties) | 4.0.2 | 1.12.0 | Default control for preparation, validation and restoration |
| [Comet 1.2.0](../config/engines/comet.properties) | 4.0.2 | 1.11.0 | Build the Comet image |
| [Gluten 1.7.0](../config/engines/gluten.properties) | 4.0.2 | 1.10.0 | Build with the x86 Velox bundle |
| [Quanton](quanton.md) | 3.5.2 | Bundled | Licensed image and separate operator |

The [local analytics](local-analytics.md), [GKE query](gke.md) and [EMR](emr.md)
runners have their own versions and memory budgets.

## DataFusion Comet

`config/engines/comet.properties` pins Comet 1.2.0 for Spark 4.0 / Scala 2.13,
with Iceberg runtime and AWS bundle 1.11.0. It enables the Comet plugin, native
Iceberg scans, shuffle, and experimental Iceberg native Parquet writes. Both
`spark.comet.write.iceberg.splitOperator.enabled` and
`spark.comet.write.iceberg.enabled` are enabled, along with
`spark.comet.write.parquet.enabled`. Shuffle and native spill explicitly use ZSTD. Iceberg extensions stay enabled.
With the default resources it keeps OSS's 12 GiB executor budget as 2 GiB heap,
6 GiB off-heap, and 4 GiB overhead; size heap, off-heap, and overhead for the cluster
(see `docs/reports/emr-compaction/findings.md` for measured native memory needs).

The separate [local SELECT prototype](minikube.md#comparing-oss-and-comet-select-runs)
tests Spark 4.1.4 / Iceberg 1.12 with Comet 1.2 on retained MAP/VARIANT tables.
That experimental read-only overlay does not change this default 1.11 profile.

```bash
scripts/bench image config/local/my-cluster.properties config/engines/oss.properties config/engines/comet.properties
scripts/bench prepare config/local/my-cluster.properties
scripts/bench run config/local/my-cluster.properties config/engines/oss.properties config/engines/comet.properties
```

`prepare` generates or reuses the tagged input when the dataset fingerprint
matches. Each `run` resets to `benchmark_input` before each engine and restores
the baseline after the measurement and any validation. The workload and site
choose `benchmark.repetitions`. Set `validation.enabled=true` to run the OSS
control check. An [independent Trino read](dataset.md) also requires
`validation.trino.enabled=true` and a configured validator.

The old binary `cid` partition source caused Comet 1.1.0 to fall back to JVM scans;
string IDs remove that type restriction. Native writes still depend on Comet's
eligibility checks: inspect plans for `CometIcebergNativeScan`, `CometIcebergWrite`,
and `IcebergCommit`, and output Parquet footers for the `(Comet)` writer marker.
Metadata-table queries may fall back. Comparing OSS 1.12.0 with Comet/Iceberg 1.11.0
also includes an Iceberg-version difference and does not isolate Comet alone.

See the Comet 1.2 guides for [installation](https://datafusion.apache.org/comet/user-guide/1.2/installation.html),
[Iceberg integration](https://datafusion.apache.org/comet/user-guide/1.2/iceberg.html)
and [memory tuning](https://datafusion.apache.org/comet/user-guide/1.2/tuning/memory.html).

## Gluten + Velox

For the Java Minikube SELECT runner, use the separate
[Spark 4.1 Gluten/Velox profile](gluten-comparison.md) with `--engine gluten`.
The following configuration applies to the compaction runner.

`config/engines/gluten.properties` runs Apache Gluten 1.7.0
with the Velox backend on Spark 4.0.2, with Iceberg 1.10.0, the version Gluten is built against.
Gluten publishes its bundle only as a linux/amd64 Apache release tarball, so fetch it first:

```bash
./gradlew glutenJars40                  # build/engine-jars/gluten-spark4.0 (SHA-512 verified)
scripts/bench image config/local/my-cluster.properties config/engines/gluten.properties
scripts/bench run config/local/my-cluster.properties config/engines/oss.properties \
  config/engines/gluten.properties
scripts/bench run config/local/my-cluster.properties config/engines/oss.properties \
  config/engines/gluten.properties --strategy binpack
```

`image.platform=linux/amd64` builds the image for x86; run it on amd64 nodes.
`-PglutenMirror=URL/` overrides the Apache download mirrors.

Gluten falls back on every operator under ANSI mode, Spark 4.0's default, so this engine sets
`spark.sql.ansi.enabled=false`. A local-mode check under amd64 emulation with the released 1.7.0
bundle showed ordinary Iceberg queries running natively (`IcebergScanTransformer`), but
`rewrite_data_files` still used Spark for its scan (Gluten only offloads `SparkBatchQueryScan`,
not the staged scan compaction reads) and for its write (`AppendData` falls back by backend
settings; native Iceberg writes need a Gluten build with enhanced features). Compaction results
for this engine therefore measure mostly Spark with Gluten's columnar shuffle and transitions.

On EMR, `./gradlew :emr-jobs:glutenEngineJars` stages the Spark 3.5 bundle with Iceberg 1.10.0
and `config/engines/emr/gluten.properties` runs it. Gluten's 3.5 bundle is built for Apache Spark
3.5.5, not EMR's Spark fork, and the runner refuses clusters with Graviton instances.

## Custom engines

Copy `config/engines/custom.example.properties`. It documents extra JAR directories, explicit Maven coordinates, native Dockerfile steps, `spark.conf.*`, image pushing, and optional package installation. Maven coordinates download only the specified JARs; provide their transitive dependencies too. Dockerfile additions run as root before the final `USER 185`. The build context contains `extras/`, Spark defaults, and the job JAR. SQL extension overrides must retain IcebergSparkSessionExtensions.

```bash
scripts/bench image config/local/my-cluster.properties config/engines/my-engine.properties
scripts/bench run config/local/my-cluster.properties config/engines/oss.properties config/engines/my-engine.properties
```

Build the OSS control image even when benchmarking only custom engines; generation/restoration use it. Builds preserve Dockerfiles, contexts, and Docker inspection metadata under `build/images/<engine>`. Use immutable tags/digests and preserve this metadata with results. For externally built images, skip the image command; the image must include `/opt/spark/bench/spark-bench-jobs.jar` plus compatible Spark/Iceberg/AWS runtime libraries.

`benchmark.helm.*` / `benchmark.manifest` install benchmark-specific packages; `engine.helm.*` installs a pinned chart before an engine runs; add its repository alias first if needed. `engine.manifest` applies additional Kubernetes packages. A custom operator must support the emitted SparkApplication API. Configure operators to avoid reconciling the same applications. Operators using another API require an additional submission adapter. Engine dependencies and settings belong in their engine definitions; Comet has a pinned definition above.

When changing Spark versions, align `-PsparkVersion`, `-PscalaBinary`, `spark.version`, `image.base`, `image.sparkLine`, and `image.scalaBinary`. The OSS engine uses Iceberg 1.12.0; Comet uses 1.11.0. `-PcompileSparkVersion` permits an API compatibility check against a locally cached Spark version; the normal build uses the pinned version.

### Compression policy

Future benchmarks explicitly use ZSTD for Spark I/O and shuffle/spill, native
Comet shuffle/spill, native Gluten shuffle/spill, and Parquet output. Historical
results retain the settings captured in their artifacts; changing these defaults
does not change the compression used by an earlier measurement.

The default Comet profile is now 1.2.0: Comet 1.1 does not expose the native-spill
codec setting needed by this policy. Local executor budgets remain unchanged;
the EKS concurrency profiles retain their explicit resource budgets.

# Gluten and Velox on Minikube

Use `--engine gluten` with the [local comparison runner](local-comparison.md).
It uses the same exported SQL, Iceberg snapshots, Java result consumer,
isolation checks, adaptive sampling and task reports as the other Spark
engines. The separate [compaction profile](engines.md#gluten--velox) stays
on Spark 4.0 with Gluten 1.7.

## Runtime

The runner uses [Apache Gluten 1.8.0 for Spark 4.1](https://gluten.apache.org/downloads/)
on the pinned Spark 4.1.1 image. The binary targets Linux amd64 with Scala
2.13. Its [Spark 4.1 build profile](https://github.com/apache/gluten/blob/v1.8.0/pom.xml#L1375-L1381)
uses Spark 4.1.1 and Iceberg 1.11.0. Match both versions. On Spark 4.1.4
the aligned join in Q32 failed with `NoSuchMethodError` in Gluten's
`AbstractBatchScanExec.outputPartitioning`. The signature of
`KeyGroupedPartitioning.copy` differs between the two Spark releases.
The driver checks the Gluten build and Spark runtime versions at startup.
OSS and Comet use Spark 4.1.4 and Iceberg 1.12.0.

**ANSI mode is off for Gluten.** The default ANSI fallback forced Spark
execution in the local fixture. Record this difference when comparing
queries, especially casts, arithmetic overflow and invalid input handling.
Verification is skipped in this runner. See the [Gluten configuration
reference](https://github.com/apache/gluten/blob/v1.8.0/docs/Configuration.md).

The driver has one CPU and 3 GiB. The single executor uses seven cores
by default or five with [`--profile local`](local-comparison.md#local-execution).
Both profiles use a 4 GiB heap, 8 GiB off-heap and 3 GiB overhead. Both JVMs load the Gluten and
Iceberg JARs on the classpath and allow Netty direct-buffer access for
native shuffle. Shuffle and spill compression use ZSTD. The profile
disables the Velox data and file handle caches and Gluten's columnar
table cache. Host page caching remains uncontrolled.

## Plan and run

Set `EXPORT` to an existing calibration directory containing
`comparison.json`. Check the generated manifest before submission.

```bash
scripts/benchmarks/local-comparison plan --export "$EXPORT" --engine gluten
```

Planning is offline. The `run` command invokes `./gradlew glutenJars41`
to fetch and verify the Apache release archive if needed. You can run
that Gradle task separately to populate the cache. Staging checks the
extracted bundle and the Maven Central Iceberg JAR against pinned SHA-512
digests. Only the standard Spark operator is needed.

After [setting up the dedicated profile](local-comparison.md#set-up-a-dedicated-profile),
use the following command for a small subset. Omit `--query-ids` for the
entire export.

```bash
scripts/benchmarks/local-comparison run --export "$EXPORT" --engine gluten \
  --context lake-comparison --namespace spark-bench --query-ids Q01,Q10,Q46
```

## Inspect execution evidence

The driver records the Gluten version, compiled Spark version, Velox
revision and cache settings under `summary.json` → `runtime`. Set `RUN` to
the new output directory. Review each scan and its actual operator counters.

```bash
jq '.runtime' "$RUN/summary.json"
jq -c 'select(.repetition == 1) | {query, case, scans, operators: .plan.glutenOperators}' \
  "$RUN/executions.jsonl"
```

For an Iceberg scan, look for `IcebergScanTransformer` and
`nativeScanExecuted: true`. The latter requires positive raw input rows,
storage bytes, processed splits or output rows. A zero-row scan can
lack positive counters. Inspect the first repetition's physical plan under
`artifacts/` for Spark fallback and row conversions. A native scan alone
does not establish native coverage for every expression.

Include Q32 in compatibility checks after changing Spark or Gluten. A
small test of aggregation, ordering and MAP projection on Spark 4.1.4
showed native scan activity but missed the incompatible partitioned join.

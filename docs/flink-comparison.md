# Flink SQL on the local Iceberg benchmark

The [Minikube comparison](local-comparison.md) accepts `--engine flink`.
This experimental adapter runs bounded SQL on
[Apache Flink 2.4.0](https://flink.apache.org/2026/12/22/apache-flink-2.4.0-release-announcement/).
It uses [Iceberg 1.12.0's Flink 2.3 connector](https://iceberg.apache.org/docs/latest/flink/).
The connector targets an earlier Flink minor release. Treat the pairing as
experimental. The plan and runtime report identify the engine and connector
separately. Flink uses the same calibration, snapshots and repetition policy
as the other engines. Result verification is skipped.

## Plan before running

Use an existing timing-only [analytics export](local-comparison.md#inspect-offline-plans).
Replace the example path with the directory containing `comparison.json`.
Planning only renders files locally. A run requires the dedicated Minikube
profile and read-only input mounts described in the comparison guide.

```bash
EXPORT=build/analytics/m/run-YYYYMMDD-HHMMSS-ffffff
scripts/benchmarks/local-comparison plan --export "$EXPORT" --profile local --engine flink
scripts/benchmarks/local-comparison run --export "$EXPORT" --profile local --engine flink \
  --context lake-comparison-m --query-ids Q39,Q46,Q79
```

The plan directory contains `kubernetes.json`, `plan.json` and `request.json`.
Inspect the rendered SQL and `unsupported` array before comparing engines.
A run with no eligible cases stops before deployment. An eligible case can
still fail during planning or execution. Failures are recorded separately and
excluded from medians. Compare only matching query, table and case labels.

## Coverage

A case is a query ID plus its layout and parameter or SQL variant. For example,
Q79 has separate exact and approximate cases. The adapter runs the exact
percentile and lists the approximate one as excluded.

On an M export with Q01–Q87 and 174 Spark cases, the adapter rendered 159 cases
across 83 query IDs. These are translation counts. They do not measure execution
success or result equality. Other exports can have different panels and layouts.

Flink 2.4.0 validated the SQL for all 159 statements in that export. The planner
produced physical plans for 151 cases using empty Iceberg tables with matching
schemas and fixture snapshot IDs. The eight Q75 variants passed SQL validation
only. A separate planning check for the 10,000-ID literal list spent over
four minutes in optimization. Run Q75 separately when diagnosing this behavior.

| Excluded cases on this export | Count | Reason |
|---|---:|---|
| Q66 and Q67 `*-off` | 6 | These change Spark optimizer settings. |
| Q70 `*-anti` | 3 | The explicit Spark `LEFT ANTI JOIN` control has no translation in the adapter. Repeating the `NOT EXISTS` case would duplicate a different test. |
| Q29 and Q79 `approx` | 2 | The adapter lacks matching approximate estimators. |
| Q38 and Q40 | 2 | The header-array filter, transformation and per-row fold lack equivalent lambda expressions in the adapter. |
| Q51 | 1 | Canonical sorted MAP serialization is part of the measured work. |
| Q78 `typed` | 1 | The typed array-of-rows parser is distinct from scalar JSON extraction. The scalar case remains. |

On fixtures containing additional layouts, the adapter also excludes Iceberg
VARIANT and MIXED inputs. MAP arrays use `JSON_QUERY` and `UNNEST` where needed.
Q72 casts the lag input to a microsecond timestamp in UTC. Q74 uses a distinct
row with explicit null filtering. Q75 preserves the full calibrated ID lists.
The Flink client uses a 32 MiB thread stack for deep expression trees in Q55
and Q75. Large literal lists can spend significant time in the planner.

## Runtime and evidence

Gradle stages the isolated `flink-sql` classpath on `run`. The client, JobManager
and TaskManager launch Java directly in the pinned JVM image. The Spark jars
are outside their classpath. Each pod mounts the runtime and warehouse read-only.
Only the client can write the artifacts directory. The run saves dependency
SHA-512 digests under `runtime/dependencies.json`. After the client finishes,
`pod-resources.json` records actual pod budgets and available image digests.

- The JobManager gets 1 CPU and 3 GiB. One 15 GiB TaskManager gets five slots
  and CPUs on `local` or seven on `standard`. Its JVM heap is 6,500 MiB,
  managed memory is 5,376 MiB and network memory is 1,024 MiB. The Java
  client has a separate 0.5 CPU and 1 GiB limit.
- Each attempt creates a batch environment with the Iceberg Hadoop catalog,
  disables catalog caching, sets UTC and pins each scan with a
  `snapshot-id` option. The runner requests no result reuse. JVM and OS
  caches can warm. Automatic parallelism and job restarts are disabled.
- The timer covers SQL planning, submission, execution and conversion to
  projected Java rows on the worker. A worker accumulator counts rows.
  The Q46 drain uses a single task. The runner checks the archived job plan
  for a single sort task on `eventtime, eventid`.
- Between attempts the client waits for terminal jobs and all slots to be
  free on one TaskManager. It aborts if it cannot establish isolation.
  The REST job plan and vertex details are written under `artifacts/` after
  timing. These files can contain private literals and paths.
- `planningSeconds` covers client table planning and stream construction.
  `taskElapsedSeconds` sums subtask lifetimes. Stage percentiles use those
  lifetimes. `flinkBusySeconds` sums the reported busy time when every subtask
  provides it. CPU time and comparable scheduled execution time remain
  null. Do not interpret network counters as physical Iceberg input bytes.

Run `./gradlew :flink-sql:verifyFlink` to exercise the Java server commands,
snapshot selection, JSON expansion, global ordering, Q70 null semantics and exact percentiles
on disposable loopback Iceberg tables. This test needs no Minikube cluster.

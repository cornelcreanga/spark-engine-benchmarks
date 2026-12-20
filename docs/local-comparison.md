# Local engine timing comparison

Use one dedicated Minikube node to time the same SELECT workload on OSS Spark,
Comet, Gluten/Velox, Trino and Quanton in sequence. It uses the [analytics registry](query-catalog.md)
and one shared export of parameters and Iceberg snapshot IDs. Every result
is marked **verification skipped**. Treat these runs as performance diagnostics.
Use [the validated analytics workflow](local-analytics.md) for correctness checks.

The entry point is `scripts/benchmarks/local-comparison`. With a completed
export, both `plan` and `run` use the Gradle wrapper and Java 17 or 21.
The host launcher, Kubernetes sampler, Spark drivers, Trino client, read-only
catalog and report writer run without Python. Existing exports remain usable.
Skip preparation if the dataset and calibration are unchanged.

## Scope and status

| Input | Query IDs | Cases in a full export |
|---|---:|---:|
| Default small fixture with ten retained tables | 63 | 129 |
| Size S with MAP and six join tables retained | 63 | 96 |

The 50 GiB target applies to the original MAP files before sorting. The
sorted snapshot and the join tables need additional disk space. Budget for
shuffle and spill as well. The S export includes the MAP implementations of
Q35–Q44 and Q55. It omits 30 NESTED, VARIANT and MIXED cases of Q35–Q44 and
three NESTED list sizes for Q55. Those layouts are temporary in the
[rotating workflow](local-analytics.md#run-the-s-profile).

Offline tests cover rendering both case inventories. Runtime analysis, type support,
native coverage, performance and cross-engine result equality require separate
evidence. The [licensed Quanton job](quanton.md#spark-41-for-local-analytics)
on S reported Spark 4.1.0 and Iceberg 1.11.0. OSS and Comet reported Spark
4.1.4 and Iceberg 1.12.0. Record these differences when comparing timings.

## Prepare and export

Use a fresh directory for revision 2. Run from the repository root with the
[local prerequisites](local-analytics.md#run-locally). The following untimed commands
launch Spark in Docker. Run each phase separately so you can check available
disk space before continuing.

```bash
ROOT=build/analytics-s/comparison-r2
python3 scripts/benchmarks/local-analytics.py --size s --output "$ROOT" --phase generate
python3 scripts/benchmarks/local-analytics.py --size s --output "$ROOT" --phase prepare --skip-verification
python3 scripts/benchmarks/local-analytics.py --size s --output "$ROOT" --phase export
```

Preparation retains the tagged source, sorts MAP and builds the six related
tables. The optional flag skips full-row fingerprints, physical order scans
and data-distribution checks. Snapshot tags, source identity, schema, file
metadata and rewrite failures are still checked. A timing-only preparation
can be used with `export`. The usual `queries` phase requires a verified
preparation. Export also accepts fully prepared revision 2 inputs.

Export runs untimed calibration for parameters such as customer, page ranges
and watchlists. It does not measure benchmark queries or compute reference
answers. Use `--suite core` or `--query-ids Q01,Q06,Q14` for a smaller export.
Use the printed `run-...` directory containing `comparison.json` for every
engine. Keep the input and export unchanged until the comparison is complete.

## Inspect offline plans

Replace the directory below with the actual export directory. Each `plan`
renders the SQL and engine configuration locally without launching a job.

```bash
EXPORT="$ROOT/run-EXPORT"
for engine in oss comet gluten trino quanton
do
  scripts/benchmarks/local-comparison plan --export "$EXPORT" --engine "$engine"
done
```

The runner rejects mismatched table inventories, snapshots, tags, query
registries and edited parameters. A plan includes the engine, sample policy,
tables and SQL. Review `kubernetes.json` in each plan directory. OSS, Comet and Gluten
use a Kubeflow `SparkApplication`. Quanton wraps that specification in a
`QuantonSparkApplication`. Trino uses separate coordinator, worker and client
pods, two immutable ConfigMaps and two internal ClusterIP Services.

## Local execution

Run one engine at a time on an otherwise idle machine. All adapters
request and limit engine compute to **eight CPUs and 18 GiB**. Each driver
or coordinator has one CPU and 3 GiB, including 2 GiB of heap. Each executor
or worker has seven CPUs and 15 GiB.

| Engine | Executor or worker settings |
|---|---|
| OSS Spark 4.1.4 | 12 GiB heap and 3 GiB overhead, seven task slots |
| Spark 4.1.4 with Comet 1.2.0 | 4 GiB heap, 8 GiB off-heap and 3 GiB overhead, seven task slots |
| [Spark 4.1.1 with Gluten 1.8.0 and Velox](gluten-comparison.md) | 4 GiB heap, 8 GiB off-heap and 3 GiB overhead, seven task slots. Iceberg 1.11.0, ANSI disabled. |
| Quanton for Spark 4.1 | The operator splits 12 GiB between heap and native memory with a requested two-thirds off-heap share, plus 3 GiB overhead. Check the actual child pod. |
| Trino 484 | 12 GiB heap, 8 GiB per-node query memory limit and 3 GiB heap headroom. Seven worker threads, task concurrency eight. Coordinator task scheduling is off. |

Trino's Java client also serves a read-only Iceberg REST catalog. It runs
in a separate pod with 0.5 CPU and 1 GiB outside engine compute. The client
checks the version and the presence of exactly one coordinator and one worker.
Allow additional host memory for Kubernetes, the operators and the OS.

### Set up a dedicated profile

Use a fresh profile on Linux with the Docker driver and a dedicated job
namespace. The following commands start Minikube and install operators.
Run them only when ready to create the environment. The
[Minikube startup mount](https://minikube.sigs.k8s.io/docs/handbook/mount/)
maps the prepared root directly into the node. The launcher checks the
running profile, single local node and exact bind mount before submission.

```bash
PROFILE=lake-comparison
minikube start -p "$PROFILE" --keep-context --driver=docker --cpus=10 --memory=24576 \
  --mount-string="$(realpath "$ROOT"):/mnt/lake-input" --addons=metrics-server
kubectl --context "$PROFILE" create namespace spark-bench
helm repo add spark-operator https://kubeflow.github.io/spark-operator
helm install spark-operator spark-operator/spark-operator --version 2.4.0 \
  --kube-context "$PROFILE" --namespace spark-operator --create-namespace \
  --set 'spark.jobNamespaces={spark-bench}' --set spark.serviceAccount.name=spark-bench --wait
```

Quanton also requires the [licensed operator and Spark 4 mapping](quanton.md#spark-41-for-local-analytics).
The local manifest adds the image's bundled `iceberg-spark-runtime.jar` and
`iceberg-spark-quanton.jar` from `/opt/spark/user-jars/` to both classpaths.
The driver needs the Iceberg extensions during session creation.
Keep the Onehouse file outside the repository. Helm stores release values
and credentials in the cluster. Install only on a trusted local profile.

```bash
helm install quanton-operator oci://registry-1.docker.io/onehouseai/quanton-operator \
  --version 2.0.9 --kube-context "$PROFILE" --namespace quanton-operator --create-namespace \
  --values "$HOME/onehouse-values.yaml" --set 'quantonOperator.jobNamespaces={spark-bench}' \
  --set onehouseConfig.enableAIAgent=false --wait --timeout 10m
```

### Run the comparison

For `--engine gluten`, follow the [Gluten/Velox setup](gluten-comparison.md) first. Omit engines you have not configured from the example loop.

The input warehouse and job runtime mount read-only. Only the driver or
client gets write access to its own `artifacts/` output directory. Set
`EXPORT` to the same successful export used to inspect plans.

```bash
for engine in oss comet gluten trino quanton
do
  scripts/benchmarks/local-comparison run --engine "$engine" \
    --export "$EXPORT" --context "$PROFILE" --namespace spark-bench || break
done
```

Each invocation creates unique resources and removes its own resources on
exit, including a partial Trino deployment. For Quanton the runner follows
the operator-reported child application and cleans up the parent with
foreground cascading deletion. If cleanup fails, check the namespace before
starting another engine. Stop the dedicated profile with
`minikube stop -p "$PROFILE"` when finished. The input and results live on
the host. Delete only a disposable profile when its cluster state is no
longer needed.

### Query isolation

Follow the [benchmark requirements](../benchmark-requirements.md). The
launcher locks the mounted input root and rejects active applications and
pods in the dedicated namespace. The Java runner processes one case and
repetition at a time, including evidence writes. Look for
`runtime.isolation = serial-drain-v1` in the summary.

- Spark checks scheduler jobs, stages, running tasks and executor availability
  before timing. Each repetition has a unique job group. After the consumer
  finishes or throws, Spark cancels outstanding and future jobs in that group
  and waits for idle executors and the listener queue before closing counters.
  Completions from a different group invalidate the measurement.
- Trino waits for final coordinator statistics for the same query ID and
  terminal tasks, including after cancellation. A lost submission response
  without a known query ID leaves the engine state uncertain.
- An ordinary query failure ends its case. An uncertain cleanup stops the
  sequence. Check the last failure in `events.log` and the driver or client
  diagnostic before retrying. The report rejects overlapping attempts,
  mismatched records and repeated Trino query IDs.

The wall timer excludes preflight and cleanup. Spark records
`readySeconds` for preflight. Both adapters record `drainSeconds` for
post-query cleanup or final state confirmation. Node and pod utilization
describe the engine run as a whole. Pod samples require the run label and
sample windows must start within the run. These checks do not reset caches,
remove background operating system activity or make shared hardware private.

### Cache policy

- Both Trino roles use the [cache-disabled Iceberg profile](trino.md#cache-policy).
  The read-only REST service holds the exported Iceberg metadata in memory.
  The SQL travels in the request body so even long
  watchlists avoid prepared-statement header limits.
- All Spark jobs set `spark.sql.catalog.bench.cache-enabled=false`
  and `spark.sql.iceberg.executor-cache.enabled=false`. The latter covers
  [Iceberg delete files](https://iceberg.apache.org/docs/latest/spark-configuration/).
  The driver checks these settings and records them. The queries never
  request Spark table caching or persistence. Inspect `plan.cacheScans`
  when the physical plan is available.
- [Quanton documents read prefetching](https://quanton.dev/docs/engine-architecture/).
  A separate cross-query native cache remains unverified. The runner reports
  native cache status as unknown for accelerated Spark engines.
- Each invocation starts fresh engine processes. Linux page cache, JVM
  compilation and other runtime state can warm between reads. Treat these
  as repeated-query measurements. Preserve first-run times and engine order
  when interpreting medians.

## Result consumption and timing

The `java-drain-v1` contract starts before SQL submission and ends when the
result consumer finishes. Adaptive sampling uses this wall time. Startup,
post-query metric collection, artifact writes and comparison of results stay
outside the timer. No timed result consumer performs per-row hashing, string
normalization or reference checks.

| Engine | Work inside the timer | Row count |
|---|---|---|
| OSS Spark, Comet, Quanton | Iterate the executed plan's internal rows on each executor. Only one count per partition returns to the driver. Q19 and Q54 use a terminal collect of at most 100 rows to retain early stopping. | Sum of partition counts or size of the bounded result |
| Trino | Execute `EXPLAIN ANALYZE` on the original SELECT. Trino consumes pages and returns a report. The timing includes internal exchanges, report generation and delivery. | Input positions at the single `ExplainAnalyzeOperator`, read from the final query statistics after timing |

Q46 measures a full global sort. Spark must report output ordering on
`eventtime, eventid` and compatible distribution. Trino must report an
`OrderByOperator` without a redundant-order warning. Missing evidence fails
the case and excludes it from medians. These checks cover plan shape.
They do not verify every value or the order of every row.

Q07, Q10, Q15, Q17 and Q18's full projection now return a typed MAP. Q51
explicitly requests canonical JSON and still pays for that serialization.
Earlier local comparison runs used SHA-256 fingerprints even with verification
disabled. Their Trino wrapper allowed Q46's sort to disappear. Exclude those
Q46 samples from sort comparisons and start a fresh performance baseline for
all engines. Do not mix timing contracts in the same series.

## Reading the results

The default is no warm-up and two measured runs. A case whose initial
median is strictly below five seconds gets five measurements in total.
Set `--short-query-seconds 0` for fixed counts. Use `--query-ids` on any
engine to replay a subset of the export. Each invocation gets a new directory.
Read `status.json`, `summary.json`, `case-medians.csv` and `executions.jsonl`.
The Java monitor samples node and container CPU and working sets in the
dedicated namespace every 15 seconds. Check `utilization/summary.json` for
missing samples. Only fresh, unique metric timestamps enter the summary.
No profiler is enabled. Spark plans for OSS and Comet and
Trino query details go under `artifacts/`. Keep these files private.
An incomplete sample or failed case fails the run. Only complete cases get
medians. Keep failed-case lists with the comparison.

- Spark records planning and task intervals when available. Trino retains
  server-side query statistics separately. Its report operator may gather
  results across workers. Inspect internal network bytes for wide outputs.
- Trino uses its own approximate functions for Q29, an existence predicate
  for Q33, and native JSON, array and VARIANT operations. Record missing
  functionality or native fallback explicitly. These single-machine timings
  do not measure distributed object storage or remote shuffle.

### Task time and skew

Use `wallSeconds` for user-visible latency. To see the work behind it, open
`executions.jsonl`. The same measurements appear as case medians in
`summary.json` and `case-medians.csv`, for example `medianTaskRunSeconds`.
Each execution contributes one value, including one ratio computed before
taking the median. An unavailable value in any repetition leaves that case
metric null in JSON and blank in CSV. Failed cases have no medians.

| Field | Spark, Comet, Gluten/Velox and Quanton | Trino |
|---|---|---|
| `taskCount` | Task attempts ending in this query's Spark job group | Tasks reported by the coordinator, including coordinator stages |
| `taskElapsedSeconds` | Sum of launch-to-finish durations across attempts | Sum of task `elapsedTime` across all stages when the complete task list is available |
| `taskRunSeconds` | Sum of Spark `executorRunTime` | Query `totalScheduledTime` summed by Trino across drivers |
| `taskCpuSeconds` | Sum of Spark `executorCpuTime` | Query `totalCpuTime` |
| `averageParallelism` | Executor run seconds divided by wall seconds | Scheduled driver seconds divided by wall seconds |
| `maxStageTaskRatio` | Largest within-stage maximum / median executor run time | Largest within-stage maximum / median scheduled time per task |

Overlapping tasks add up. Seven tasks running together for two seconds
contribute 14 task run seconds. If the query takes four seconds overall,
average parallelism is 3.5. Spark's `taskSpanSeconds` still measures the
interval from the first launch to the last finish, including gaps. Trino
tasks can each schedule multiple drivers and spend time blocked. Their
lifetimes and their scheduled work can differ substantially. Compare these
counters within an engine. CPU counters can miss native worker threads.

Low average parallelism can reflect planning, small stages, waits, or
uneven work. Check `taskStages` in the execution record before changing
resources. Each entry gives the successful task count, median, nearest-rank
p95 and maximum run time for one stage attempt. A high `maxToMedian` on
a long stage with many tasks is worth investigating. Compare it with the
other repetitions, input sizes, spill and the utilization samples. A single
task or a zero median gives no ratio. A single-worker Trino stage often has
only one task.

Spark counts retries in the totals and excludes unsuccessful tasks from the
stage distribution. Missing attempt metrics suppress the run and CPU totals.
`taskMetrics.ignoredTaskAttempts` counts out-of-group completions, such as
tasks still finishing after an earlier failure. Older Spark records retain
`executorRunMs` but lack task lifetimes and per-stage durations.

Every new run collects these metrics automatically. Check
`jq '.taskTimingCoverage' "$RUN/summary.json"` for the number of successful
executions with each measurement and evidence file. Compare each count with
`executions`. The stage ratio count can be lower even when every task was
recorded, for example on a single-worker Trino run.

Follow `taskEvidence` from an execution to inspect individual attempts.
The runner writes these files outside the query timer.

- Spark, Comet, Gluten/Velox and Quanton write `artifacts/<case>-<repetition>.tasks.json.gz`.
  The keys are `stageId.stageAttempt`. Each entry records the task index,
  attempt, executor number local to that execution, success, launch and finish
  timestamps in milliseconds, run milliseconds, CPU nanoseconds and bytes
  for input, shuffle reads and disk spill. These counters help distinguish
  a large partition from a slow task processing an ordinary amount of data.
  A failed query can retain a partial file containing the attempts seen
  before the listener stopped.
- Trino keeps its original query info under `artifacts/`. Inspect
  `stages.stages[].tasks[].stats` for the individual task measurements.
  A pruned task list can leave the elapsed total unavailable.

## Diagnosing failures

Start with `status.json` in the run directory. Each attempt is recorded before
the timer starts. A failed query ends that case, and the runner continues with
the next case when the process can keep running. Failed cases have no median.

| File | What to inspect |
|---|---|
| `summary.json` | Each entry in `failures` identifies the engine, query, layout, case, repetition, completed samples, exception types and path to the diagnostic. |
| `artifacts/Q10-map-base-1.error.json` | Example for Q10's first attempt. Look at the last entry in `causes` for the underlying JVM error. Each entry can include a message excerpt, stack frames, Spark error condition and SQLSTATE. Trino errors include the server query ID, error name, code, location and server cause chain when available. |
| `artifacts/driver.error.json` or `artifacts/client.error.json` | An uncaught Spark driver or Trino client error, including failures during startup. |
| `cluster.error.json` | Operator and application phases, available container termination reasons, exit codes, signals and exception types captured before pod cleanup. An abrupt kill can leave only Kubernetes evidence. |
| `events.log` | Flushed attempt and completion records. When a process dies mid-query, `status.json` identifies the last unfinished attempt under `inFlight`, even if the run has no summary. |

For example, list the failures of a completed run with
`jq '.failures[] | {query, case, repetition, cause, diagnostic}' "$RUN/summary.json"`.
If writing a diagnostic failed, the event records `diagnosticUnavailable`.
Diagnostic files contain bounded, filtered excerpts. They can still contain
private details. Keep them local and review before sharing. The runner does
not save raw Kubernetes logs or request extra profiling.

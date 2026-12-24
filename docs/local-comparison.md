# Local engine timing comparison

Use one dedicated Minikube node to time the same SELECT workload on OSS Spark,
Comet, Gluten/Velox, Trino, Quanton, [Flink SQL](flink-comparison.md) and
[distributed Lakeserve](lakeserve-comparison.md) in sequence. It uses the [analytics registry](query-catalog.md)
and one shared export of parameters and Iceberg snapshot IDs. Every result
is marked **verification skipped**. Treat these runs as performance diagnostics.
Use [the validated analytics workflow](local-analytics.md) for correctness checks.

The entry point is `scripts/benchmarks/local-comparison`. With a completed
export, both `plan` and `run` use the Gradle wrapper and Java 17 or 21.
The host launcher, Kubernetes sampler, Spark drivers, Trino, Flink and Lakeserve clients, read-only
catalog and report writer run without Python. Existing exports remain usable.
Skip preparation if the dataset and calibration are unchanged.

## Scope and status

| Input | Query IDs | Cases in a full export |
|---|---:|---:|
| Default small fixture with ten retained tables | 63 | 129 |
| Size S or M with MAP and six join tables retained | 63 | 96 |

Use `--suite extended --suite ds-patterns --suite skew-join` during export to select
[Q64–Q88](local-analytics.md#opt-in-queries). Existing exports of the standard
suite remain usable. On smoke, the three suites add 76 Spark cases. Exports of
rotating inputs omit Q77's two temporary NESTED cases and use the actual
number of occupied buckets for Q66. Spark applies the optimizer switches for
Q66 and Q67 outside timing. Trino omits the Spark-specific off cases and
the explicit anti join in Q70. Its Q79 exact form interpolates adjacent
ordered ranks and its approximate form uses Trino's native estimator.
Compare matching labels and inspect the rendered SQL for dialect differences.

The 50 and 100 GiB targets apply to the original MAP files before sorting. The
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

## From an export to a timed query

1. **Bind the dataset.** The export records table snapshots and the selected
   query IDs in `comparison.json`. It also records the SHA-256 checksum of
   `parameters.json`. For example, Q19 uses the customer that owns the busiest
   machine. Q09 and Q10 use the activity and severity pair whose observed
   frequency is closest to 0.5%. All engines reuse these values.
2. **Render each case.** The runner checks the exported registry
   (`query-suite.json`) against [the SQL templates](../sql/select/analytics-v1.json),
   substitutes the saved values and snapshot references, and applies the
   engine dialect. Inspect `request.json` in an offline plan or
   `runtime/request.json` in a run to see the SQL sent to the engine.
3. **Run one engine.** One invocation starts one engine and executes the
   selected cases in registry order. It finishes all repetitions of a case
   before starting the next. Tasks can run in parallel within one query.
   The timer covers SQL submission through result consumption.
4. **Compare runs.** Use `executions.jsonl` for individual measurements and
   `case-medians.csv` for comparisons by query, layout and case. Check
   `summary.json` for runtime settings and failures.

The example loop below gives each engine its entire selection before switching
engines. To interleave engines, put a loop over query batches outside the
engine loop and pass the same `--query-ids` to each engine in a batch.
The 100 GiB series rotated the starting engine between batches to spread
first-read effects. The runner itself does not rotate engines or clear the
host page cache.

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
registries (except the [previous Q54 definition](#run-the-comparison) and
[historical join hints](#unhinted-joins)) and
edited parameters. A plan includes the engine, sample policy,
tables and SQL. Review `kubernetes.json` in each plan directory. OSS, Comet and Gluten
use a Kubeflow `SparkApplication`. Quanton wraps that specification in a
`QuantonSparkApplication`. Trino uses separate coordinator, worker and client
pods, two immutable ConfigMaps and two internal ClusterIP Services.
Use `--engine flink` separately to inspect the batch SQL adapter. The
[Flink guide](flink-comparison.md) lists its exclusions and evidence.
Use `--engine lakeserve --workers 5` for the [distributed Lakeserve adapter](lakeserve-comparison.md).
The default for Lakeserve is two workers.

## Local execution

Run one engine at a time on an otherwise idle machine. Choose the same
`--profile` for every engine in a comparison. The default is `standard`.
The flag controls engine resources. Use `--context` to select the Minikube cluster.

| Resource profile | Suggested Docker Desktop | Minikube node | Driver or coordinator | One executor or worker | Engine total |
|---|---|---|---|---|---|
| `standard` | 10 CPUs, 26 GiB | 10 CPUs, 24 GiB | 1 CPU, 3 GiB | 7 CPUs, 15 GiB | 8 CPUs, 18 GiB |
| `local` | 8 CPUs, 24 GiB | 8 CPUs, 22 GiB | 1 CPU, 3 GiB | 5 CPUs, 15 GiB | 6 CPUs, 18 GiB |

Each driver or coordinator has 2 GiB of heap. Both profiles use fixed
requests and limits. Spark starts with 100 shuffle partitions and enables
adaptive query execution (AQE) by default. Dynamic allocation stays disabled. Trino uses one worker thread
per worker CPU and task concurrency eight. Check `resourceProfile` and
`cpus` in `plan.json` and `summary.json` before comparing timings.

| Engine | Executor or worker settings |
|---|---|
| OSS Spark 4.1.4 | 12 GiB heap and 3 GiB overhead |
| Spark 4.1.4 with Comet 1.2.0 | 4 GiB heap, 8 GiB off-heap and 3 GiB overhead |
| [Spark 4.1.1 with Gluten 1.8.0 and Velox](gluten-comparison.md) | 4 GiB heap, 8 GiB off-heap and 3 GiB overhead. Iceberg 1.11.0, ANSI disabled. |
| Quanton for Spark 4.1 | The operator splits 12 GiB between heap and native memory with a requested two-thirds off-heap share, plus 3 GiB overhead. Check the actual child pod. |
| Trino 484 | 12 GiB heap, 8 GiB per-node query memory limit and 3 GiB heap headroom. Coordinator task scheduling is off. |
| Flink SQL 2.4.0 | 6,500 MiB heap, 5,376 MiB managed memory and 1,024 MiB network memory. One slot per worker CPU. Its client also requests 0.5 CPU and 1 GiB outside engine compute. |
| Lakeserve 0.2.1 | Split the worker budget across 2–5 pods on `local` or 2–7 on `standard`. The coordinator gets 1 CPU and 3 GiB. A separate Java client requests 0.5 CPU and 1 GiB. |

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

On macOS, Docker Desktop may report the input directory with a `/host_mnt`
prefix. The runner accepts that prefix only on macOS and checks the full path
against the canonical export root. Allocate enough CPU and memory to Docker
Desktop for the node and VM overhead. Use Linux for comparable timing runs.

```bash
# Docker Desktop limits apply across clusters.
PROFILE=lake-comparison
RESOURCES=standard
NODE_CPUS=10
NODE_MEMORY=24576
# For the smaller cluster, use the following values instead.
# PROFILE=lake-comparison-local
# RESOURCES=local
# NODE_CPUS=8
# NODE_MEMORY=22528

minikube start -p "$PROFILE" --keep-context --driver=docker --cpus="$NODE_CPUS" --memory="$NODE_MEMORY" \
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

To inspect a smaller run against an existing export, use
`scripts/benchmarks/local-comparison plan --profile local --engine oss --export "$EXPORT" --query-ids Q01`.
For a run, use the resource profile and context chosen during setup.

For a single query ID, `--case LABEL` selects just that case across eligible
layouts. [Q54](query-catalog.md#q54-any-100-sparse-events) has one case,
`sparse`. The two event ID suffixes are fixed in the template. An existing
export with the previous customer-filtered Q54 still works if every other
registry entry matches. The runner renders the new case without changing the
export. Keep historical `Q54-map-base` timings separate from `Q54-map-sparse`.

```bash
scripts/benchmarks/local-comparison plan --engine oss --profile "$RESOURCES" \
  --export "$EXPORT" --query-ids Q54
scripts/benchmarks/local-comparison run --engine oss --profile "$RESOURCES" \
  --export "$EXPORT" --context "$PROFILE" --query-ids Q54
```

For the standard comparison, omit the case filter.

```bash
for engine in oss comet gluten trino quanton
do
  scripts/benchmarks/local-comparison run --engine "$engine" --profile "$RESOURCES" \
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

### Comparing adaptive query execution

The Minikube comparison runner defaults to `--aqe on` for OSS Spark, Comet,
Gluten and Quanton. Use `--aqe off` to reproduce the previous fixed setting.
Both flags apply to `plan` and `run`. Spark checks the setting before the first
query. Check `runtime.aqe` in `summary.json` before combining results.
Flink and Trino reject these Spark options. Data generation, Iceberg
preparation and the separate Python diagnostics have their own settings.

To compare both settings, reuse one export and the same resource profile.
This example runs the join cases with AQE on first and reverses the order
for the remaining cases. Each application starts with a fresh JVM. The host
page cache can stay warm. Repeat with the order reversed for close results.

```bash
for mode in on off
do
  scripts/benchmarks/local-comparison run --engine oss --profile "$RESOURCES" \
    --export "$EXPORT" --context "$PROFILE" --query-ids Q25,Q26 --aqe "$mode" || exit 1
done
for mode in off on
do
  scripts/benchmarks/local-comparison run --engine oss --profile "$RESOURCES" \
    --export "$EXPORT" --context "$PROFILE" --query-ids Q31,Q59,Q71 \
    --aqe "$mode" || exit 1
done
```

Inspect the `plan` in each row of `executions.jsonl`. The counters follow
the executed adaptive plan through query stages. Compare `adaptivePlans`
with `finalAdaptivePlans`, check join types and count shuffle readers that
coalesced partitions or handled skew (`coalescedReads`, `skewedReads`).
These reader counts are distinct from task counts. The join counters refer
to standard Spark operators. Use vendor operator evidence for native joins.
A skewed Q59 window has a different constraint from a skewed Q26 join.
Compare task tails for both. Adaptive sampling controls repetitions
independently of Spark AQE.

### Unhinted joins

The standard SQL leaves join strategy to each engine. Q23, Q25, Q26 and
Q32 each have one case labeled `unhinted`. The selection, snapshots and
result columns stay the same. The runner accepts exports with the exact
previous hinted definitions and renders the current SQL. Compare historical
`base` timings separately. Flink's `OPTIONS` pins the Iceberg snapshot and
leaves join selection to the optimizer.

| Query | What to inspect |
|---|---|
| Q23 | Does the engine broadcast the small inventory? Every matched event needs its department. Q24 instead uses a selective machine filter. |
| Q25 | Count event ID exchanges for the customer-bucketed MAP input and check the large join strategy. |
| Q26 | Check whether the engine broadcasts the per-class peaks or shuffles on the hot classification key. A broadcast may avoid a skewed join altogether. |
| Q32 | Compare the Q25 calculation with aligned event ID buckets. The flat input changes physical width as well, so inspect exchange counts and scan bytes separately. |

### Q88 large skewed join

Use `--suite skew-join` or `--query-ids Q88` on a prepared warehouse. Q88 uses
the sorted MAP table twice, pinned to the same snapshot. It needs no new table
or calibration scan. Leave older exports intact and make a fresh export that
includes Q88. The example uses the M profile.

```bash
python3 scripts/benchmarks/local-analytics.py --phase export --size m \
  --output build/analytics/m --query-ids Q88
# Set EXPORT to the printed export directory and PROFILE to the running cluster.
for sample in skewed:on skewed:off uniform:off uniform:on
do
  scripts/benchmarks/local-comparison run --engine oss --profile local \
    --context "$PROFILE" --export "$EXPORT" --query-ids Q88 \
    --case "${sample%:*}" --aqe "${sample#*:}" || break
done
```

The [SQL registry](../sql/select/analytics-extended.json) supplies both cases.
The fact side carries 15 event fields through the join. The lookup side
contains one row per event ID and a single fallback row. The `uniform` case
matches every event on its UUID. The `skewed` case maps first bytes 0x00
through 0x32 to the fallback key. Those IDs already resolve to the fallback
type in the uniform lookup. Both cases should return every payload exactly
once with the same resolved type. This controls fanout and output volume.
The small reference decodes the first byte as a number. The scaled control
projects directly from the pre-sort input without a join.

Compare like cases across AQE settings and compare both key distributions
at each setting. Inspect the final plan for the join strategy, skew markers
and `plan.skewedReads`. Count shuffle-reading tasks separately from scan tasks.
Use task evidence to compare the largest and median shuffle reads, maximum
task duration and disk spill. A task may read both inputs. Its bytes do not
directly measure an individual map output partition. A broadcast join, an
unsplit join or no spill is a valid result. Record which occurred.

With the [Spark default settings](https://spark.apache.org/docs/4.1.4/sql-performance-tuning.html#optimizing-skew-join),
a partition must exceed both 256 MiB and five times its side's median
partition size for skew handling. Execution memory changes the likelihood
of spills. More cores change how much the remaining tasks wait for a single
hot partition. Compare with the [EKS resource example](eks.md#oss-spark-comet-and-quanton-eks-tests)
only after checking the actual executor allocation, shuffle settings, Spark
version and storage. That example runs compaction. Q88 measures SELECT.

**Local example on M.** OSS Spark 4.1.4 with Iceberg 1.12.0 read 32,828,125
events. Of these, 6,538,452 mapped to the same fallback key. Each case ran
twice per setting with one five-core executor, 12 GiB heap, 3 GiB overhead
and 100 initial shuffle partitions. The table gives medians. The two
read columns refer to the join stage. The time for the slowest task
uses executor run time. The stage spans first task launch to last completion.

| Case | AQE | Join tasks | Median read MiB | Largest read MiB | Slowest task s | Join stage s | Disk spill MiB | Wall s |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Skewed | Off | 100 | 44.8 | 948.5 | 81.4 | 86.4 | 689.7 | 171.5 |
| Skewed | On | 118 | 44.8 | 66.7 | 7.8 | 59.5 | 0 | 170.2 |
| Uniform | Off | 100 | 54.0 | 54.2 | 4.4 | 40.5 | 0 | 131.9 |
| Uniform | On | 100 | 54.0 | 54.2 | 5.7 | 45.7 | 0 | 145.9 |

Both adaptive skewed plans showed `SortMergeJoin(skew=true)`. Every uniform
run kept 100 join tasks. All executions completed. The skewed join stage
benefited from splitting, while the end-to-end times were close and varied
between repetitions. The host page cache was uncontrolled. The timing runs
skipped result verification. Separate fixture tests check the output of
both key mappings.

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
  terminal tasks, including after cancellation. When a limit cancels a scan,
  Trino 484 can include unstarted splits in the final `queuedDrivers` count.
  A nonzero count is accepted only for a finished query with all tasks
  accounted for and ended, no running or blocked work, and the entire queue
  attributed to canceled tasks. Inspect the saved task statistics for evidence.
  A lost submission response without a known query ID leaves the engine state uncertain.
- Flink checks the job ID and terminal state, then waits for one TaskManager
  with every slot free. See [Flink SQL evidence](flink-comparison.md#runtime-and-evidence).
- An ordinary query failure ends its case. An uncertain cleanup stops the
  sequence. Check the last failure in `events.log` and the driver or client
  diagnostic before retrying. The report rejects overlapping attempts,
  mismatched records and repeated Trino or Flink job IDs.

The wall timer excludes preflight and cleanup. Spark and Flink record
`readySeconds` for preflight. The adapters record `drainSeconds` for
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
| Flink SQL | Plan the bounded SELECT, convert the result to Java rows, drain on the TaskManager and wait for job completion. | Accumulator from all drain subtasks |
| Lakeserve | Run `EXPLAIN ANALYZE` over HTTP. Include planning, execution and report delivery. | Root operator's `output_rows`. If rounded, keep its display text and leave the exact count null. |

Q46 measures a full global sort. Spark must report output ordering on
`eventtime, eventid` and compatible distribution. Trino must report an
`OrderByOperator` without a redundant-order warning. Flink requires a single
sort task on both keys in the executed job plan. Lakeserve checks the worker
sort keys and the coordinator's ordered merge. Missing evidence fails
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
Use `--warmups 1` to execute each case once in the same application
immediately before its measured repetitions. The warm-up uses the same
SQL, result consumer and isolation checks. It is recorded as repetition
zero in `warmups.jsonl` with its own evidence. Its duration is excluded
from the sampling decision, medians and task coverage. If a warm-up fails,
the case fails without measured repetitions. Use `--warmups 0` to restore
the default. Keep results from the two policies separate.

Set `--short-query-seconds 0` for fixed counts. Use `--query-ids` on any
engine to replay a subset of the export. Each invocation gets a new directory.
Read `status.json`, `summary.json`, `case-medians.csv` and `executions.jsonl`.
The Java monitor samples node and container CPU and working sets in the
dedicated namespace every 15 seconds. Check `utilization/summary.json` for
missing samples. Only fresh, unique metric timestamps enter the summary.
No profiler is enabled. OSS, Comet and Gluten save a Spark plan per repetition
under `artifacts/`. The text includes initial and final plans when Spark
provides both. Quanton omits plan text. Trino stores query details here too. Keep these files private.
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
| `quanton-task-errors.json` | Up to 32 filtered Quanton task failures from the completed driver's available log, including retries that succeeded later. Match `stage` (stage ID and attempt) and `task` (index and attempt) to the repetition's `.tasks.json.gz`. The file is absent if no matching warnings were found. |
| `artifacts/driver.error.json` or `artifacts/client.error.json` | An uncaught Spark driver, Trino client or Flink client error, including failures during startup. |
| `cluster.error.json` | Operator and application phases, available container termination reasons, exit codes, signals and exception types captured before pod cleanup. Check `driver.quantonTaskErrors` for matching warnings in the driver log tail if the application failed. |
| `events.log` | Flushed attempt and completion records. When a process dies mid-query, `status.json` identifies the last unfinished attempt under `inFlight`, even if the run has no summary. |

For example, list the failures of a completed run with
`jq '.failures[] | {query, case, repetition, cause, diagnostic}' "$RUN/summary.json"`.
If writing a diagnostic failed, the event records `diagnosticUnavailable`.
Diagnostic files contain bounded, filtered excerpts. When `messageRedacted`
is true, the runner omitted sensitive text. Check the same entry's `message`
for any remaining native exception, error source, error code and reason.
The runner shortens Quanton's exception class name in message text and keeps
the full class name in `type`. Keep diagnostics local and review them before
sharing. The runner does not save raw Kubernetes logs or request extra profiling.

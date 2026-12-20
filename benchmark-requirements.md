# Benchmark requirements

Use this checklist when adding a query or engine, running a comparison, or
publishing results. The [Minikube guide](docs/local-comparison.md) describes
the Java timing runner. The [runner matrix](docs/README.md) lists the other
deployments. The requirements apply to comparable results regardless of
deployment. A requirement in this file alone does not establish that a runner
implements it.

## 1. Identify the experiment

- Record the source revision and local changes, runner and timing contract,
  dataset fingerprint, schema version, query registry and exact case list.
  Retain rendered SQL, calibrated parameters, run order and random seeds locally.
- Record the engine, Spark, Scala, Iceberg, JVM and native library versions as
  applicable. Pin images and dependencies. Keep the effective settings,
  actual image identity and hardware inventory with the result.
- Declare the variable under test. Hold the other inputs and budgets fixed.
  Label tuning experiments, cold starts, warm repeats, concurrent workloads
  and failure recovery separately. A smoke test establishes operability only.

## 2. Use equivalent inputs and resources

- Verify snapshot IDs, schema and input fingerprints before use and recheck
  them after each engine. Never silently regenerate, replace or compact data.
  Read the same pinned snapshots, including all join inputs, in a comparison.
- Describe physical data size, row counts, time span, distributions and skew,
  sort order, partitioning, file and row-group sizes, codec, indexes and
  delete files. Size S targets 50 GiB of **original MAP data**. Report sorted
  data and related tables separately. Recalibrate parameters on regenerated data.
- Keep SELECT inputs read-only. For mutations, restore and verify the tagged
  baseline between engines, including after failure. Measure commits as part
  of the operation. Keep preparation, validation and restoration outside it.
- Match workers, vCPUs per node, CPU limits, total engine memory and concurrent
  work unless the experiment explicitly varies them. Record physical cores,
  SMT, architecture, network, storage and FileIO. Document driver/coordinator
  resources and any additional clients, catalogs and services.
- Separate JVM heap, native/off-heap memory, overhead, query memory, spill
  space and task slots. Check the actual pods as well as requested settings.
  Record dynamic allocation, AQE, vectorization, shuffle and broadcast settings.

## 3. Isolate each measurement

- For single-query latency, run one engine at a time on dedicated resources.
  Prevent concurrent launches, check for leftover jobs and pods, and clean
  up only resources owned by the run. Keep provisioning and image pulls out
  of timed work. An intentional concurrency test needs its own protocol.
- Assign a unique run, query, table, case and repetition to each attempt.
  Execute one attempt at a time. Record its start before submission and
  exactly one result or failure. Reject mixed, duplicate, reordered and
  incomplete event streams.
- Confirm the previous query is finished, including asynchronous work,
  before starting another. On cancellation, timeout or failure, cancel
  remaining work, wait for the engine and listeners to drain, and confirm
  worker availability. **Stop the sequence if isolation cannot be confirmed.**
  A fixed sleep or an empty listener queue alone gives insufficient evidence.
- Scope Spark tasks to the attempt's job group and stage attempt. Scope
  Trino statistics to the exact returned query ID and final task state.
  Finish evidence writes before the next timer. Exclude samples affected by
  overlapping work. Preserve the reason, including any lost executor or retry.
- Keep node and pod utilization separate from query counters. Attribute pod
  samples only to the current run. A sampling window spanning multiple
  queries cannot establish CPU consumption for one of them.
- Declare cache policy for every layer. Disable reusable result and data
  caches for a cache-disabled comparison where supported. Record unknown
  native cache behavior. Avoid persistent tables, views or session changes
  across cases. Track JVM warm-up, host page cache and background I/O.
  An idle scheduler alone does not guarantee cold or independent hardware.
  For conclusions sensitive to order, repeat with balanced engine and case order.

## 4. Measure equivalent work

- Give every case a purpose, expected selectivity and output shape, and
  identify the physical evidence needed. Document intentional SQL dialect,
  null, time zone, type, approximation and ANSI differences. Keep unsupported
  cases visible. Never silently simplify an operation to make it run.
- When a runtime changes semantics for acceleration, check the affected
  expressions explicitly. The [Gluten/Velox profile](docs/gluten-comparison.md)
  disables ANSI mode. Check casts, overflow and invalid values before
  comparing its results with Spark profiles that leave ANSI enabled.
- Use Java for new timing drivers and result consumers. Start a monotonic
  timer before SQL submission and stop after the defined consumer completes.
  Include planning and execution. Exclude cluster startup, calibration,
  validation, diagnostics, report writing and the transition between queries.
- Force all required projections, filters, ordering and limits to execute.
  Preserve bounded early termination. A count wrapper can remove projection
  or sorting work. Check the executed plan and counters for essential operators.
  Under `java-drain-v1`, Spark drains internal rows on executors with bounded
  collects for Q19 and Q54. Trino uses `EXPLAIN ANALYZE`, including report
  overhead. Q46 needs global ordering evidence. Keep unlike contracts separate.
- Fix the repetition policy before measuring. The Minikube default has no
  warm-ups and starts with two measurements. If their median is strictly
  below five seconds, extend to five total. Retain the first execution and
  all samples. Use the median of the full planned sample for a completed case.
  Never select only the fastest run or silently drop a slow repetition.

## 5. Capture enough evidence to diagnose performance

- Keep lightweight metrics independent of correctness verification. Record
  wall time, planning, task span and remaining overhead where available.
  Use the engine's own definitions. Missing values stay missing. Do not add
  overlapping intervals or separate phase medians to reconstruct wall time.
- Retain task count, summed task lifetimes, summed execution work, CPU time
  and task-level evidence per repetition. Calculate average parallelism as
  task run seconds divided by wall seconds **before** taking the case median.
  Spark executor time and Trino scheduled driver time differ. Trino can run
  multiple drivers in a task. Native CPU use may exceed JVM thread counters.
- Compare successful tasks within a stage attempt using median, p95, maximum,
  and maximum divided by median. Leave the ratio unavailable for a single
  task or zero median. Inspect input bytes, shuffle, spill, waits, retries and
  executor placement before attributing a long tail to skew. Low parallelism
  alone does not prove poor allocation.
- Check native execution and fallback with the actual plan or operator
  counters. An enabled plugin or a successful job does not prove acceleration.
- Use existing asynchronous callbacks and final engine statistics. Keep
  compression, artifact writes and aggregation outside the timer. Do not
  add a second scan or timed network call for metrics. Enable profiling only
  for explicitly requested diagnostic runs. Recheck changes to collection
  with paired runs against the prior build, including short and task-heavy
  cases. Report timer effects and extra elapsed time separately.

## 6. Validate and report honestly

- Verify result values outside the timer against a trusted reference before
  making correctness claims. Include multiplicity, nulls and required order.
  Mark performance-only runs **verification skipped**. Equal row counts alone
  establish neither equality nor correct ordering.
- Preserve failures, incomplete attempts, timeouts, missing metrics and
  recovery events with identifiers and bounded diagnostics. Exclude failed
  cases from medians. Flag recovered cases and show how exclusions affect
  comparisons. Keep the raw record when a sample is invalidated.
- Compare the same completed cases and report the denominator, excluded
  cases, aggregation method and baseline. Separate wall time from aggregate
  task work and total suite duration. Report full-suite results separately
  when coverage differs. Avoid claims of significance from noisy small samples.
- Keep generated artifacts under ignored `build/`. Keep credentials and
  vendor configuration out of the repository. Review and anonymize results
  before sharing. Preserve enough evidence to reproduce every published number.

## Checks for the Java Minikube runner

The launcher locks the mounted input root and checks the dedicated namespace.
The timed adapters enforce serial execution and the report checks event
pairing. Inspect `status.json`, `summary.json` (including `taskTimingCoverage`),
`executions.jsonl`, `case-medians.csv`, linked task evidence and
`utilization/summary.json`. See [task time and skew](docs/local-comparison.md#task-time-and-skew)
and [failure diagnostics](docs/local-comparison.md#diagnosing-failures).

Review hardware contention, native coverage, cache state, SQL equivalence,
result validation and the fairness of exclusions separately. The Java
comparison skips result verification. Its checks do not automatically apply
to the other runners. Run `scripts/verify` and the relevant local integration
tests when changing the harness. A real benchmark needs separate authorization.

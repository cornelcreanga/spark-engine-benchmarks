# Trino SELECT benchmark on GKE

For the 63-query suite on local Iceberg data, see the experimental
[local comparison runner](local-comparison.md). It uses the same pinned
Trino image and a local read-only REST catalog. The local timing runner uses a
Java client and `EXPLAIN ANALYZE`. The GKE adapter below retains the original
fingerprint workflow.

For Q49–Q53 use the separate [local Parquet page index comparison](local-analytics.md#parquet-page-indexes).
It runs Trino 484 twice per pair against the same Spark snapshot and checks the
connector's skipped-row counter against the change in physical input positions.

This adapter runs the same **15 MAP queries** as the [Spark GKE benchmark](gke.md)
against its retained sorted Iceberg snapshot. It uses Trino **484**, with bundled
Iceberg **1.12.0**, and a pinned multi-architecture official image. It supports both
AMD64 and ARM64 nodes. It does not generate data, rewrite files or install a Spark
operator. The existing independent `scripts/bench validate-trino` compaction check
is a different workload.

Versions come from the pinned [Trino 484 source](https://github.com/trinodb/trino/blob/484/pom.xml);
the benchmark uses its bundled libraries without replacing connector JARs.
The pinned Trino image runs Corretto Java 25; its JVM distribution/version is
another runtime difference from the Spark image, not a version-matched JVM test.

Statement results retain exact byte counters (`statementStats.physicalInputBytes`)
alongside the full QueryInfo diagnostics; formatted DataSize strings can be rounded.

## Matching the Spark comparison

| Allocation | OSS Spark baseline | Trino |
|---|---|---|
| Nodes | 2 nodes, 16 vCPUs each | Same existing nodes; checked before deployment/run |
| Control pod | 1 driver, 5 CPUs, 15 GiB heap + 3 GiB overhead | 1 coordinator, 5 CPUs, 15 GiB heap, 18 GiB pod |
| Execution pods | 5 executors, 5 CPUs each | 5 workers, 5 CPUs each |
| Worker memory | 32 GiB heap + 6 GiB overhead | 32 GiB heap, 38 GiB pod |
| Concurrency | 6 Spark task slots per executor | 6 maximum worker threads; task concurrency 8 |
| Exchange compression | ZSTD | ZSTD |
| Regex | Java in OSS / native in Comet | RE2J |
| Input | Sorted MAP snapshot, Parquet/ZSTD | Same table, snapshot, SQL parameters and files |

CPU requests **and limits** are five per pod. Coordinator task execution is
disabled. Trino task concurrency is a power of two and controls parallel drivers
within a task; it is **not equivalent to Spark slots**. Six worker threads also
do not cap every Trino JVM thread. Record both settings and measured CPU use.
The worker's per-query memory limit is 22 GiB, with 8 GiB JVM heap headroom;
the cluster query user-memory limit is 110 GiB. These are Trino accounting limits,
not an off-heap allocation equivalent to Comet. The rest of the pod budget covers
native/direct buffers and JVM/container overhead.

Use the **same node count, vCPUs, machine type and CPU limits** as the Spark run
being compared. The plan defaults to 2 × 16 vCPUs; its preflight rejects larger
nodes rather than silently accepting a historical connection file for 32-vCPU
C4A nodes. Plan values explicitly record any other selected hardware. Compare
physical cores/SMT, SSDs, networking, scheduling and FileIO differences too.
Trino uses its native GCS filesystem rather than Spark's Iceberg GCSFileIO.
Multipart upload sizing has no effect on these read-only queries.

## Cache policy

Both coordinator and worker catalogs explicitly set:

```properties
fs.cache.enabled=false
iceberg.metadata-cache.enabled=false
iceberg.parquet-footer-cache.type=none
iceberg.rest-catalog.case-insensitive-name-matching=false
iceberg.rest-catalog.case-insensitive-name-matching.cache-ttl=0s
iceberg.rest-catalog.case-insensitive-name-matching.namespace-cache.enabled=false
iceberg.security=read_only
```

`fs.cache.enabled=false` disables the filesystem data cache.
`iceberg.metadata-cache.enabled=false` disables the coordinator's cross-query
Iceberg metadata cache. This also removes the associated memory-cache configuration
path: setting `fs.memory-cache.ttl` alongside it is rejected as unused by 484.
The [Parquet footer cache](https://trino.io/docs/current/connector/iceberg.html)
is explicitly set to `none`. No cache disk or service is mounted or installed. Metadata-only query optimization
is explicitly disabled. No result cache is configured.

These are **configurable data and cross-query metadata caches**, not every cache
inside a process. Trino still retains table metadata within a query, JIT/code
caches and authentication/connection state. The adapter does not flush host OS or
cloud-provider caches. Warm-ups may warm the JVM and connections even with data
caching off; a cold-cache claim would be incorrect. See the upstream
[Iceberg caching documentation](https://trino.io/docs/current/connector/iceberg.html#iceberg-metadata-caching),
[filesystem cache settings](https://trino.io/docs/current/object-storage/file-system-cache.html)
and [task settings](https://trino.io/docs/current/admin/properties-task.html).

Role-specific ConfigMaps are immutable and content-addressed. Before measurement,
the adapter verifies live ConfigMaps, image, pod readiness, CPU/memory allocations,
and mounted configuration identities against the saved plan. A changed manifest,
enabled cache or incomplete worker count fails the run.

## Plan, deploy, measure, stop

Put account details in an ignored GKE connection JSON as described in
[the GKE guide](gke.md). Reuse a **successful OSS run's `results/` directory** for
the current suite, containing `table-state.json`, `manifest.json`,
`query-suite.json`, `query-validation.json`, `status.json` and rendered
`Q01-map.sql` through `Q15-map.sql`. Q15 also requires the saved
`zero-match-selection.json` and an empty expected fingerprint.
The plan allowlists only these small artifacts;
it does not copy Spark logs or credentials. All generated files stay in `build/`.

```bash
# Offline: no cloud calls, image publication or cluster start.
python3 scripts/benchmarks/gke-trino-select.py plan \
  --connection infrastructure/gke/local/connection.json \
  --reference build/gke-select/YOUR_OSS_RUN/results \
  --output build/gke-trino/comparison

# Review the hardware, resources, translated SQL, cache policy and lifecycle.
cat build/gke-trino/comparison/plan.json
cat build/gke-trino/comparison/kubernetes.json
```

`--query-ids Q06` selects just the two-key MAP lookup, while retaining the same
reference and settings. `--task-concurrency` accepts powers of two;
`--worker-threads` is separately configurable. Defaults are one warm-up and two
measured repetitions, matching Spark; `--warmups 0 --repetitions 1` is available
for a deliberate single-measurement experiment. Review these differences in the
plan before comparing results.

The following commands **mutate an existing cluster or run a benchmark**. Use
them only as part of an authorized benchmark lifecycle with reviewed GKE creation
and teardown plans. The adapter does not create nodes, start the REST catalog,
change IAM or delete retained data. First follow the GKE guide to provision the
matching nodes and bootstrap the existing catalog/Workload Identity service
account; stop Spark execution pods before deploying Trino.

```bash
python3 scripts/benchmarks/gke-trino-select.py deploy --plan build/gke-trino/comparison
python3 scripts/benchmarks/gke-trino-select.py run --plan build/gke-trino/comparison
# Optional read-only cAdvisor/node-exporter I/O counters, matching Spark --io-counters:
# python3 scripts/benchmarks/gke-trino-select.py run --plan build/gke-trino/comparison --io-counters

# Collect results before removing pods; the run command saves logs even on failure.
python3 scripts/benchmarks/gke-trino-select.py stop --plan build/gke-trino/comparison
```

`stop` removes only this adapter's Trino deployments, service and ConfigMaps.
**It does not stop billable GKE nodes or Cloud NAT.** Complete the reviewed
[GKE compute teardown](gke.md#infrastructure-and-lifecycle) afterwards, preserving
the bucket and catalog disk. Failed runs likewise need the stop/teardown steps.
The coordinator HTTP service is ClusterIP; the client opens a loopback-only
`kubectl port-forward`. No public Trino endpoint or downloaded GCS key is created.

## Timing, correctness and metrics

Every source table reference pins the saved Spark snapshot using Trino time
travel. The adapter checks the `select_sorted` tag before and after the suite,
and verifies exactly five workers of the pinned version before each execution.
SQL translation preserves selected keys/values, regex patterns, tenant/time
bounds and the selective Q09/Q10 predicate. Dialect differences are explicit:
`regexp_like`, `UNNEST`, interval syntax, ascending NULL placement and canonical
sorted-key MAP JSON. Timestamps are normalized to UTC for the result sink.

The query timer covers planning, execution and a **distributed count/SHA256
multiset sink**. The sink consumes every projected value and returns five small
aggregate values, avoiding an unbounded result transfer through the workstation.
It reproduces Spark's length-prefixed UTF-8 hashing, then reconstructs its two
128-bit hash sums in Python. Every warm-up and repetition must match the saved
Spark fingerprint; mismatch fails immediately. These are probabilistic equality
checks, not a row-by-row proof. Top-N ties can differ across engines if the SQL
does not define a total order; the current Q02 includes explicit tie breakers.

The sink is implemented as Trino SQL rather than Spark's JVM RDD consumer, so
optimizer choices and sink CPU cost differ. Timings therefore include an engine
specific result-consumption cost; compare plans and CPU rather than treating
them as identical reader-only measurements. Startup, readiness, schema discovery,
untimed EXPLAIN, report writing and metrics collection are outside the timer.

The GKE Trino adapter uses fixed counts, by default one warm-up and two
measurements. The [analytics sampling policy](local-analytics.md#adaptive-repetitions-and-timing)
applies to the Spark analytics runners. For Trino, use client wall time for
the end-to-end comparison and inspect saved `queryStats` for server timing
when available. Keep each engine's phase breakdown separate. Spark's task
span and Trino's server execution time have different boundaries.

Results are in `PLAN/measurement/results/`:

- `executions.jsonl`: per-query wall times, fingerprint match and complete query
  counters. `summary.json` gives measured medians and query descriptions.
- `Qxx-REPETITION-query.json`: QueryInfo, stages and operator stats, including
  physical/processed input bytes and rows, physical input read time, total CPU,
  scheduled/blocked time, internal network bytes, peak memory, spill and GC stats
  where Trino exposes them. Missing counters remain unavailable.
- Rendered SQL, timed sink SQL, output types, distributed plans, session settings,
  reference manifest, exact input snapshot and final success/failure status.
- `PLAN/measurement/utilization/`: lightweight 15-second node/pod CPU and working
  set samples. No profiler, wall/thread sampling or detailed collector runs.
  Pod roles distinguish coordinator and workers. Logs/configs remain private.

Physical input bytes measure what the connector reports; they are not a complete
NIC/GCS billing count and may omit metadata or read-ahead overhead. Blocked time
includes pipeline/backpressure/exchange waits and is **not an S3/GCS latency
measurement**. Use CPU, read time, operator statistics and node/pod utilization
together when judging CPU versus I/O pressure. For independent GCS server counters,
the existing `scripts/monitoring/collect-gcp-io.py` accepts the saved execution
start/end times; allow for its documented metric delay and boundary overlap.

## Checks

`scripts/verify` includes offline reference/dialect, HTTP failure, cache policy,
deployment/resource and matched-node preflight tests, without deploying anything.
The optional local execution test uses Docker, builds the job JAR, and starts
disposable Spark/Trino containers:

```bash
python3 scripts/tests/integration-trino-select.py --output build/trino-check-1
```

It executes all 15 queries through real Spark and Trino and compares their output
fingerprints on a small in-memory fixture, including Unicode, literal dotted
keys, escaped/null MAP values, booleans and timestamps. It also checks empty
results and all 26 regex positive/negative fixtures with RE2J, and starts Trino
with the production cache-disabled catalog settings. It does **not** validate
GKE credentials, Parquet reader I/O or large-data performance; those require a
separately authorized smoke/cloud run.

# GKE Standard query benchmarks

The runner uses Apache Spark 4.1.4 and Iceberg 1.12.0 on Kubernetes. Choose
the workload before preparing data. The two paths use different tables and
result manifests.

| `--size` | SQL and input | Engines |
|---|---|---|
| `smoke` or `full` | Original 15 queries on one sorted MAP table | OSS Spark and Comet 1.2.0. The separate [Trino adapter](trino.md) reuses the saved Spark reference. |
| [`analytics-s`](#analytics-s-pilot) | 63 queries, 129 standard cases on ten tables derived from a 50 GiB MAP source | OSS Spark only |

## Infrastructure and lifecycle

`infrastructure/gke/` defines a single-zone Standard cluster with five
`c4-highmem-16-lssd` workers. Two local SSDs per node back Kubernetes ephemeral
storage, including Spark `emptyDir` shuffle/spill directories. GCS stores the
reusable data, Iceberg table metadata, event logs and query reports. Nodes have
private IPs and Cloud NAT; the public control-plane endpoint allows only the
configured workstation CIDR. Workload Identity supplies storage credentials;
no downloaded service-account keys are needed.

The Iceberg REST fixture 1.10.1 runs with a retained 10 GiB Hyperdisk Balanced
SQLite database, while both Spark clients use Iceberg 1.12.0. The official fixture
image includes GCSFileIO. This single-writer catalog is a benchmark fixture, not a
production HA catalog. Executors read GCS directly; it is not a data proxy.

Account/project creation, billing, ADC login and quota approval are prerequisites.
The Terraform provider also needs Cloud Resource Manager enabled for its project
lookups. Bootstrap it once with `gcloud services enable
cloudresourcemanager.googleapis.com --project=PROJECT_ID`; the stack then manages
its enabled state along with the remaining APIs. See [the stack guide](../infrastructure/gke/README.md).

Start with one worker and the separate 1 GiB smoke input, then scale to five.
After collecting results, review and apply the stack's targeted compute teardown
plan. Keep the bucket, catalog disk and images; their storage continues to be
billed. Do not delete the input or its retained snapshots. A later apply restores
compute and the same catalog disk can be reattached.

## Build and run

Place account values in ignored `infrastructure/gke/local/`, initialize Terraform,
run mocked tests from a clean copy, and review a saved plan before applying:

```bash
terraform -chdir=infrastructure/gke init
terraform -chdir=infrastructure/gke plan -var-file=local/site.tfvars -out=local/create.tfplan
terraform -chdir=infrastructure/gke show local/create.tfplan
python3 scripts/infra/gke-apply.py infrastructure/gke/local/create.tfplan
terraform -chdir=infrastructure/gke output -json connection > infrastructure/gke/local/connection.json

# This configures kubectl and changes the current context; the adapter also pins its context explicitly.
gcloud container clusters get-credentials CLUSTER --zone ZONE --project PROJECT_ID
python3 scripts/benchmarks/gke-map-select.py images --connection infrastructure/gke/local/connection.json
python3 scripts/benchmarks/gke-map-select.py bootstrap --connection infrastructure/gke/local/connection.json
python3 scripts/benchmarks/gke-map-select.py submit --connection infrastructure/gke/local/connection.json \
  --size smoke --phase all --engine oss
python3 scripts/benchmarks/gke-map-select.py watch --connection infrastructure/gke/local/connection.json
```

The images command builds the application JAR, checks Maven artifact digests,
stages that small JAR privately in GCS and records pinned Apache Spark/Python
image digests. Init containers download the public runtime JARs inside GKE and
check their SHA-256 values before Spark starts. This avoids uploading the entire
Spark base image over the workstation uplink. Both engines use the same Spark
image; Comet adds its pinned JAR and settings. Only allowlisted public
config/calibration files enter the runtime payload. Metadata-service credentials
stay in memory; no downloaded credential files are created.
Kubernetes manifests, resolved input properties and private connection details
remain under ignored `build/` or `infrastructure/gke/local/`.

`watch` saves the completed driver log, basic pod/node utilization and reports.
The workload uploads reports through GCSFileIO outside query timing. Collection
uses `gcloud storage rsync`; it does not depend on executing inside a terminated
container. Spark event logs are written to local SSD and uploaded after Spark stops for
final executed-plan analysis. They do not synchronously flush to GCS during
measurements; this avoids object-store listener backlogs.

Submit Comet with `--phase queries --engine comet --reference PATH`, where PATH is
that OSS run's local `results/` directory. Only its SQL, snapshot, key selection,
status and output fingerprints are mounted as the reference. The adapter rejects
concurrent active driver pods. On five C4 workers with 38 GiB executors,
use `--size full --phase prepare --engine oss --executors 10` to prepare
the full MAP input. Then pass `--size full --phase queries --executors 10`
to each engine. Collect each run before submitting the next.

## Analytics S pilot

The experimental `--size analytics-s` path uses OSS Spark 4.1.4 and a fresh
`bench.analytics_s_v1` namespace. Follow the same lifecycle and bootstrap
procedure above. Review resource placement for five executors. The cloud
workflow retains all ten tables, including the original and sorted copies
of all four event layouts. A 50 GiB MAP target can therefore require several
hundred GiB of storage. Only the local workflow rotates temporary layouts.

```bash
python3 scripts/benchmarks/gke-map-select.py submit --connection infrastructure/gke/local/connection.json \
  --size analytics-s --phase prepare --engine oss --executors 5
python3 scripts/benchmarks/gke-map-select.py watch --connection infrastructure/gke/local/connection.json
# Replace PREPARE_RUN with the collected directory name.
python3 scripts/benchmarks/gke-map-select.py submit --connection infrastructure/gke/local/connection.json \
  --size analytics-s --phase queries --engine oss --executors 5 \
  --prepared build/gke-select/PREPARE_RUN/results/prepared.json \
  --warmups 1 --repetitions 2 --short-query-seconds 5 --short-repetitions 5
python3 scripts/benchmarks/gke-map-select.py watch --connection infrastructure/gke/local/connection.json
```

Use the original preparation manifest for subsequent query jobs. The runner
checks the generator fingerprint, all snapshots, tags and schemas. It runs
the 129 standard cases unless `--query-ids` restricts the selection. See
[scale validation](local-analytics.md#run-the-s-profile).

For `analytics-s`, the example shows the defaults. After one warm-up, a case
with an initial median below five seconds gets five measured runs in total.
Use `--short-query-seconds 0` for fixed counts. Read `results/case-medians.csv`
and the per-run [timing breakdown](local-analytics.md#adaptive-repetitions-and-timing)
in `results/diagnostics.csv`. Refresh the runtime images when upgrading the
runner so the driver includes the task timestamp counters. Spark SQL adaptive
query execution and Iceberg vectorization remain disabled. The MAP-only
settings below apply to `--size smoke` and `--size full`.

## Input and measurement contract

`config/workloads/ocsf-200g-select.properties` targets **200 GiB of committed MAP
Parquet data**, within 5% tolerance, rather than uncompressed logical bytes. The
schema, public executable mix, template-based field presence and requested 5%
PowerShell stress are inherited from the local query workload. No Variant table
is created. Full and smoke tables have distinct names and fingerprints. Matching
input is reused; incomplete or mismatching input is never silently overwritten.

Generation tags `benchmark_input`. One OSS sort preparation orders data by
`eventtype, cid, sid` within existing hour/customer/event bucket partitions, with
a 512 MiB output target, and tags `select_sorted`. Both engines read that same
explicit snapshot. Original input files remain retained by the baseline snapshot;
sorted files therefore require additional storage. Preparation checks metadata row
counts and procedure failure counts; an extra full-table compaction validation
scan is not performed.

The driver uses 5 cores, 15 GiB heap and 3 GiB overhead. The full runner
defaults to 14 executors, which exceeds the five-node C4 allocation at 38 GiB
per executor. Use ten on that cluster. Each executor requests and is limited
to **5 Kubernetes CPUs** and advertises
**6 Spark task slots**, matching the prior oversubscription experiment. Each
Comet executor reserves 6 GiB for its JVM and 4 GiB for overhead. The remaining
memory goes to the off-heap pool.

| Executor budget | Engine | JVM heap | Off-heap pool | Overhead |
|---|---|---:|---:|---:|
| 38 GiB (default) | OSS | 32 GiB | 0 GiB | 6 GiB |
| 38 GiB (default) | Comet | 6 GiB | 28 GiB | 4 GiB |
| 36 GiB | OSS | 30 GiB | 0 GiB | 6 GiB |
| 36 GiB | Comet | 6 GiB | 26 GiB | 4 GiB |

The smoke uses one executor, with the same per-pod allocations. Record
actual node allocatable resources and pod placement before interpreting results.

All **15 SQL workloads** in [the registry](../sql/select/README.md) run MAP-only.
Q06 samples candidate keys/values from 64 rows, then counts both predicates on the
full event scope. Common/less-common labels compare only that selected pair; no
shredding is claimed. Both match counts are asserted in one combined query.
Q07 canonicalizes MAP key order for stable cross-engine fingerprints.
Q09/Q10 share a selective activity/severity predicate chosen by an untimed
narrow-column aggregation (target 0.5%; actual selectivity is recorded). Q09
returns only a count; Q10 consumes complete MAP payloads for matching rows, including
key-order canonicalization and result-sink cost. These target reader optimizations;
SQL/plan markers alone do not prove late materialization. Reader support and
pruning/decoded-row metrics must be checked before interpreting results.
The saved `query-suite.json` and `summary.json` include query/feature descriptions.
Q15 adds a verified-absent event-ID lookup with complete MAP projection and an
asserted empty result. `zero-match-selection.json` records its untimed absence
check and conservative file-bound overlap; see the
[zero-match contract](../sql/select/README.md#zero-match-payload-materialization).
The regex compatibility fixtures remain enabled. The suite now uses consecutive IDs; create a fresh OSS reference for comparisons.

By default each MAP query gets **one warm-up and two measured repetitions**, with no explicit
DataFrame cache. Repetition warms execution/JIT and available caches; GCS reads
are not thereby guaranteed to become local cache hits. SQL/parameters are reused
exactly for Comet, and repeated/cross-engine output hashes must match. These are
probabilistic correctness checks, not exhaustive row-by-row certification.

The timer includes query planning/execution and bounded distributed result
consumption, and excludes preparation, startup, report upload and collection.
Lightweight task CPU/run/GC, shuffle, spill and I/O counters remain enabled.
Saved plans plus event-log analysis distinguish actual native operators from
flags or fallback. No profiler, wall/thread sampling or detailed node collector
is enabled.

GKE reserves node memory: the observed 16-vCPU C4 node exposes about 112.7 GiB
allocatable RAM, so three 38 GiB executors do not fit. Use `--executor-budget 36`
only when explicitly selected for the experiment.
Alternatively retain 38 GiB executors and change the node footprint.
`--executors 10 --phase prepare` can generate input on five nodes with the
38 GiB budget; preparation concurrency is independent of measured queries.
The runner waits for every requested executor before timed actions, and fails
rather than silently measuring a smaller partially scheduled cluster.

The apply wrapper rejects delete/recreate plans during normal changes. The cluster
keeps Terraform deletion protection enabled by default. To stop compute, first
review/apply a plan with `allow_cluster_deletion=true` using `--arm-teardown`, then
review the targeted destroy plan and apply it with `--teardown`. Neither path
permits deleting the retained GCS bucket, catalog disk or image repository.

Full preparation jobs reserve three Spark CPUs per task (two concurrent tasks
per six-slot executor), after a six-task sort exhausted JVM heap with the wide
MAP schema. Query jobs retain six concurrent tasks per executor. Preparation
is outside query timings and reuses the compatible generated baseline on retry.

## Retain only the sorted query input

On explicit request to discard generation/compaction history, submit the destructive
maintenance phase with the expected current sorted snapshot:

```bash
python3 scripts/benchmarks/gke-map-select.py submit --connection infrastructure/gke/local/connection.json \
  --size full --phase retain-sorted --engine oss --executors 1 \
  --expected-snapshot SORTED_SNAPSHOT_ID --drop-smoke
python3 scripts/benchmarks/gke-map-select.py watch --connection infrastructure/gke/local/connection.json
```

This explicit phase enables GC for the dedicated fixture after checking its table
locations do not overlap and that no unexpected tables are present. Generator
tables normally disable GC to protect reusable baselines. It removes
`benchmark_input`, expires all older snapshots using Iceberg file
cleanup, and optionally purges the dedicated 1 GiB GKE smoke table. It rejects
unexpected tags/branches or a changed sorted snapshot before deleting anything.
It checks the retained file list, row/byte counts and snapshot, then verifies each
file exists with its expected length. Before/after inventories remain in the job
report. This checks retention, not full row-by-row data correctness.

The sorted table remains usable with `--phase queries`; generation/compaction
preparation against that table will fail because the original baseline is gone.
Keep the catalog disk and remaining Iceberg metadata. If compute is already
stopped, temporarily restore one worker for maintenance, then tear compute down
again. GCS soft-deleted objects remain billed until the bucket's retention period
expires; removing live Iceberg files does not override that policy.

Snapshot expiration may leave unreferenced objects (including failed-write
outputs). For sorted-only cleanup, audit the live Parquet inventory against the
retained snapshot file list after expiration. Remove only an explicit reviewed
list of unreferenced files within that table's data prefix, with no active writers;
never delete by a warehouse-wide wildcard. Verify the retained file inventory
again after removal. Keep this deletion inventory with the maintenance report.

Q11 is the [rare PowerShell hunt](../sql/select/README.md#rare-powershell-hunt-and-regex-contract).
All regex fixtures are RE2/J-validated, while actual SQL regex backend coverage
remains engine/version dependent. No threat strings are injected into retained data.

Re-run the `images` staging command after changing runner code or SQL/regex
assets. Submission rejects cached runtime assets that differ from this checkout,
so a stale image payload cannot silently run the previous query suite.

The suite also includes **Q12** (five-minute `NOT EXISTS` anti-join), **Q13**
(lateral MAP/VARIANT key expansion), and **Q14** (three-way process/DNS/network
join after per-identity aggregation). See [query semantics](../sql/select/README.md#anti-join-attribute-expansion-and-multiway-join)
for time boundaries, NULL handling, expansion cost and PID-reuse limitations.

## Two-node C4N query comparison

The stack supports `machine_type`, `node_count`, `kubernetes_version` and
`release_channel` overrides. The five-executor comparison uses **two
`c4n-highmem-16-lssd` workers** (124 GiB memory and two local SSDs each), five
executors with five requested/limited CPUs and six task slots, and one five-CPU
driver. Executor memory budgets are 38 GiB and the driver budget is 18 GiB.
Check actual GKE allocatable memory before submission: one node must fit three
executors, while the other fits two executors and the driver. Executor topology
spread keeps placement balanced. The driver shares the catalog node, leaving the
other node available for three executors despite system CPU requests. The catalog
requests 100 millicores without a CPU limit, keeping the five-CPU Spark allocations
schedulable on these nodes. Plans and
mocked tests must be reviewed before apply.

After provisioning and staging the runtime, run only queries against the retained
sorted table (do not regenerate it):

```bash
python3 scripts/benchmarks/gke-map-select.py submit --connection infrastructure/gke/local/connection.json \
  --size full --phase queries --engine oss --executors 5
python3 scripts/benchmarks/gke-map-select.py watch --connection infrastructure/gke/local/connection.json --io-counters
# Wait until the next UTC minute after collection, then use the OSS results directory.
python3 scripts/benchmarks/gke-map-select.py submit --connection infrastructure/gke/local/connection.json \
  --size full --phase queries --engine comet --executors 5 --reference build/gke-select/OSS_RUN/results
python3 scripts/benchmarks/gke-map-select.py watch --connection infrastructure/gke/local/connection.json --io-counters
```

For a standalone zero-match payload test, add `--query-ids Q15` to the OSS
submission. This creates a fresh reference containing only Q15, with an untimed
narrow event-ID calibration and no unrelated query selection scans. Use that
result directory with `--query-ids Q15 --reference ...` for Comet and the Trino
adapter. The reference keeps the complete current query registry but validates
only the selected query; it cannot substitute for a successful full-suite run.

Comet explicitly sets `spark.comet.expression.RLike.enabled=true` and
`spark.comet.expression.RLike.allowIncompatible=true` for native Rust regex.
Fixture/result comparisons remain enabled because opting in accepts potential
Java/Rust semantic differences. Outside timing, regex queries inspect native
expression protobuf field types and save `*-native-regex.json`; missing native
RLIKE or a JVM scalar-UDF path fails the coverage check. No credential-bearing
operator protobufs are dumped. Executed scan metrics provide separate execution
coverage; flags and plan markers alone remain insufficient evidence.
The optional `--phase regex-probe --engine comet --executors 1` preflight writes
tiny Parquet fixtures under its own results prefix before evaluating all patterns.
This prevents Catalyst from folding literal matches away. It does not modify the
benchmark table; collect it with `watch` before submitting the full suite.

For requested CPU-versus-I/O diagnosis, apply `infrastructure/gke/node-exporter.yaml`
and pass `--io-counters` to `watch`. This opts into read-only CPU, CFS throttling,
network, disk and pressure counters every ten seconds, alongside task/event
metrics. There are no profilers, thread/stack samples, eBPF probes or NVMe latency
probes. Repeated collection refuses to overwrite an existing utilization summary.

`scripts/monitoring/collect-gcp-io.py` reads existing GCS server byte/request metrics
for each isolated engine window. GCS uses 60-second periods with ingestion delay;
keep engine windows disjoint and collect after metrics arrive. Output distinguishes
fully contained periods from overlapping boundary periods, and preserves response
codes including bytes from cancelled range reads. It counts object response bytes,
including metadata/JAR/report reads, rather than claiming pure Parquet payload bytes.
Spark/Comet task input counters are also retained per query but their accounting
differs. Node receive bytes include shuffle traffic and must not be relabelled
as Parquet bytes. Low CPU alone does not establish a storage bottleneck, and Linux
I/O wait does not measure time blocked on GCS sockets. Missing latency/counters
must be labelled unavailable. Retain the sorted table and remove compute after both
engines' results and metrics are collected.

In the two-node 16-vCPU layout, executor CPU capacity is **25 vCPUs** (five
limits of five), while total worker capacity is 32 vCPUs. Normalize executor
utilization and CFS throttling against the executor limits; 78.1% node CPU can
already mean that all executor CPU is busy. Free node cores do not establish
that the executors are waiting for Parquet I/O.

## ARM Q06 task-slot sweep

The recorded C4A sweep below used larger nodes than the Intel run and is a
historical configuration, not the default for future comparisons. Future runs
must match node count, vCPUs per node and executor CPU limits; do not increase
node CPU counts to match networking. Report physical cores/SMT and any networking
differences separately.

The historical test kept five executor CPU limits of five, the 38 GiB
engine-specific memory budgets and the existing sorted snapshot. It used
`c4a-standard-32-lssd`, two workers and `network_tier="TIER_1"` in an ignored
Terraform variables file. This shape has six local SSDs and 32 physical ARM cores
per node. Spark CPU quotas remain independent of task slots and node core count.

Stage current runtime assets, then submit sequentially for each engine and slot
count (6, 8, 10), collecting each application before submitting the next:

```bash
python3 scripts/benchmarks/gke-map-select.py submit --connection infrastructure/gke/local/connection.json \
  --size full --phase queries --engine comet --executors 5 --task-slots 8 \
  --query-ids Q06 --warmups 0 --repetitions 1 --reference build/gke-select/OSS_RUN/results
python3 scripts/benchmarks/gke-map-select.py watch --connection infrastructure/gke/local/connection.json --io-counters
```

The reference supplies the exact SQL, selected keys and expected fingerprint;
Q06-only mode skips unrelated regex fixtures and parameter-selection scans.
Record the lack of warm-up and the single sample per setting. Verify actual
ARM64 execution and the requested network tier from live nodes, retain all results, then
remove compute using the same Terraform variables file as provisioning.

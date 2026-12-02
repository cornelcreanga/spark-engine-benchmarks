# GKE Standard MAP query benchmark

This path runs **OSS Apache Spark on Kubernetes**, with a second image adding
Apache DataFusion Comet. It does not use Dataproc or Google's managed Spark
runtime. Spark 4.1.4 and Iceberg 1.12.0 are matched; Comet is 1.2.0.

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
concurrent active driver pods. Use `--size full --phase prepare --engine oss` to
generate/sort the full input, then `--size full --phase queries` separately for
OSS and Comet. Collect each run before submitting the next.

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

The shared resource budget is one driver (5 cores, 15 GiB heap + 3 GiB overhead)
and 14 executors. Each executor requests/limits **5 Kubernetes CPUs** and advertises
**6 Spark task slots**, matching the prior oversubscription experiment. OSS uses
32 GiB heap + 6 GiB overhead; Comet uses 4 GiB heap + 30 GiB native off-heap + 4 GiB
overhead. The smoke uses one executor, with the same per-pod allocations. Record
actual node allocatable resources and pod placement before interpreting results.

All 13 SQL templates in [the registry](../sql/select/README.md) run MAP-only.
Q09/Q10 sample candidate names/values from 64 rows, then count both predicates
on the full event scope. Common/less-common labels compare only the selected pair,
not every possible MAP key; no shredding is claimed. Their selected match counts are asserted. Q11 canonicalizes MAP key order
for stable cross-engine fingerprints, so its time includes that expression and
the distributed output sink. The regex compatibility fixtures remain enabled.

Each query gets **one warm-up and two measured repetitions**, with no explicit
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
allocatable RAM, so three 38 GiB executors do not fit. `--executor-budget 36`
selects OSS 30 GiB heap + 6 GiB overhead and Comet 4 GiB heap + 28 GiB off-heap +
4 GiB overhead. Use that preset only when explicitly selected for the experiment.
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

For the initial five-node comparison preserving the 38 GiB budget, pass
`--executors 10` to **both** OSS and Comet query submissions, as well as preparation.
The adapter rejects a 14-executor/38 GiB request on five C4 16-vCPU nodes before
submitting pods. The separate 14-executor layout requires one of the explicit
memory/node changes above. Preparation uses the same reusable input regardless
of the later query allocation.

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

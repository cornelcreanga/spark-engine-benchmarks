# Spark engine benchmarks

Java/Gradle framework for benchmarking Spark Docker images, supporting sorted and bin-pack Iceberg compaction. The baseline uses Spark 4.0.2, Scala 2.13, Java 17 bytecode, and Iceberg 1.12.0. Custom engines add dependencies, native libraries, Spark configuration, and optional Kubernetes packages.

## Components

| Component | Responsibility |
| --- | --- |
| `core` | Configuration inheritance, validation, SQL quoting, JSON |
| `dataset-generator` | Deterministic executor-side event generation and physical-size calibration |
| `benchmarks` | Compaction, snapshot restoration, content checks, task counters |
| `spark-images` | Gradle entry point for Spark image building |
| `infrastructure` | Gradle entry point for namespace, RBAC, in-cluster catalog, Spark Operator |
| `runner` | Image builds, manifests, packages, engine execution, failure recovery |
| `results` | Structured result emission; aggregation in `scripts/summarize.py` |
| `jobs` | Application JAR; Spark and Iceberg libraries come from the image |

## Build and quick start

Prerequisites: Java 17 or 21, Docker (to build engine images), kubectl and Helm 3 for a Kubernetes
cluster, or the AWS CLI for EMR, and network access for Gradle, Maven, Helm, and container
downloads. Run commands from this directory. The wrapper uses Gradle 8.14.6 with a distribution
checksum.

```bash
./gradlew build verify
```

Every deployment profile inherits the workload contract in `config/base.properties` (dataset,
compaction options, default resources) and adds storage, catalog, and cluster settings: the
Kubernetes profiles in `config/k8s/` (see [Kubernetes clusters](#kubernetes-clusters-eks-gke-others))
or the EMR profiles in `config/emr/` (see [EMR on EC2](#emr-on-ec2)). Put site values (context,
registry, buckets, identities, endpoints) in a gitignored overlay under `config/local/`:

```properties
# config/local/my-cluster.properties
config.parent=../k8s/eks.properties
# Optional small input: config.includes=../smoke.properties
k8s.context=arn:aws:eks:us-east-1:111122223333:cluster/bench
image.registry=111122223333.dkr.ecr.us-east-1.amazonaws.com/
catalog.warehouse=s3://my-bench-bucket/warehouse
spark.executor.instances=12
spark.executor.cores=5
```

```bash
scripts/bench plan config/local/my-cluster.properties
scripts/bench provision config/local/my-cluster.properties
scripts/bench image config/local/my-cluster.properties config/engines/oss.properties
scripts/bench generate config/local/my-cluster.properties
scripts/bench run config/local/my-cluster.properties config/engines/oss.properties
python3 scripts/summarize.py
```

`plan` validates configuration and renders Kubernetes JSON under `build/plan` and
`build/infrastructure`. `provision` applies the namespace, RBAC, the in-cluster catalog when
configured, and the pinned Kubeflow Spark Operator chart. `config/smoke.properties` (64 MiB of
input, about 1 MiB files, 4 buckets, small pods) and `config/binpack.properties` are overlays to
include from a deployment profile. Retained compaction output accumulates in object storage across
runs; expire old snapshots after preserving results.

Equivalent component tasks:

```bash
./gradlew :spark-images:buildImage -Pconfig=config/local/my-cluster.properties -Pengine=config/engines/oss.properties
./gradlew :infrastructure:provision -Pconfig=config/local/my-cluster.properties
```

## Dataset contract

Every profile generates one wide table from
[pinned OCSF 1.9.0 definitions](https://schema.ocsf.io/1.9.0/)
(`bench.events.machine_events_ocsf_public` by default) as calibrated process sessions
(see [Calibrated sessions](#calibrated-sessions)). The row builder supports all 86
concrete published classes, including deprecated and OS extension classes, and their
activity enumerations (616 class/activity combinations); the calibration profile
decides which classes and activities a session emits.

The stored schema has 200 promoted OCSF scalar columns, five benchmark columns
(`eventid`, `eventtime`, `cid`, `sid`, `eventtype`), and the `attributes`
`MAP<STRING,STRING>` column: 206 columns total. `eventtype` contains the canonical
OCSF class name; `class_uid`, `activity_id`, `category_uid`, and `type_uid` contain
OCSF identifiers, with `type_uid = class_uid * 100 + activity_id`. Existing UUID
strings, one-hour timestamps, and customer bucket skew are retained. Partitioning is
`hours(eventtime), bucket(N, cid), bucket(N, eventtype)`: the classes hash into N
buckets (16 by default) instead of one partition per class, giving N x N partitions.

“Most common” means the number of concrete class definitions containing a scalar
path, not measured production traffic. Ties prefer shallower paths, then sort by
path name. [config/ocsf-top-fields.csv](config/ocsf-top-fields.csv) records each
selected path, SQL column, type, and class coverage. Dots in promoted paths become
`__` (for example, `metadata.version` becomes `metadata__version`). Numeric OCSF
integer/long/timestamp fields use Spark LONG, floats use DOUBLE, booleans use
BOOLEAN, and textual logical types use STRING. The helper `eventtime` remains a
Spark TIMESTAMP for hour partitioning.

Other populated fields use their original OCSF dotted paths as map keys. Scalars
are represented as strings; arrays and remaining objects are JSON values. Objects
are flattened through three object levels; recursive/deeper objects remain in
the map and are generated with bounded JSON nesting. These are synthetic,
OCSF-derived benchmark rows in a flattened layout, rather than native nested
OCSF JSON documents. Required paths are populated when their parent exists;
optional and recommended fields are sparse, controlled by
`dataset.ocsf.optionalFieldProbability` (0.15) and
`dataset.ocsf.recommendedFieldProbability` (0.8). Schema-backed enum IDs/captions,
UUIDs, addresses, hostnames, paths, schema version, profiles, and extension
metadata fill fields the session does not set. The Parquet byte target controls size.

The selected schema, the pinned catalogue digest, every `dataset.*` setting, and the
embedded calibration profile are included in the input fingerprint. After changing the input
contract, choose a fresh `catalog.table`; existing input is never silently overwritten.

Customer and system IDs are canonical 36-character UUID strings in Java and `STRING`
columns in Spark/Iceberg (`VARCHAR` in Trino). System UUIDs are derived
deterministically from the customer UUID and system ordinal, so repeated events from
the same machine retain the same ID. Customers are selected using Iceberg's actual
string bucket hash over the stored UUID text. Default bucket weights rise linearly
from 1 to `dataset.bucketSkew` (3); an explicit positive `dataset.bucketWeights`
list overrides them. The driver holds only customer lookup metadata; sessions are
generated on executors.

`EventTable.schema` (backed by `OcsfCatalog`) defines both the Spark row layout and
the generated Iceberg DDL, so they cannot drift independently.

The official compiled schema, normalized catalogue, Apache license, source URL,
and checksums are bundled under `dataset-generator/src/main/resources/ocsf/`.
Generation does not call external schema services. `scripts/sync-ocsf-schema.py`
rebuilds the pinned resources and field list from the official API.
`verifyOcsf` tests all 616 class/activity combinations, field placement, Spark
encoding, enum classification, determinism, and input fingerprints.
`verifyOcsfTable` writes/reuses the real wide Iceberg table, checking the session
count, linkage, and the map round trip.

Input size means committed Parquet bytes, excluding metadata. A first, smaller batch (`dataset.calibrationRows` sessions) measures physical bytes using Iceberg's files metadata table; later batches adjust session counts until within `dataset.sizeTolerance`. `dataset.sessions` fixes the session count instead of the byte target. Each batch records the session indices generated so far in its snapshot summary (`benchmark.generated-indices`), so `dataset.resume=true` can continue an interrupted, untagged table with the same input fingerprint. Iceberg rolls files at the configured target. File sizes remain approximate, especially at partition/batch tails. Generation logs actual partition sizes. More buckets produce smaller partitions, and compaction cannot merge across partitions. Per-file overhead may make tiny datasets with many partitions impossible within tolerance; generation fails instead of marking them successful.

The baseline tag is created only after successful size validation. Existing tables are never overwritten automatically. After failed generation, resume it, use another table name, or explicitly remove the old table before retrying.

### Calibrated sessions

`dataset.calibration` names the calibration profile (required; `config/base.properties` uses the
public one in `config/calibration/public-profile.json`, built from LANL 2015 and DARPA OpTC
aggregates by `scripts/build-public-profile.py`). Each session index is one process on one
machine: its launch, its exit if the process
ends within the hour, and the DNS, network, file, module, and other events it causes, linked
through `actor.process` (in Process Activity, `actor.process` is the parent). The profile supplies
per-platform event mixes, platform mix, per-machine activity skew (lognormal), process name
concentration (measured top names plus a fitted power-law tail), command-line repetition and
length, lifetimes, parent fan-out, DNS, port, destination, file-extension, and logon-type
distributions. Mixes and rates come from the profile; other OCSF fields are filled sparsely as
described above. Column promotion follows the profile: every field a session sets
(process, parent, command line, OS, DNS, network, file, module, and logon fields) becomes one of
the 200 promoted columns, and the remaining slots go to the paths most often populated under the
profile's class mix. The table still has 206 columns and the same partitioning.

A private profile can be kept outside the repository, under the gitignored `calibration/` and
`config/local/` directories, and selected with `dataset.calibration` in a configuration there.
Parent fan-out and per-machine vocabularies only match a profile at realistic density, so scale
`dataset.customers` and `dataset.systemsPerCustomer` with the byte target. The profile is embedded in
`job.properties` when the configuration is loaded, and results record only its SHA-256.
`verifyCalibrated` checks session structure, linkage, determinism, and mixes against a synthetic
profile in `dataset-generator/src/test/resources/calibration/`.

## Compaction and repeatability

Defaults preserve the requested 512 MiB target, 3 minimum input files, 10 GiB file-group limit, 100 concurrent rewrites, partial progress enabled, and at most 10 partial commits. The rewrite strategy is explicitly `sort` with `eventtype ASC, cid ASC, sid ASC`, since each partition holds several classes per eventtype bucket.

Generation creates the `benchmark_input` tag. The OSS control image runs a separate restoration job before and after every engine repetition. The compaction job restores on entry. For runner-managed successful runs it retains the compacted snapshot until both independent validators finish; the runner restores in `finally`. Failed jobs and standalone compaction jobs attempt their own restoration. Restoration uses `set_current_snapshot`. The baseline tag, `gc.enabled=false`, and absence of snapshot expiration/orphan cleanup retain the original input files.

The measured interval covers the rewrite procedure and commits. It excludes scheduling, Spark startup, snapshot restoration, checksum queries, and metadata queries. Content checks compare row count and two order-independent hash sums covering every column, with canonical map ordering. These are probabilistic fingerprints, not exhaustive row comparisons. Failed groups reported by partial progress fail the run.

Every successful compaction is checked before restoration, outside the timed interval:

1. **OSS Spark** reads every column from the compacted table and the retained baseline snapshot. Row count and two order-independent hash sums must match, with canonical map ordering.
2. **Iceberg statistics** are recomputed from readable files: each file's record count and every top-level primitive column's value count, null count, lower bound, and upper bound must agree with stored Iceberg metrics. Input tables request full metrics (`write.metadata.metrics.default=full`), so truncated or missing bounds fail validation. File sizes must be positive. Map contents participate in the data fingerprint; map leaf bounds are not compared.
3. **Trino** independently scans every column of both snapshots and compares its row count and aggregate checksum. Its `SHOW STATS` table row count must also agree with its scan. Trino checks its own baseline-versus-output checksum, rather than assuming Spark and Trino hash functions share a binary representation.

When validation is enabled, both configured validators must finish successfully before a repetition is reported as verified. A validation or restoration failure fails the repetition and aborts the suite. `verification.json` records that final verdict; the CSV summarizer excludes deferred output without a verdict from successful timings. This is relaxed hash-based equality, not an exhaustive multiset comparison. Validation scans can be expensive and deliberately do not count toward compaction throughput.

The OSS Spark validator runs when validation is enabled; Trino is disabled by default. To add it, set `validation.trino.enabled=true`, `validation.trino.pod`, `validation.trino.server`, and `validation.trino.catalog` to an existing pod containing the CLI and a configured Iceberg connector. Its CLI uses `validation.trino.cliHeap` and `validation.trino.cliJar`. Provisioning does not create validator services.

Manual validation of the currently selected snapshot, without restoring it:

```bash
scripts/bench validate config/local/my-cluster.properties
scripts/bench validate-trino config/local/my-cluster.properties
```

Failed/timed-out applications are stopped before external restoration. If the runner cannot verify that writers stopped, it refuses to restore concurrently. Stop that application and recover with:

```bash
scripts/bench reset config/local/my-cluster.properties
```

The suite aborts after a failed run and attempted restoration. A local file lock prevents concurrent runners targeting the same context/namespace/table. Use one runner with no other writers or maintenance jobs; this is not a distributed lock. SparkApplications, ConfigMaps, snapshots, and output files remain for inspection. Cleanup is manual after preserving results.

Input files and snapshots are identical across repetitions. Cache state is uncontrolled: the framework does not clear JVM, OS, filesystem, or object-store caches. Engine order follows the command line. Control caches externally for cold-cache experiments.

## Bin-pack compaction and optional validation

```properties
# config/local/my-cluster-binpack.properties
config.parent=my-cluster.properties
config.includes=../binpack.properties
```

This runs one iteration per engine against the same baseline as sorted compaction,
using Iceberg's `binpack` strategy without a sort order. The profile sets
`validation.enabled=false`: it skips before/after fingerprint scans, independent
OSS validation, and Trino validation. It retains lightweight file metadata,
benchmark/job failure checks, and baseline restoration before and after each run.
Results distinguish execution success from validation: `validationStatus=skipped`,
`validatorsPassed=null`. The CSV records the strategy and validation status.

The `oss-binpack`, `comet-binpack`, and `gluten-binpack` engine definitions select the
strategy per engine instead. The standard sorted profiles keep validation enabled by
default. In a configuration file,
`benchmark.compactionStrategy` accepts `sort` (default) or `binpack`, and
`validation.enabled` accepts `true` (default) or `false`.

## DataFusion Comet

`config/engines/comet.properties` pins Comet 1.1.0 for Spark 4.0 / Scala 2.13,
with Iceberg runtime and AWS bundle 1.11.0. It enables the Comet plugin, native
Iceberg scans, shuffle, and experimental Iceberg native Parquet writes. Both
`spark.comet.write.iceberg.splitOperator.enabled` and
`spark.comet.iceberg.write.enabled` are enabled. Iceberg extensions stay enabled.
With the default resources it keeps OSS's 12 GiB executor budget as 2 GiB heap,
6 GiB off-heap, and 4 GiB overhead; size heap, off-heap, and overhead for the cluster
(see `docs/emr-compaction-findings.md` for measured native memory needs).

```bash
scripts/bench image config/local/my-cluster.properties config/engines/comet.properties
scripts/bench run config/local/my-cluster.properties config/engines/oss.properties config/engines/comet.properties
```

Both engines run once against the same table and `benchmark_input` tag. The
generator creates the baseline on the first invocation and reuses it when schema
and generator settings match. The OSS 1.12.0 control image
prepares, validates, and restores the baseline; the Comet benchmark uses Iceberg
1.11.0. Both OSS Spark and Trino independently validate output before restoration.

The old binary `cid` partition source caused Comet 1.1.0 to fall back to JVM scans;
string IDs remove that type restriction. Native writes still depend on Comet's
eligibility checks: inspect plans for `CometIcebergNativeScan`, `CometIcebergWrite`,
and `IcebergCommit`, and output Parquet footers for the `(Comet)` writer marker.
Metadata-table queries may fall back. Comparing OSS 1.12.0 with Comet/Iceberg 1.11.0
also includes an Iceberg-version difference and does not isolate Comet alone.

References: [Comet 1.1 installation](https://datafusion.apache.org/comet/user-guide/1.1/installation.html),
[Iceberg integration](https://datafusion.apache.org/comet/user-guide/1.1/iceberg.html),
[native writes](https://datafusion.apache.org/comet/user-guide/1.1/iceberg-writes.html),
[memory tuning](https://datafusion.apache.org/comet/user-guide/1.1/tuning/memory.html).

## EMR on EC2

`emr/` is a separate variant for an already-provisioned EMR on EC2 cluster with S3 storage and an existing Polaris catalog and namespace. The Kubernetes benchmark is unchanged. `emr-jobs` compiles the shared job sources against EMR 7.14's Spark 3.5.8 / Scala 2.12 (no current EMR release ships Spark 4). `emr-runner` runs on your workstation and submits each job as an EMR step through the AWS CLI.

```bash
./gradlew :emr-jobs:engineJars           # Iceberg/Comet jars into emr/jobs/build/engine-jars
scripts/bench-emr plan config/emr/smoke.properties config/emr/engines/oss.properties config/emr/engines/comet.properties
scripts/bench-emr generate config/emr/smoke.properties
scripts/bench-emr run config/emr/smoke.properties config/emr/engines/oss.properties config/emr/engines/comet.properties
python3 scripts/summarize.py build/emr-results
```

Set `emr.clusterId`, `emr.region`, `emr.s3Prefix`, `catalog.uri` (`https://HOST/api/catalog`), `catalog.warehouse` (the Polaris catalog name), and `polaris.credentialUri` in `config/emr/emr.properties`. The credential object holds `client_id:client_secret`; the driver reads it from S3 at startup and sets it as session configuration, so it never appears in step arguments. S3 data access uses the cluster's instance profile. The Polaris principal needs table create/write, property, and snapshot/ref management privileges on the namespace (generation creates a tag; restoration uses `set_current_snapshot`).

Each step is a `command-runner.jar` bash script that copies the jobs jar and engine jars from `emr.s3Prefix`, then execs `spark-submit --deploy-mode client` on the primary node. Engine jars are prepended to EMR's driver/executor `extraClassPath` (required by Comet's shuffle manager) instead of replacing it. Each engine ships its own Iceberg runtime (OSS 1.12.0, Comet 1.11.0). The runner refuses clusters that enable EMR's bundled Iceberg (`iceberg-defaults`). Dynamic allocation and AQE are disabled and executor sizes are explicit, overriding EMR's defaults; the EMR profile generates 200 GiB of input and requests twelve 5-core, 19 GiB executors (228 GiB, 60 cores; Comet and Gluten split each into 5 GiB heap and 11 GiB off-heap) plus a 15 GiB client-mode driver on the primary node, which must fit the cluster's YARN containers and primary node. Client mode makes `cancel-steps` stop the application, so a terminal step proves the driver exited before restoration.

The driver copies its stdout to `<run>/driver-stdout.log` under `emr.s3Prefix`, so results do not wait for EMR log delivery. Artifacts mirror the Kubernetes runner (`job.properties`, `step.sh`, `status.json`, `driver.log`, `results.jsonl`, `verification.json`) under `build/emr-results`, plus `cluster.json` with the release label. Trino validation is disabled; the OSS Spark and Iceberg-statistics validators run. "OSS" here means EMR's Spark runtime, so EMR results are not comparable with the local Spark 4 results.

## Gluten + Velox

`config/engines/gluten.properties` (and `gluten-binpack.properties`) runs Apache Gluten 1.7.0
with the Velox backend on Spark 4.0.2, with Iceberg 1.10.0, the version Gluten is built against.
Gluten publishes its bundle only as a linux/amd64 Apache release tarball, so fetch it first:

```bash
./gradlew glutenJars40                  # build/engine-jars/gluten-spark4.0 (SHA-512 verified)
scripts/bench image config/local/my-cluster.properties config/engines/gluten.properties
scripts/bench run config/local/my-cluster.properties config/engines/oss.properties \
  config/engines/gluten.properties config/engines/gluten-binpack.properties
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
and `config/emr/engines/gluten.properties` runs it. Gluten's 3.5 bundle is built for Apache Spark
3.5.5, not EMR's Spark fork, and the runner refuses clusters with Graviton instances.

## Kubernetes clusters (EKS, GKE, others)

`config/k8s/k8s.properties` is the generic Kubernetes profile: Spark Operator, engine images pushed
to a registry, Iceberg data in object storage, and an in-cluster Iceberg REST catalog. Cloud
specifics live in an overlay whose parent is that file:

| Overlay | Images | Storage | Pod identity |
|---|---|---|---|
| `config/k8s/eks.properties` | ECR | S3 (`S3FileIO`) | EKS Pod Identity, or IRSA via `k8s.serviceAccount.annotation.eks.amazonaws.com/role-arn` |
| `config/k8s/eks-glue.properties` | ECR | S3, catalog: AWS Glue (Iceberg REST endpoint, SigV4) | as EKS |
| `config/k8s/eks-polaris.properties` | ECR | S3, catalog: existing Polaris (OAuth) | as EKS |
| `config/k8s/gke.properties` | Artifact Registry | Cloud Storage (`GCSFileIO`) | Workload Identity via `k8s.serviceAccount.annotation.iam.gke.io/gcp-service-account` |
| `config/k8s/s3-compatible.properties` | any registry | MinIO, Ceph RGW, ... (`s3.endpoint`, path style) | access keys from the `k8s.credentialsSecret` Secret |

Put real values (context, registry, bucket, identity) in a gitignored overlay under
`config/local/` whose parent is one of these, then use `scripts/bench`:

```bash
scripts/bench provision config/local/my-cluster.properties
scripts/bench image config/local/my-cluster.properties config/engines/oss.properties      # and each engine
scripts/bench generate config/local/my-cluster.properties
scripts/bench run config/local/my-cluster.properties config/engines/oss.properties config/engines/comet.properties
```

With `catalog.service=rest-fixture` (the default here), `provision` deploys Apache's Iceberg REST
catalog image (`apache/iceberg-rest-fixture`, a JdbcCatalog on SQLite) as one pod with a 1 GiB
PVC for its database, a Service at `http://iceberg-rest.<namespace>.svc:8181`, and the same service
account and FileIO settings as Spark (`CATALOG_*` environment variables), so it needs no cloud
catalog service. Table metadata and data files live under `catalog.warehouse` (`s3://` or `gs://`,
matching `storage.backend`). Only drivers call the catalog (table loads and a few commits per
compaction), so it is not on the data path.

External catalogs set `catalog.service=none` and `catalog.uri`; `catalog.property.*` adds REST
client properties (`spark.sql.catalog.<name>.*`):

- **AWS Glue** (`eks-glue.properties`): `https://glue.<region>.amazonaws.com/iceberg`, warehouse =
  the Glue catalog (account) ID, Glue databases as namespaces, and
  `catalog.property.rest.sigv4-enabled=true` with `rest.signing-name=glue`. Requests are signed
  with the pod's AWS credentials, which need Glue catalog/database/table permissions plus S3 on
  the table location; no Lake Formation credential vending is used.
- **Polaris** (`eks-polaris.properties`): with `polaris.credentialSecret`, the driver receives the
  OAuth client credential from that Secret as an environment variable and sets it on the catalog
  at startup, so it never appears in manifests, `job.properties`, or results.

`image.registry` prefixes every `engine.image`; images build for `image.platform` (set it to the
node architecture; Gluten needs `linux/amd64`) and pushed. GCS profiles add
`iceberg-gcp-bundle` to the images. Outputs accumulate in object storage between runs. The
Kubernetes overlays have not yet been run against real clusters, Glue's Iceberg REST endpoint is
untested with the runner's snapshot tagging and restoration, and Comet's native Iceberg scan has
only been exercised on S3.

## Custom engines

Copy `config/engines/custom.example.properties`. It documents extra JAR directories, explicit Maven coordinates, native Dockerfile steps, `spark.conf.*`, image pushing, and optional package installation. Maven coordinates download only the specified JARs; provide their transitive dependencies too. Dockerfile additions run as root before the final `USER 185`. The build context contains `extras/`, Spark defaults, and the job JAR. SQL extension overrides must retain IcebergSparkSessionExtensions.

```bash
scripts/bench image config/local/my-cluster.properties config/engines/my-engine.properties
scripts/bench run config/local/my-cluster.properties config/engines/oss.properties config/engines/my-engine.properties
```

Build the OSS control image even when benchmarking only custom engines; generation/restoration use it. Builds preserve Dockerfiles, contexts, and Docker inspection metadata under `build/images/<engine>`. Use immutable tags/digests and preserve this metadata with results. For externally built images, skip the image command; the image must include `/opt/spark/bench/spark-bench-jobs.jar` plus compatible Spark/Iceberg/AWS runtime libraries.

`benchmark.helm.*` / `benchmark.manifest` install benchmark-specific packages; `engine.helm.*` installs a pinned chart before an engine runs; add its repository alias first if needed. `engine.manifest` applies additional Kubernetes packages. A custom operator must support the emitted SparkApplication API. Configure operators to avoid reconciling the same applications. Operators using another API require an additional submission adapter. Engine dependencies and settings belong in their engine definitions; Comet has a pinned definition above.

When changing Spark versions, align `-PsparkVersion`, `-PscalaBinary`, `spark.version`, `image.base`, `image.sparkLine`, and `image.scalaBinary`. The OSS engine uses Iceberg 1.12.0; Comet uses 1.11.0. `-PcompileSparkVersion` permits an API compatibility check against a locally cached Spark version; the normal build uses the pinned version.

## Existing infrastructure

To reuse an existing operator, catalog, or namespace, skip `provision` and configure the context,
namespace, `catalog.service=none` with `catalog.uri`/`catalog.warehouse`, and the storage settings
(`storage.backend`, `s3.endpoint`/`s3.region` or `gcs.projectId`). The operator must watch the
benchmark namespace, and the `spark-bench` service account needs the RBAC that `provision` would
create. `k8s.credentialsSecret` injects SDK environment credentials into drivers, executors, and
the in-cluster catalog; omit `s3.accessKey`/`s3.secretKey` to use them. Additional Spark settings go
in `spark.conf.*`. Saved effective configs/manifests contain any configured credentials; use
Secrets and pod identity instead.

## Results and validation

Each job saves its effective config, SparkApplication manifest/status, pod metadata with available image IDs, driver logs, and `results.jsonl` under timestamped `build/results` directories. Results include duration, input-byte throughput, file counts/sizes/percentiles, row counts, content fingerprints, restoration status, and Spark task counters: CPU/run/GC time, shuffle, spill, input/output bytes, and maximum per-task peak execution memory. Counters include task attempts; peak execution memory is not process RSS, and native engines may not expose all work through Spark task metrics.

`python3 scripts/summarize.py [RESULTS_DIRECTORY]` writes `build/summary.csv` with pod image IDs and prints sample counts, median/min/max timing, and failures.

`./gradlew build verify` compiles pinned dependencies and runs configuration/manifest and dataset checks. Dataset checks cover all 616 OCSF class/activity combinations, field placement, Spark encoding, 4/16/256 actual Iceberg buckets, skew, UUIDs, one-hour timestamps, and determinism. The real local Spark/Iceberg integration compacts a small OCSF table, validates all rows and statistics, detects a modified promoted column and missing metrics, and restores the baseline.

The Spark/Iceberg integration tests use temporary filesystem warehouses and require
neither Docker services nor an object-store emulator. Kubernetes/operator scheduling
remains a separate smoke run.

Restricted offline fallback:

```bash
python3 scripts/check-offline.py
python3 scripts/test-runner.py
```

The fallback compiles against cached APIs and runs self-tests. It does not replace the pinned Gradle build or live cluster validation. The simulated runner test checks engine sequencing, validation-before-restoration, Trino mismatch failures, and cleanup/restoration on failure; it does not exercise real Kubernetes, S3, or Iceberg SQL.

References: [Iceberg procedures](https://iceberg.apache.org/docs/latest/spark-procedures/), [Spark Operator chart](https://github.com/kubeflow/spark-operator/tree/v2.4.0/charts/spark-operator-chart), [Trino 476 Iceberg](https://github.com/trinodb/trino/blob/476/docs/src/main/sphinx/connector/iceberg.md).

### Wide-schema notes

For the wide OCSF workload, Comet's driver reserves 4 GiB overhead on top of its
heap (a 6 GiB pod with the default 2 GiB driver heap). The earlier 5 GiB limit was OOM-killed while planning/running
the many wide bin-pack rewrites. Executor count, cores, heap, and native memory
budgets remain unchanged. This driver allowance is part of the Comet engine
configuration and recorded with every result.

A stopped suite can skip already completed sample positions with
`benchmark.completedSequences=1,3,4`. Positions refer to the complete engine list,
repetition count, and alternating-order schedule; keep those and the input
baseline unchanged. Retain the original result artifacts separately and combine
only successful samples with matching configuration. A changed engine
configuration requires repeating that engine's affected samples.

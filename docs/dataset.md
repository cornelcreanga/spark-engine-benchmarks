# Dataset contract

The opt-in [analytics-v1 profile](local-analytics.md) fixes a one-hour, 14-class
mix and an ordered list of 200 promoted paths. It uses calibrated process details
with a separate distribution of related events. The local suite derives four
physical representations and join inputs from one tagged MAP snapshot.
The standard calibrated session mix and field ranking below remain the defaults.

The [CDC workload proposal](cdc-benchmark-proposal.md) describes a separate copy
of this OCSF MAP dataset, bucketed by event ID and updated every minute. It is a
full-scale design. The [local Structured Streaming smoke](structured-streaming-cdc.md)
implements a smaller bounded producer and checkpointed MoR/DV sink.

The shared generator creates the source MAP table from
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
strings, one-hour timestamps, and customer bucket skew are retained. The default
`dataset.partitioning=hour-customer-eventtype` uses
`hours(eventtime), bucket(N, cid), bucket(N, eventtype)` with up to N × N
partitions per hour. The analytics profiles set `dataset.partitioning=customer`
for `bucket(N, cid)` alone. In both modes `dataset.buckets` sets N.

“Most common” means the number of concrete class definitions containing a scalar
path, not measured production traffic. Ties prefer shallower paths, then sort by
path name. [config/ocsf-top-fields.csv](../config/ocsf-top-fields.csv) records each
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

### Field-presence modes

The historical default, `dataset.ocsf.fieldPresenceMode=row-random` (also used when
unset), makes optional/recommended presence decisions for each row. It is useful
as a schema-variability stress test, not a measured production field distribution.

The Minikube SELECT workload uses `template-v1`. Lakehouse Benchmarks keeps
the original synthetic producer ID `spark-engine-benchmarks` and template seed
so the same configuration continues to generate the same events after the rename.
The producer has a fixed field-selection template per OCSF class and activity,
seeded by `dataset.seed`. The optional/recommended probabilities above
select the template's fields once, rather than resampling them for every event.
Required fields remain present whenever their parent exists. The same policy
applies recursively to generated objects and arrays of objects.

`dataset.ocsf.templateVariableGroupFraction=0.05` designates approximately 5% of
optional object-prefix groups as variable; each designated group is present with
`dataset.ocsf.templateGroupPresenceProbability=0.8`. Groups use the first two
path components (for example `device.location`), so optional members share a
presence decision. Optional ancestor guards also gate their whole subtree.
These percentages describe seeded group selection, not a guaranteed percentage
of missing fields. Recommended fields have stable template membership. Calibrated
session overrides continue to populate their linked fields regardless of the
background template, including platform-specific values.

This is a synthetic stable-shape model informed by small public mapping examples,
not a reconstruction of measured vendor production distributions. It preserves
the existing flat dotted-key layout and promoted-column selection so the presence
model is the intended dataset change. `./gradlew :dataset-generator:verifyTemplates`
checks fixed nested shapes across all 86 classes, activity-specific selection,
correlated optional groups and retention of the historical mode. Changing modes/settings requires fresh
input tables; existing fingerprints/snapshots are not overwritten.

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
Generation does not call external schema services. `scripts/data/sync-ocsf-schema.py`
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
aggregates by `scripts/data/build-public-profile.py`). Each session index is one process on one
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

Keep private calibration data outside the repository. Set `dataset.calibration`
in an ignored `config/local/` overlay to the path of that file.
Parent fan-out and per-machine vocabularies only match a profile at realistic density, so scale
`dataset.customers` and `dataset.systemsPerCustomer` with the byte target. The profile is embedded in
`job.properties` when the configuration is loaded, and results record only its SHA-256.
`verifyCalibrated` checks session structure, linkage, determinism, and mixes against a synthetic
profile in `dataset-generator/src/test/resources/calibration/`.

## Lake Maintenance

### Compaction and repeatability

Defaults preserve the requested 512 MiB target, 3 minimum input files, 10 GiB file-group limit, 100 concurrent rewrites, partial progress enabled, and at most 10 partial commits. The default sort order is `eventtype ASC, cid ASC, sid ASC`. Customer-only partitioning adds `eventtime ASC` as the fourth sort key. Generation retains a small-file baseline for the subsequent sort rewrite.

Generation creates the `benchmark_input` tag. The control engine resets to
that snapshot before each repetition. On success, the runner keeps the
compacted snapshot selected through any configured validation, then restores
the baseline. Failed or standalone compaction jobs attempt restoration
themselves. If the runner cannot confirm that writers have stopped, it aborts
before attempting a concurrent restore. The normal compaction workflow uses
`set_current_snapshot` and retains the original files.

The measured interval covers the rewrite procedure and commits. It excludes scheduling, Spark startup, snapshot restoration, checksum queries, and metadata queries. Content checks compare row count and two order-independent hash sums covering every column, with canonical map ordering. These are probabilistic fingerprints, not exhaustive row comparisons. Failed groups reported by partial progress fail the run.

## Lake Interop

With `validation.enabled=true`, the runner checks output before restoration,
outside the timed interval. The first two checks run in the control job.
The third is optional on Kubernetes.

1. **The Spark control job** reads every column from the compacted table and the retained baseline snapshot. Row count and two order-independent hash sums must match, with canonical map ordering.
2. **Iceberg statistics** are recomputed from readable files: each file's record count and every top-level primitive column's value count, null count, lower bound, and upper bound must agree with stored Iceberg metrics. Input tables request full metrics (`write.metadata.metrics.default=full`), so truncated or missing bounds fail validation. File sizes must be positive. Map contents participate in the data fingerprint; map leaf bounds are not compared.
3. **Trino** independently scans every column of both snapshots and compares its row count and aggregate checksum. Its `SHOW STATS` table row count must also agree with its scan. Trino checks its own baseline-versus-output checksum, rather than assuming Spark and Trino hash functions share a binary representation.

Every enabled validator must pass for a repetition to be verified. A validation or restoration failure fails the repetition and aborts the suite. `verification.json` records that final verdict; the CSV summarizer excludes deferred output without a verdict from successful timings. This is relaxed hash-based equality, not an exhaustive multiset comparison. Validation scans can be expensive and deliberately do not count toward compaction throughput.

OSS Spark is the usual control engine. Trino is disabled by default. To add it, set `validation.trino.enabled=true`, `validation.trino.pod`, `validation.trino.server`, and `validation.trino.catalog` to an existing pod containing the CLI and a configured Iceberg connector. Its CLI uses `validation.trino.cliHeap` and `validation.trino.cliJar`. Provisioning does not create validator services.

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

Input files and snapshots are identical across repetitions. Cache state is uncontrolled: the framework does not clear JVM, OS, filesystem, or object-store caches. Engine order follows the command line unless `benchmark.alternateOrder=true` reverses it on even repetitions. Control caches externally for cold-cache experiments.

## Bin-pack compaction and optional validation

```properties
# config/local/my-cluster-binpack.properties
config.parent=my-cluster.properties
config.includes=../workloads/binpack.properties
```

This runs one iteration per engine against the same baseline as sorted compaction,
using Iceberg's `binpack` strategy without a sort order. The profile sets
`validation.enabled=false`: it skips before/after fingerprint scans, independent
OSS validation, and Trino validation. It retains lightweight file metadata,
benchmark/job failure checks, and baseline restoration before and after each run.
Results distinguish execution success from validation: `validationStatus=skipped`,
`validatorsPassed=null`. The CSV records the strategy and validation status.

Use `--strategy binpack` with any engine instead of creating strategy-specific
engine profiles. In a configuration file,
`benchmark.compactionStrategy` accepts `sort` (default) or `binpack`, and
`validation.enabled` accepts `true` or `false`. The base profile enables
validation. The generated EKS settings and the 1 GiB and 1 TiB comparison
workloads disable it. Check the resolved configuration for your run.

### Optional PowerShell inline stress mix

The calibrated session generator accepts `dataset.powershell.sessionShare` (default
0; fraction of Windows sessions), `dataset.powershell.inlineShare` (default 0.7),
`dataset.powershell.inlineMedianBytes` (2048) and
`dataset.powershell.inlineP99Bytes` (16384). Sizes require
256 <= median <= P99 <= 24576. Selected processes use deterministic, harmless
inventory-style PowerShell commands, with a lognormal inline length distribution
and short file invocations for the remaining share. Parent process references and
caused events preserve the same process command. These are synthetic workload
parameters, not production estimates; actual all-row shares depend on platform mix
and event fan-out. See [the local workload](minikube.md#measured-executable-mix-and-command-lengths).

### Measured process-command calibration

The local SELECT workload uses `config/calibration/public-process-profile.json`,
with an explicit **5% PowerShell stress override**. The table below describes the
measured source mix before that override.
It keeps the previous event/session calibration and replaces only process-name
selection and conditional command lengths. The added measurements use all unique
`PROCESS CREATE` records in four complete host files from the benign **2019-09-19**
[corrected DARPA OpTC release](https://doi.org/10.57745/UXCWOC).
The sample contains **20,329 process starts and 112 executable basenames**.
It is a lab/emulated workload; host selection is the first four regular members
of that day's archive, not a random enterprise sample. The original release is
[documented here](https://github.com/FiveDirections/OpTC-data).

| Executable | Launches | Launch share | Mean command UTF-8 bytes | P99 bytes |
|---|---:|---:|---:|---:|
| cmd.exe | 6,314 | 31.059% | 69.9 | 177 |
| conhost.exe | 5,813 | 28.595% | 55.0 | 55 |
| ping.exe | 2,498 | 12.288% | 27.0 | 27 |
| schtasks.exe | 696 | 3.424% | 70.9 | 145 |
| reg.exe | 504 | 2.479% | 123.6 | 227 |
| python.exe | 207 | 1.018% | 96.4 | 252 |
| powershell.exe | 1 | 0.0049% | 43.0 | 43 |
| bash / Splunk executables | 0 | 0% | unavailable | unavailable |

The three missing commands remain missing and are excluded from length means.
Empty commands would be included as zero bytes. Deduplication uses host/objectID;
parent command lines and process termination events are not additional launches.
The profile retains complete per-executable length histograms, so the generator
preserves the distribution rather than applying one global average. Names and
lengths are sampled deterministically and converge to these proportions; generated
all-event row shares differ because process sessions have different event fan-out.
Raw command contents are never included in the profile. Synthesized ASCII commands
match sampled byte lengths, with a basename prefix when the synthetic full path
would exceed the sampled length. Missing overrides remain null rather than being
filled with random schema values.

The profile includes public archive member offsets, byte sizes and SHA-256 digests
for reproducibility (Dataverse file ID 713570). HTTP range reads can retrieve those
four gzip members without downloading the entire 124 GB tar archive. After
extracting the listed members into an ignored directory:

```bash
python3 scripts/data/optc/process-command-stats.py build/optc-commands/*.json.gz \
  --output build/optc-commands/process-command-stats.json \
  --base-profile config/calibration/public-profile.json \
  --profile-output build/optc-commands/public-process-profile.json
```

This sample cannot establish a Linux/Windows deployment ratio, a production
PowerShell frequency, or script-body lengths. Do not replace its single short
PowerShell command with script-file corpus averages and call that measured data.
The local workload explicitly overrides PowerShell to **5% of Windows process
sessions**, with 70% larger inline commands (2 KiB median, 16 KiB P99) and 30%
short file invocations. The other 95% keep the measured non-PowerShell relative
weights and conditional command-length histograms. This override takes precedence
for PowerShell; it does not add another 5% on top of the measured PowerShell rate.
These PowerShell parameters are requested stress settings, not source measurements.
Generated all-event shares can differ because of session fan-out.

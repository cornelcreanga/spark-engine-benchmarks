# Dataset contract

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
`validation.enabled` accepts `true` (default) or `false`.

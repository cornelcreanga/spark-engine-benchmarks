# Local Structured Streaming CDC benchmark

This is the executable local smoke for the [CDC design](cdc-benchmark-proposal.md).
It uses **OSS Spark 4.1.4, Iceberg 1.12.0, format v3 and merge-on-read deletion
vectors**. A checkpointed Parquet file stream calls `foreachBatch(MERGE INTO)`.
It does not use Kafka, a database log connector, Minikube or cloud services.

## Run

Run from the repository root with Docker, Java 17+ and Python 3.11+. The launcher
builds the existing job JAR and verifies the Iceberg runtime against Maven's
SHA-512 checksum. The official Spark image is pinned by digest. If it is not
already local, pull the image first:

```bash
docker pull apache/spark@sha256:847f91f8bb2f28d632064dfe632d423020f8fd60b27c7704c0e5bf5b0c6432c7

# Approximately 1 GiB initial Parquet input, four real minute batches.
python3 scripts/benchmarks/local-cdc.py \
  --output build/cdc-local-1 \
  --baseline-bytes 1073741824 --batches 4 --changes 500 \
  --trigger-seconds 60 --fail-batch 1
```

Defaults are five local Spark task threads, **5 CPUs for the whole container**,
8 GiB JVM heap and a 12 GiB container limit. Driver and tasks share one JVM, so
this is not the previous Kubernetes driver/executor allocation. Override
`--cores`, `--heap-gib` and `--container-gib` explicitly if needed. No profiler,
thread/wall sampling or detailed node collector runs. ZSTD is used for Parquet,
exchange and event logs; the CDC target's Parquet level is 3.

The source and physical CDC copy each need space, with additional retained
snapshots, CDC batches and event logs. The launcher checks free space but actual
usage varies with compression. Outputs stay under ignored `build/`; no existing
input/table is deleted. Every campaign needs a fresh output directory. The
disposable Docker container is removed when its process exits; data remains.

For a faster functional check, explicitly select a smaller input and shorter
cadence, for example `--baseline-bytes 134217728 --trigger-seconds 2`. Report it
as accelerated testing, not minute-level steady-state performance. The source
timestamps still advance by logical minutes independently of the wall-clock
publication interval.

## Dataset and real update keys

The existing calibrated OCSF generator supplies the 206-column MAP schema,
template-based field presence and PowerShell distribution. Input generation is
outside the measured apply interval. The local workload is
`config/workloads/ocsf-cdc-local.properties`.

Preparation creates a source table and a separate CDC target in a Hadoop catalog
under the output directory. The target uses **one event-ID bucket** and a 64 MiB
data-file target for the 1 GiB smoke, with declared sort order `cid,eventtype`.
It adds `cdc_version` and `cdc_updated_at`, tags `cdc_baseline`, and verifies
baseline IDs are unique/non-null. This does not repartition or mutate the
retained cloud SELECT table. The full proposal's **40 buckets / 512 MiB files**
remain a separate large-data deployment design.

Before timing, preparation samples a deterministic bounded pool of actual
baseline rows and writes their IDs/customer/class to `key-index/`. Update/delete
keys come from this pool and previously inserted rows. Insert after-images come
from disjoint OCSF generator session-index ranges, not random keys that might
accidentally match nothing. Source payloads, key selection and reference state
are prepared once. Each emitted batch is an immutable checksummed Parquet file.

The benchmark writer receives only CDC keys, versions, operations and full
after-images; it receives **no target file paths or row positions**. Finding the
keys in the target is part of the measured MERGE work. The bounded driver-side
producer is for local smoke testing, not a distributed 200 GiB CDC generator or
the proposed recent-event-weighted production distribution.

Operation shares approximate 95% inserts, 4.9% updates and 0.1% deletes, rounded
to keep at least one update/delete in small batches. At 500 keys this is **475
inserts, 24 updates, one delete**. Updates change valid severity IDs and real MAP
metadata keys, including adding/replacing/removing keys. Unrelated fields retain
their values. Each batch also includes 5% duplicate envelopes and an earlier
version of one update; source envelopes therefore exceed distinct changed keys.
The target table itself is not cached; each bounded input microbatch is persisted
temporarily for deterministic multi-pass MERGE processing and then unpersisted.

## Cadence, ordering and recovery

Preparation pre-copies the replay files. A producer atomically publishes them at
fixed deadlines `T0+n*interval`, independently of consumer completion. Strictly
increasing file modification times and `maxFilesPerTrigger=1` preserve source
batch ordering, even with backlog. A persistent Structured Streaming query uses
the same processing-time interval and a durable `checkpoint/` directory.
The publication origin is persisted, so an external restart keeps the original
deadlines and exposes downtime/backlog instead of restarting the schedule.

Each callback validates envelopes, rejects conflicting equal-version payloads,
keeps the highest version per key and rejects unknown updates. One MERGE applies
inserts, guarded updates and deletes. The timer includes source materialization,
validation/reduction, target matching, writes and commit. Metadata diagnostics
and result validation follow outside that timer.

`--fail-batch 1` injects an error **after** committing source batch 1, before the
callback returns and Spark checkpoints its completion. The launcher restarts the
query with the **same checkpoint**, so that source batch is retried. Version
guards and ordered consumption preserve logical state. A marker prevents
repeated injection. Use `--fail-batch -1` for an ordinary campaign; fault-batch
attempts are excluded from apply-time medians. Startup, preparation and final
validation are also excluded. The query waits for progress confirming the final
batch, not merely a callback return, before stopping.

This is at-least-once `foreachBatch` execution with an idempotent ordered sink,
not an atomic transaction spanning Iceberg and Spark's checkpoint. Arbitrary
old batches after newer ones are rejected. DVs do not retain a visible per-key
source-version tombstone after deletion; cross-batch out-of-order sources need
the distinct tombstone design described in the proposal. See Spark's
[Structured Streaming guide](https://spark.apache.org/docs/4.1.0/streaming/apis-on-dataframes-and-datasets.html).

To separate preparation and streaming, use the same arguments with `--phase
prepare`, then `--phase run`. A failed run can resume with `--phase run` and its
original settings. Existing input/checkpoints must remain intact. A completed
campaign refuses another measurement in the same directory. Failures leave
reports and data for investigation; no reset or snapshot expiry occurs.

## Results and checks

The main artifacts are:

| Artifact | Contents |
|---|---|
| `summary.json` | Success, versions, final row count, validation outcomes, median apply time, deadline misses and DV state |
| `attempts.jsonl` | Every callback attempt, source/Spark batch IDs, operation counts, apply/queue/availability latency, task counters and post-commit file metadata |
| `streaming-progress.json` | Query/run IDs and Spark progress events across the checkpoint restart; trigger durations and source rates |
| `prepared.json` | Baseline snapshot/hash/files, source checksums and independent expected fingerprints |
| `local-plan.json`, `runtime/` | Actual image ID, container allocations, pinned/copied runtime and resolved generator properties |
| `driver-*.log`, `events/` | Driver log and compressed Spark event log for plan/task inspection |
| `failure.json` | Error context, when a phase fails |

Lightweight task counters include CPU/run/GC time, input/output bytes, shuffle,
fetch wait and spill. They aggregate task attempts and do not capture all driver
CPU, filesystem syscalls or container peak memory. Streaming progress can include
empty triggers; source envelope counts and reduced operations in the callback
report are the logical CDC counts. No local smoke value is evidence of cloud
throughput or native Comet coverage.

The file report checks actual **Puffin DV entries**, nonzero deleted positions,
and at most one active DV per referenced data file. It records DV blob bytes and
distinct containing Puffin-file bytes separately, avoiding counting a shared
Puffin file once per embedded vector. Physical data-row counts include rows
masked by DVs and must not be used as live row counts.
Each metadata report is refreshed and pinned to its recorded snapshot, including
after a `foreachBatch` commit made through another Spark session. Added/removed
data-file bytes and the committed snapshot summary are saved per attempt.

The independent Python oracle maintains changed-key state, subtracting old row
hashes and adding new hashes to the baseline's whole-table multiset fingerprint.
Its length-prefixed UTF-8 SHA256 sums match the JVM sink's representation. Final
validation compares that expected fingerprint, exact changed-key payloads and
versions, deleted-key absence and global ID uniqueness. Canonical MAP ordering
preserves values while making comparison deterministic. These checks run after
streaming and must pass for a success report. Fingerprints are probabilistic;
exact changed-key comparison has narrower, explicit coverage.

`scripts/verify` includes offline tests for reference-state deltas, duplicate and
version handling, timestamp/MAP hashing and local resource/path boundaries. The
command above is the opt-in live local integration test; offline verification
does not launch containers or run the benchmark.

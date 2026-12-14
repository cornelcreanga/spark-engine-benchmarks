# Proposal: minute-by-minute OCSF event enrichment with CDC

Status: **full-scale workload design**. An executable
[local Structured Streaming smoke](structured-streaming-cdc.md) now exercises
the OCSF schema, v3/MoR/DVs, ordered CDC and post-commit checkpoint recovery with
a bounded synthetic producer. The 200 GiB deployment, full change-rate/distribution
and maintenance/concurrent-read campaign below remain proposed. This document
does not authorize provisioning, data mutation or a cloud run.

## Use case and table layout

A multi-tenant security platform ingests endpoint events. Most arrive once, but
some are subsequently enriched with asset/product identity, reclassified after
threat analysis, or retracted because a producer sent an invalid/test event.
A mutable upstream event store emits CDC after-images and deletes, which the
lakehouse applies every **60 seconds**. This represents a materialized current
event view; an immutable raw telemetry log can coexist separately.

Reuse the existing OCSF MAP rows, executable/command-line distribution and real
OCSF attribute keys. Create a **separate physical target**, preserving the
existing query table and its retained snapshot. Changing the partition spec on
that table alone would not redistribute its existing files.

| Setting | Initial proposal |
|---|---|
| Initial size | Approximately 200 GiB of live compressed Parquet data |
| Partition transform | `bucket(40, eventid)`; Spark DDL: `bucket(40, eventid)` |
| Declared sort order | `cid ASC NULLS FIRST, eventtype ASC NULLS FIRST` |
| Initial/maintenance data-file target | 512 MiB |
| Data and exchange compression | ZSTD; pin supported levels explicitly |
| Table format | Iceberg format v3, merge-on-read with deletion vectors |
| Identity | Globally unique, non-null `eventid` |
| Application metadata | Add `cdc_version BIGINT` and `cdc_updated_at TIMESTAMP` |

Iceberg's transform is often described as a `bucket[N]` transform on a column. It uses Iceberg's
defined hash, **not** Spark `hash() % 40` or a language's native hash. See the
[bucket specification](https://iceberg.apache.org/spec/#bucket-transform-details).

**200 GiB / 40 = 5 GiB per bucket on average initially.** This is an approximate
byte distribution, not a 5 GiB cap: hashing balances keys rather than compressed
row sizes. Inserts grow the table and buckets. Report actual min/median/max
partition bytes and file counts; keep 40 fixed during a comparison. If “200 GB”
means decimal bytes, the corresponding average is 5 decimal GB instead.

A 5 GiB partition holds roughly ten full 512 MiB files, rather than one 5 GiB
file. File tails, write tasks and compression make the actual count differ.
Initially rewrite all copied input into this layout, checking row equality and
uniqueness before tagging `cdc_baseline`. Add version 0 and a fixed baseline
source timestamp to every copied row. Record both source and target fingerprints.
The physical copy may compress differently, so record its actual size instead
of duplicating/dropping rows to force exactly 200 GiB.

New and rewritten files should respect the declared sort order; inspect their
sort-order IDs and bounds. **Sorting new files does not continuously merge them
into globally ordered bucket contents.** File ranges can overlap as CDC proceeds.
Reclustering is maintenance work, not an implicit full-table sort each minute.
Changing `cid`, `sid`, `eventid`, `eventtype` or original `eventtime` is excluded
from this first workload. This keeps identity and OCSF class semantics stable.

## Initial load and change distribution

Use the following **configurable starting hypothesis**, not a claim about a
measured production change rate. Keep rate independent of dataset size.

| Change after within-batch reduction | Per minute | Share | Example |
|---|---:|---:|---|
| Insert | 95,000 | 95% | Newly ingested process, file, DNS and network events |
| Update | 4,900 | 4.9% | Enrichment or corrected severity/confidence/risk |
| Delete | 100 | 0.1% | Retract an invalid or test event |
| Total | 100,000 | 100% | About 1,667 distinct changed keys/second |

Each primary batch has this many **distinct affected keys**, after deduplication.
Add 5% exact duplicate envelopes on top, and a small documented proportion of
multi-version keys within a batch. Preserve the final-key operation counts;
report raw envelopes and effective operations separately. Subsequent batches may
update the same key again. Add a separate retry/fault phase instead of contaminating
steady-state medians with deliberate failures.

Preserve the input's customer/class/process weights for new events. For updates,
choose 80% of keys from events received in the preceding ten minutes, and 20%
from older existing events. Reconstruct baseline arrival times deterministically
for this selection, and record the convention. The existing generator spans
one hour; do not describe the reused baseline as a day of production history.
Start the virtual CDC clock after the baseline's latest event time. Ten percent
of inserts carry older occurrence times, up to an hour behind arrival, to model
delayed telemetry. Event-time lateness does not imply source-version reordering.

Of the updated keys, initially use 60% scalar-only changes, 30% MAP-only changes
and 10% both. Respect the applicable OCSF class/type/enumeration. Examples include
`severity_id`, `confidence_id`, `risk_score`, and real residual keys already used
by the SELECT suite such as `metadata.reporter.org.uid` or
`actor.application.product.name`, where valid for the event. MAP operations should
include adding an absent key, replacing a value and removing a key, while retaining
unrelated entries. Send a complete deterministic after-image, even for one-field
updates, so this first benchmark does not conflate patch reconstruction with merge
execution. Keep PowerShell texts and unaffected fields unchanged on updates.

Also define a **uniform-history stress profile** that chooses updates/deletes
uniformly across all live event IDs. Later add a hot-tenant profile, for example
80% of updates for two tenants. Keep the profile named in every result; these
distributions can have very different rewrite costs.

With approximately 70 million initial rows, the proposed primary stream adds
5.694 million net rows in 60 measured minutes, about 8% growth, before warm-ups.
Do not silently remove old events to keep the size fixed: time-based retention
on an event-ID-bucketed table is a distinct workload.

## CDC ordering, replay and delete semantics

Generate immutable, checksummed minute batches once, then replay the same bytes
and schedule for every engine. Each envelope contains operation `I/U/D`,
`eventid`, a monotonically increasing per-key `source_version`, source commit
time, arrival/batch identity, and a typed full after-image for `I/U`.
Keep envelope fields separate from the OCSF payload.

The primary scenario models an ordered CDC source, partitioned by key:

1. Buffer/deduplicate within a batch and keep the highest version per `eventid`.
   Equal-version identical duplicates collapse; conflicting equal-version payloads
   fail. Preserve the final after-image and operation.
2. Apply one atomic `MERGE INTO` per minute. Match on `eventid`; matched `I/U`
   replaces the row only when its source version exceeds `cdc_version`, matched
   `D` removes the live row only if its version is newer, and an unmatched `I` inserts. Persist the source version
   and source commit timestamp, never wall-clock `now()`, on inserted/updated rows.
   Reject invalid histories such as an unknown `U` or update-after-delete without
   a valid intervening insert; do not silently discard them.
3. Keep one writer with no overlapping batches. Acknowledge/checkpoint only after
   the table commit is confirmed. Resolve an unknown commit outcome before retrying.
   Recovery must finish replay of that batch before consuming later batches.
4. Test failure before commit and after commit/before checkpoint. Replaying a
   committed batch must preserve logical state; it need not produce zero metadata
   commits. Record any extra work and restart time.

Reducing the source to one row per target key is required for unambiguous Spark
MERGE semantics; see [Iceberg Spark writes](https://iceberg.apache.org/docs/latest/spark-writes/#merge-into).
Do not use `WHEN NOT MATCHED BY SOURCE THEN DELETE`: the minute batch contains
changes, not a complete replacement snapshot of the table.

**Removing a live row discards its visible per-key version, including with DVs.** Version comparison
alone therefore cannot prevent an old insert from resurrecting an already deleted
key. The primary contract depends on ordered batch replay and does not permit
arbitrary old batches to be applied after newer ones. Test cross-batch source
reordering only in a separate tombstone design: keep `cdc_deleted` with its latest
version in the same table, expose a live-row view, and purge only after a defined
replay watermark. That is a different logical-delete workload and must be
reported separately. A separately committed delete ledger would also introduce
an atomicity problem between two tables; do not imply it is automatically solved.

## Engine and storage comparisons

First establish a correctness reference with OSS Spark. Then run the identical
stream through Comet and other write-capable engines after capability smokes.
The Trino SELECT adapter can independently read committed snapshots; it is not
currently a Trino CDC writer. Native support for the existing SELECT/compaction
workloads does not establish native support for this MERGE path. Save executed
plans and actual coverage for target/source scans, joins, row-level operations,
sort/shuffle and writes, including fallback.

The **primary workload uses format-v3 merge-on-read with deletion vectors**.
Copy-on-write is an optional comparison, not a required first run or the default.
Declare the following properties on the new CDC target:

```properties
format-version=3
write.merge.mode=merge-on-read
write.update.mode=merge-on-read
write.delete.mode=merge-on-read
```

For Spark 4.1 with Iceberg 1.12.0, the row-level MoR writer selects Puffin deletion
vectors for format-v3 tables; see the pinned
[write configuration](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/SparkWriteConf.java)
and [row-level writer](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/source/SparkPositionDeltaWrite.java).
No extra invented DV-enable flag is needed. Verify actual DV output in the smoke,
not just the declared table properties.

On update, the writer marks the old row position deleted and appends the new
after-image; on delete, it marks the old position deleted. Unchanged rows stay
in their existing data files. Readers apply the bitmap. Writers merge subsequent
deletes into the existing per-file bitmap: a snapshot may reference at most one
DV per data file, although multiple DVs can share a Puffin file. See the
[Iceberg delete specification](https://iceberg.apache.org/spec/#delete-formats).

DVs substantially reduce data-file rewrite amplification for sparse changes.
They do **not** provide an `eventid` index, eliminate target scans/joins or sort
new rows into the old files. Measure matching/read cost, DV merge/write cost,
small new data files, and query/maintenance cost as the table evolves. Logical
row deletion also does not immediately purge bytes retained in data files and
older snapshots, or supply source-version tombstones for replay handling.

Any optional comparison starts from an equivalent prepared baseline:

| Arm | Purpose | Important downstream cost |
|---|---|---|
| MoR + DVs, format v3 (primary) | Append changed rows and update per-file bitmaps | Target matching, bitmap application, new files and later compaction |
| CoW, format v3 (optional) | Rewrite files containing changed rows | Rewrite/read amplification and storage churn |
| MoR, format v2 (optional compatibility control) | Use legacy row-level delete files | Different delete handling; report separately from the DV benchmark |

Set `write.merge.mode`, `write.update.mode` and `write.delete.mode` explicitly to
the selected arm, with serializable isolation. Pin and record write distribution,
sort order, target file size and actual delete representation; property support
and behavior must be checked per engine. Iceberg documents these mode/isolation
properties in its [table configuration](https://iceberg.apache.org/docs/latest/configuration/#write-properties).

Gate every writer and reader on a small actual v3/DV update/delete/re-update
fixture. Inspect live Puffin DV references and deleted-position counts, verify
the rows visible at each snapshot, and check native coverage separately from
correctness. Do not silently substitute v2, CoW or a different engine when DV
support is missing. Trino 484 documents v3 support as experimental; an independent
Trino read therefore needs this compatibility check too. See the
[Trino connector documentation](https://trino.io/docs/current/connector/iceberg.html).

**Forty buckets do not limit a batch to reading or rewriting one bucket.** A
100,000-key batch with broadly distributed IDs will cover all forty. There is no
automatic primary-key index, and effective merge pruning must be measured from
plans and input-file counters rather than assumed from bucketing.

For illustration, with 400 equal-sized files and 5,000 uniformly scattered
updates/deletes, the expected affected-file count is
`400 * (1 - (399/400)^5000)`, almost all 400 files. Copy-on-write could then
rewrite nearly the entire 200 GiB even though very few rows changed. This model
assumes uniform file hits; the main recent-event profile, skew and actual file
ranges must be measured. Sorting by `cid,eventtype` aids tenant/class reads but
does not cluster `eventid` lookups; it is a useful read/write tradeoff to test.
This is the motivation for the primary DV workload, not its expected rewrite
volume: touching a file's DV does not entail rewriting that whole data file.

Keep hardware counts, vCPUs and pod CPU/memory budgets matched to the chosen
Spark reference. Record task concurrency, Spark/Iceberg/JVM versions, FileIO,
compression, AQE/join strategy and catalog/commit settings. Do not copy SELECT
AQE settings without explicitly deciding and recording the CDC policy.

## Cadence, maintenance and read impact

Start with a 1 GiB smoke, one bucket, a smaller file target and ten minute batches
at a reduced recorded rate. For the full comparison, aim for five warm-up batches
and 60 measured batches, after a short 200 GiB feasibility pilot and storage
budget review. Warm-up mutations advance the dataset identically for every
engine; record the actual size/state at measurement start. Restore the initial
baseline before the next engine/arm, not between sequential minute batches.

Batch `n` becomes available at a fixed deadline `T0 + n * 60 seconds`.
Use a persistent application/session. Do not sleep 60 seconds after completing
each batch: that would hide an engine falling behind. Queue late batches in
order, record lag, and cap/drain the backlog within an explicit maximum runtime.
Never skip or overlap batches to make the one-minute target appear achievable.

Measure availability-to-commit latency, merge wall time, queue delay and
deadline misses separately. Source commit-to-visible time also includes the
batch-formation delay. Generation and cloud startup are outside merge timing;
source reads, within-batch reduction, sorting, writing and commit belong in the
measured apply interval. Give preprocessing substages separate timings rather
than pre-deduplicating one engine's input for free. Avoid claiming individual
stage times are additive if execution overlaps.

The primary DV run is writer-only, with no background compactor. At the end, measure
read performance before maintenance, then run explicit delete/data-file compaction
and reclustering, measure its cost, and repeat reads. Report apply + maintenance
cost alongside query latency, file counts and storage. Tiny minute files should
not be padded to 512 MiB; that is a target, not a minimum.

A subsequent production-style arm can add a fixed concurrent tenant-dashboard
query load and periodic maintenance. Keep resource contention, commit conflicts,
query snapshot IDs and their costs explicit. Rebind read probes to each CDC
target's committed snapshot; the existing SELECT SQL pins the old query table
and cannot be reused unchanged to demonstrate visibility of mutations.

## Measurements and correctness

Keep lightweight counters enabled. Do not introduce profiling or wall/thread
sampling. Per batch record:

- Raw envelopes, distinct keys and applied/skipped insert/update/delete counts;
  source bytes, source offsets/version boundaries and commit snapshot ID.
- Availability/source timestamps, preprocessing/apply/commit durations, queue
  lag, retries, conflicts and whether the 60-second deadline was met.
- Target/source bytes and files scanned, data/delete bytes and files added or
  removed, rewritten unchanged rows, shuffle, spill and live/deleted row counts
  where the engine exposes them. Mark missing counters as unavailable.
- Active/replaced DV count, bitmap cardinality and bytes, containing Puffin-file
  count/bytes, DV references per data file and DV maintenance cost where exposed.
  Distinguish DV blobs from physical files, and live references from retained
  obsolete artifacts. Verify repeated updates preserve prior deleted positions.
- CPU time and sampled pod/node utilization, JVM GC and working-set/native memory
  where available, plus basic storage/network counters.
- Physical write bytes per logical changed-row byte: new data-file bytes divided
  by logical full-row bytes of applied inserts/updates. Also report rewritten
  unchanged rows per updated/deleted row, delete-file bytes and actual CDC input
  compression. Read footprint: target scan bytes per distinct changed key.
- Live data/delete bytes, retained obsolete bytes, manifests, snapshots, file
  sizes and per-bucket skew. Removed files may still consume billed storage.

Correctness is part of the workload. Generate an independent expected per-key
state/version from the input log, rather than treating a successful merge or
matching row count as sufficient. Use metadata checks and bounded observed-key
probes between batches; run full validation outside measured apply intervals:

- Exact changed-key after-image/version comparison, expected deletions and
  uniqueness of `eventid`, plus expected insert/delete row-count deltas.
- Scalar and canonical MAP comparison, including retained unrelated keys,
  absent keys versus null values, and unchanged original identity/occurrence data.
- Bucket-level row counts and whole-row multiset fingerprints to detect
  unexpected changes/loss outside the intended keys; state their probabilistic
  coverage. Include the two CDC columns in state validation.
- Retry/replay and delete/reinsert histories; readers must see complete committed
  batches, not partially applied changes.
- Independent reads with OSS Spark and Trino at the same final snapshot before
  and after maintenance, including correct application of row-level deletes.
  Record unsupported readers instead of silently omitting delete files.

## Retention and lifecycle

Keep the original SELECT table, the CDC baseline tag, immutable change batches
and reference checksums reusable. Cleanup restores only the isolated CDC target
and never silently regenerates the source. Stop compute after each authorized
campaign and retain data according to the agreed storage budget.

Storage needs a separate bound. The primary DV run retains new rows, replaced
DV artifacts and any maintenance rewrites rather than requiring full-file
rewrites for every sparse update. For an **optional CoW comparison**, retaining
every snapshot of a worst-case
200 GiB copy-on-write rewrite each minute for an hour could retain roughly
12 TiB of replaced files, in addition to baseline/current data and change inputs.
Set a storage/runtime stop threshold in the reviewed run plan. Do not expire
snapshots during the initial measurement without an explicit identical policy
for all arms; any later retention policy must protect baseline and reader-pinned
snapshots and report cleanup cost. A pilot that cannot meet cadence or the
storage bound is a benchmark finding, not permission to increase resources.

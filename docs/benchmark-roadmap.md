# Distributed data lake benchmark roadmap

**Updated 21 December 2026.** The [query catalog](query-catalog.md) covers
**63 default queries, 129 standard cases and 52 optional diagnostics**.
[Q64–Q87](query-catalog.md#opt-in-query-cases) are opt-in. The next milestone is a repeatable
**200 GiB comparison on multiple workers and object storage** using the
existing queries.

**How many reads pay for sorting an Iceberg table?** Measure the same query
mix on small files, after bin-packing and after sorting. Repeat after updates
and deletes to see how long the benefit lasts. Publish correctness, latency,
resource use and maintenance cost together so readers can judge the trade-off
for their own workloads.

[Current coverage](#current-coverage) · [Milestones](#milestones) ·
[Proposed queries](#proposed-queries) · [Engine scenarios](#engine-scenarios) ·
[Table lifecycle](#table-lifecycle) · [Publication](#public-results)

## Current coverage

| Area | Implemented and checked | Open question |
|---|---|---|
| SQL execution | Aggregations, joins, windows, CTEs, predicates and set operations. Spark and Comet each passed all 129 standard cases on the revised 10,000-event fixture. | Can engines reduce work early on large groups, skewed inputs and joins with changing selectivity? |
| SQL planning | [Q62 and Q63](query-catalog.md#large-sql-and-many-branch-unions) compare expanded risk rules and up to 32 union branches with equivalent shorter statements. Q55 varies literal count. | Which costs rise with SQL complexity and how much repeated I/O do branches cause at scale? |
| Columnar reads | Four payload representations, progressive lookup predicates, [reader diagnostics](reader-diagnostics.md) and paired [Trino page-index checks](local-analytics.md#parquet-page-indexes). | Which pages and values were actually decoded? How much work reaches object storage? |
| Distributed execution | Spark controls run against the pre-sort MAP snapshot. The [GKE analytics S adapter](gke.md#analytics-s-pilot) supports OSS Spark. Local Spark and Comet expose plan and task counters. | What changes across workers with remote shuffle, spill, adaptive plans and different file layouts? |
| Iceberg lifecycle | Tagged snapshots, sort and bin-pack compaction, restoration and a separate [streaming CDC recovery test](structured-streaming-cdc.md) with v3 deletion vectors. | What do readers pay for deletes, evolving schemas, changing partition specs and growing metadata? |
| Operations and portability | The separate [GKE Trino adapter](trino.md) runs the original 15 MAP queries. A [licensed Quanton check](quanton.md#what-has-been-verified) ran an in-memory aggregation on AMD64. The [local timing adapters](local-comparison.md) render all 87 IDs. End-to-end execution and cross-engine result checks remain open. | Which cases work across engines on identical files? How do concurrent clients, writes and failures affect latency and correctness? |

### Which results can be compared?

- **Four-engine timing.** Use the [Java comparison runner](local-comparison.md#result-consumption-and-timing)
  to establish a new baseline. The earlier fingerprint consumer added per-row
  conversion and hashing. Trino also eliminated Q46's sort in that run.
  Keep the old samples out of rankings under the new contract.
- **Original S run.** The [50 GiB observations](analytics-observations.md)
  cover the earlier 116-case suite, two measurements per case and one machine.
  Q08 and Q15 contributed 43.1% of the net time saved with Comet. Neither
  engine reported remote shuffle reads or Spark task disk spill during the
  timed queries. Report individual categories alongside any aggregate.
- **Current revision.** Generator `analytics-v1-r2` retains the schema and
  changes the input fingerprint. Q11, Q14, Q17, Q22, Q31, Q60 and Q61 now
  have [revised populations or predicates](analytics-observations.md#what-changed-when-we-regenerated-the-fixture).
  Q17 now has three targets × four stages. Generate a fresh baseline and
  preserve the original S snapshots and results separately.
- **Larger profiles.** The [machine activity replay](analytics-observations.md#how-scale-affects-the-keys)
  estimates 993 first-half-only and 1,018 second-half-only machines at the
  1 TiB session count. Validate the real populations after generation.
  Distributed 200 GiB and 1 TiB query performance remains unmeasured here.

## Milestones

Priorities indicate the order to tackle open work. **P0** covers the next
benchmark cycle, **P1** extends the workload and **P2** covers recovery under
controlled failures. Each milestone can publish a scoped result independently.

| Order | Priority | Deliverable | Completion check |
|---|---|---|---|
| 1 | P0 | Rehearse revision 2 on [S](local-analytics.md#run-the-s-profile), then enable 200 GiB in a distributed analytics adapter. | A second reader reproduces the selected inputs, parameters and answers from a saved manifest. Capture planning, remote I/O and task measurements. |
| 2 | P0 | [Compare three physical layouts](#the-first-publishable-comparison) on 200 GiB. | Publish validated results for identical logical rows, rewrite costs and the break-even point for a fixed read mix. |
| 3 | P0 | Measure Q64–Q67 and Q71 with [paired optimizer tests](#engine-scenarios). | Demonstrate the intended input distribution and record the actual plan choices, including cases with no improvement. |
| 4 | P0 | Add [reads through deletes and evolution](#table-lifecycle) and an independent multi-day fixture. | Readers return the expected live rows, historical values and boundary counts across file generations. Report unsupported combinations explicitly. |
| 5 | P1 | Run Q68–Q70 and add metadata and cache experiments, then scale representative cases to 1 TiB. | Record actual group sizes, planning costs, spill, cache state and the effect of greater activity per machine. |
| 6 | P1–P2 | Measure [concurrency, scale-out and recovery](#concurrency-scale-out-and-recovery). | Publish throughput and latency distributions, snapshot visibility and recovery outcomes at matched resources. |

## The first publishable comparison

1. **Freeze the input.** Use the [200 GiB analytics profile](../config/workloads/ocsf-analytics-v1.properties).
   The target measures compressed source MAP files before sorting. Budget
   separately for derived tables, snapshots, shuffle and spill. Pin the seed,
   generator revision, actual session count, schemas and per-table snapshot
   IDs. Use a fixed session count for reproducible regeneration after sizing.
2. **Prepare three states.** Start both rewrites from the same
   `benchmark_input`. Keep the initial small files, bin-packed files and sorted
   files separately addressable. Verify row counts and logical fingerprints.
   Hold compression, partitioning and rewrite target size constant between
   bin-packing and sorting. Extend the runner to select a validated state
   explicitly. Current analytics timings use the sorted event snapshots.
3. **Run a short panel first.** Use Q01, Q07, Q09/Q10, Q16, Q17 and Q21 on
   MAP. These cover a rollup, wide reads, a selective count/payload pair,
   metadata and numeric scans, point lookups and rolling windows. Freeze
   literals and expected answers across states. Expand to the [25-query core](local-analytics.md#choose-a-suite)
   after the panel passes. Run the same files on each engine within a state.
4. **Separate maintenance and reads.** Time rewrite execution and commits
   independently of preparation, startup, validation and baseline restoration.
   Record the first query execution separately. The [S pilot](local-analytics.md#adaptive-repetitions-and-timing)
   extends two samples to five when the initial median is below five seconds.
   Compare planning time and the task span alongside the end-to-end median.
   Aim for a fixed count of at least five measured samples per published case.
   Save the seeded run order and disclose prior calibration and cache activity.
5. **Calculate break-even.** Divide the extra worker-seconds spent sorting
   over bin-packing by the weighted mean worker-seconds saved per read. An
   extra 600 worker-seconds and a saving of 3 per read break even after
   200 reads. With zero or negative savings there is no break-even for that
   mix. Publish the weights and repeat using monetary cost when request,
   storage and compute prices are available.

For controlled engine comparisons, retain all required layouts when possible.
Local S rotates NESTED, VARIANT and MIXED to save disk. Equal logical
fingerprints can still hide different file boundaries. Disclose any rebuilds
and keep comparisons of engine choice separate from comparisons of layout.

## Proposed queries

These eight IDs are available in [the extended suite](local-analytics.md#opt-in-queries).
The [SELECT proposals](select-benchmark-proposals.md#proposed-analytics-queries)
include SQL for these eight, Q72–Q82 and
[TPC-DS comparisons](select-benchmark-proposals.md#additional-tpc-ds-comparisons).
Keep the existing IDs and core selection stable during evaluation. Use a
variant of an existing query when the only change is a setting, literal or
physical table state.

| ID | Priority | Question and construction | What to verify |
|---|---|---|---|
| Q64 | P0 | What are the latest 10 events for each customer and machine? Use `ROW_NUMBER()` ordered by event time descending and event ID ascending. | Require exactly min(10, group size) winners. Include ties and groups far larger than 10. Compare rows entering the exchange and final sort with a full-ranking control. |
| Q65 | P0 | Which destinations rank in each customer's top 10 by connection count, including ties? Aggregate by customer and destination, then filter `RANK() <= 10`. | Force ties at the cutoff. Check every tied winner and the rank gaps. Use destination only for final presentation so it cannot break the ties. |
| Q66 | P0 | Can an inventory-only predicate prune customer buckets at runtime? Choose cohorts covering 1, 5, 25 and 50 of the 50 buckets. | Compare pruning off/on and an equivalent literal customer filter against the same snapshot. Match the customer set and result, then count planned and opened files, bytes and partitions. |
| Q67 | P0 | Can a selective enrichment join avoid work on unsorted, unpartitioned MAP event IDs? Vary build-side cardinality and hit rate independently. | Compare runtime Bloom filtering off/on with an exact join. Inspect filter construction and application, probe rows and shuffle. Require identical matches and count false positives where observable. |
| Q68 | P1 | How does exact aggregation scale with millions of distinct composite keys? Group file events by customer, machine and path, then consume all group counts. | Calibrate actual distinct keys and local reduction first. Compare partial and final rows, peak memory, spill and task tails. Verify group counts and total input multiplicity. |
| Q69 | P1 | Which network contacts follow each lookup on the same customer and machine within a fixed interval? Join raw streams with a half-open time range and retain every matching pair. | Include zero, one and several matches plus both time boundaries. Check exact pairs on the fixture and measure candidate versus emitted pairs. Q14 pre-aggregates each identity. |
| Q70 | P1 | How do nullable exclusion keys affect `NOT IN`, `NOT EXISTS` and anti joins? Use a nullable key projection with duplicates, nulls and an empty build side. | Validate each expression against an independent SQL three-valued logic fixture. Require equal results only for explicitly equivalent rewrites. Inspect null-aware plans. |
| Q71 | P0 | Does an unhinted three-table join change order when the more selective dimension switches? Reuse Q31's inventory and enrichment joins, then reverse their relative selectivity. | Hold SQL and data fixed while varying statistics within each selectivity case. Compare chosen join order and intermediate rows against both forced orders. Check answers independently. |

Q28 already exercises Top-1 over one or two versions per event. Q58 retains
all ranked rows. Q64 and Q65 test early reduction and ties on larger groups.
Q31 already uses an unhinted three-table join. Keep Q71 separate only if the
selectivity reversal and statistics controls expose a distinct planning decision.

**Why Q66 needs controlled bucket coverage.** On the original S snapshot,
the Q24 inventory predicate matched 1,001,150 of 16,588,782 events (6%).
Those matches spanned 39 of 50 buckets containing 13,334,857 events (80%).
Q24 and Q33 already showed runtime pruning in their plans. For Q66, measure
how much input the scan avoids. A selective join can still touch most buckets.

## Engine scenarios

Run paired cases against identical snapshots and verify answers before
interpreting the timings. Record which optimization actually ran. A valid
result with an unchanged plan is useful evidence.

| Priority | Feature and queries | Controlled change | Evidence |
|---|---|---|---|
| P0 | Adaptive query execution (AQE) · Q25, Q26, Q31, Q59, Q71 | [Compare AQE on and off](local-comparison.md#comparing-adaptive-query-execution) across Spark engines. Inspect the unhinted join choices for Q23, Q25, Q26 and Q32. | Save initial and final plans from the measured execution, join conversions, coalesced partitions, skew splits and task tails. Keep the skewed window as a separate case. |
| P0 | Dynamic partition pruning · Q24, Q33, Q66 | Sweep bucket coverage independently of matching rows where possible. Use the same keys in the literal control. | Runtime predicate, partitions eligible and skipped, file opens, splits and bytes. Separate partition pruning from later row filtering. |
| P0 | Runtime Bloom filters · Q67 | Compare a join-generated filter with filtering disabled. Existing Q17 storage diagnostics use Bloom filters written into Parquet files. | Build cost, filter size, probe rows before and after the filter, scan bytes and exchange volume. |
| P0 | Cost-based optimization · Q31, Q71 | Compare accurate, absent and stale statistics. Hold the AQE setting fixed, then repeat with AQE enabled. | Estimated versus observed cardinalities, initial and final join orders, build sizes and broadcast decisions. |
| P0 | Memory pressure and spill · Q25, Q26, Q46, Q59 | Step down the memory budget with CPU, task slots, data and shuffle partitions held fixed. | Peak task memory, spill bytes, remote shuffle, longest versus median task, retries and failures. Record zero-spill runs too. |
| P1 | Caching · Q07, Q10, Q35, Q49 | Repeat identical and partially overlapping reads. Vary data and metadata caches separately, then commit a change on an isolated copy. | Cache hits, requests, bytes and visibility of the new snapshot. Label a run cold only when the relevant cache state can be verified. |

### Existing comparisons to strengthen

- **Q17–Q22.** Add a batch ID lookup with controlled hits and misses, compare
  typical and hot customers at fixed projection width, test Q19 continuation
  pages, isolate the two Q20 distinct counts and compare equivalent prefix,
  substring and regex searches on calibrated strings.
- **Q25/Q32.** Compare two copies of the same flat projection with different
  bucket keys to isolate alignment. The current pair also changes projection.
- **Q28/Q34.** Preserve the [Comet table-name finding](analytics-observations.md#comparisons-worth-preserving).
  If adopting neutral names for the history tables, apply the change across
  engines in one versioned fixture and retain the original measurements.
- **Q35–Q44 and Q49–Q53.** Extend nested-field and page-index diagnostics to
  object storage. Include missing, empty, null and malformed inputs with
  explicit expected behavior. Pair page skipping off/on or capture direct
  counters. Stream ranges alone cannot establish values decoded.
- **Q45 and Q56.** Add decimal and floating-point checks with explicit
  precision and tolerance rules. For CTE reuse, distinguish scans, reused
  exchanges and materialized bytes when the engine exposes them.

## Table lifecycle

Prepare isolated targets from a pinned baseline. Keep the original data and
the expected live rows for every checkpoint. Vary one physical property at a
time before combining changes.

| Priority | Scenario | Design and acceptance check |
|---|---|---|
| P0 | Read through deletes · Q01, Q16, Q17, Q18, Q25, Q54 | Test 0%, 1%, 10% and 30% deleted rows, both concentrated in a few files and spread across files. Compare position deletes, equality deletes and deletion vectors where supported. Verify the physical artifacts and compare with a clean rewrite of the same live rows. |
| P0 | Schema evolution · Q07, Q18, Q35, Q42 | Add an optional field, rename a field, widen a type and drop then re-add a name with a new field ID. Append between changes. Verify old-row nulls, field identity, values and projection across mixed files. |
| P0 | Partition evolution · Q17, Q24, Q49 | Change the customer bucket count between appends. Query across both specs and each generation separately. Verify no missing or duplicate events and examine per-spec pruning against a single-spec control. |
| P0 | Small files · Q01, Q16, Q17, Q19 | Compare 8, 64, 128 and 512 MiB file targets with logical rows, ordering and partitioning fixed. Report actual sizes, file opens, planning time, first-task delay and request counts. |
| P0 | Multi-day pruning · Q01, Q07, Q18, Q19 | Compare 10-minute, one-hour and one-day predicates aligned with and crossing partition boundaries. Use hot and typical customers. Check exact boundary rows, selected partitions and bytes. |
| P1 | Nested evolution · Q35–Q44 | Evolve struct leaves and arrays of structs across appends. Compare historical and mixed reads, missing children, nulls, empty arrays and the physical projection. |
| P1 | Metadata planning · Q16, Q17, Q54 | Vary snapshot and manifest counts independently while keeping live data files fixed. Measure catalog requests, manifests read, planning time, splits and time to first task. |
| P1 | Time travel and incremental reads | Pin snapshots before and after inserts, updates, deletes and maintenance. Check historical answers, change visibility and supported incremental semantics against the change log. |

For delete tests, track known live, updated, deleted and untouched IDs.
Keep ordinary Q17 hits separate from deliberate misses. Verify Q16 counts
against live rows and check whether metadata-only answers remain valid.
Compare copy-on-write and merge-on-read using the same [CDC change log](cdc-benchmark-proposal.md).
Report write cost, read penalty, freshness and the effect of compaction
separately. Keep the local recovery test as a correctness check.

### Data profiles

| Profile | Purpose and constraints |
|---|---|
| [Smoke](../config/workloads/ocsf-analytics-smoke.properties) | 640 sessions, 10,000 events, two customer buckets. Use the independent Python reference and small edge cases. |
| [S](../config/workloads/ocsf-analytics-s.properties), [200 GiB](../config/workloads/ocsf-analytics-v1.properties), [1 TiB](../config/workloads/ocsf-analytics-1t.properties) | One dense hour, 14 event classes, 256 customers and up to 16,384 machines. Bucket by customer into 50 partitions and sort by `eventtype, cid, sid, eventtime`. Scaling bytes increases activity per machine. |
| Proposed multi-day profile | Start with 7–30 days, stable machine identities and disjoint event IDs. Size by rows per machine and bytes per occupied partition. Choose the time transform and bucket count after measuring file sizes so time pruning stays separate from small-file overhead. |
| Proposed growing-fleet profile | Pilot 1,000 or more customers and 100,000 or more machines with separately controlled customer and machine skew. Measure the effect of larger dimensions at fixed event volume before increasing bytes. |

The original [15-query MAP deployment](select-benchmark-proposals.md) uses a
different workload. Record the workload file, physical layout and generator
revision alongside the size label. For every new input, check the
[observed selectivities](local-analytics.md#checking-selectivity-after-generation)
before using it for comparisons. Revisit 10 TiB after validating the 1 TiB
workload and storage budget.

## Concurrency, scale-out and recovery

- **P1 · Concurrent clients.** Run the same mix with 1, 4 and 16 readers,
  then add one scheduled writer. Publish offered load, queue delay,
  throughput, p50/p95 with sufficient observations, errors, deadline misses
  and the snapshot each reader observed.
- **P1 · Scale-out.** Hold the input fixed and vary worker count. At each
  point match node counts, vCPUs per node and executor CPU limits across
  engines. Record physical cores, SMT, network bandwidth, storage, task
  concurrency, heap and native memory separately.
- **P2 · Recovery.** On an isolated test cluster, inject a repeatable executor
  loss during a shuffle. Check recomputation, retries, elapsed recovery time,
  output correctness and baseline restoration. Compare with a fault-free run.

## Public results

- **Publish the comparison contract.** Save the suite revision, query and case,
  SQL, calibrated literals, expected answers, snapshot and file inventory,
  engine build, Spark and Iceberg versions, FileIO, compression, resource
  allocation, concurrency and cache policy. Include native operator coverage
  and fallback from the executed plan and runtime counters.
- **Use consistent clocks.** Measure in-cluster statement submission through
  complete output consumption, including planning. Report client wall time
  separately. Keep preparation, controls, validation and restoration outside
  the query timer. Disclose conversion and hashing costs. The [Q15 comparison](reports/q15-late-materialization-2026-12-08.md)
  illustrates why reader and client timing boundaries matter.
- **Validate by output.** Use independent small fixtures, distributed controls
  and exact counts or ordered winners where appropriate. Preserve multiplicity,
  null semantics, tolerances for estimates and membership checks for unordered
  limits. Keep unsupported, incorrect, timed-out and failed cases visible.
- **Score comparable work.** Publish raw anonymized samples, medians and
  variability by query family. Give each family one weight so parameter sweeps
  do not dominate. Keep separate results for reads, ingestion, maintenance,
  mutable tables and concurrent workloads. Include throughput, CPU, files,
  bytes, remote requests, shuffle, spill and cost when available.
- **Make engines easy to add.** Supply a small portable fixture, a per-table
  snapshot map, dialect-specific SQL where needed and expected results.
  Verify the local multi-table Trino and Quanton runners against the small
  fixture before extending them to distributed analytics.

The [ClickBench queries](https://raw.githubusercontent.com/ClickHouse/ClickBench/main/clickhouse/queries.sql)
illustrate compact read probes. [LST-Bench](https://github.com/microsoft/lst-bench)
provides a reference for coordinating sessions and phases.

# Distributed data lake benchmark roadmap

**Review date: 12 December 2026.** This roadmap records the findings and priorities
from the review of the working tree. [Q01–Q15](../sql/select/README.md) were
executable at the time.

**Implementation update.** The [local analytics suite](local-analytics.md) now
covers Q01–Q61, including [46 additional queries](../sql/select/analytics-v1.json).
The five initial phases cover a dense one-hour profile, the frozen scalar schema,
four representations, independent join tables and local query validation.
The multi-day profile below remains a separate future experiment. Retain the
one-hour baseline for comparability. The 200 GiB and 1 TiB analytics profiles
now use [50 customer-only buckets](local-analytics.md#choosing-50-customer-buckets)
and sort by event type, customer, machine and event time.
The checklist below tracks broader distributed and cross-engine work.
The [25-query core](local-analytics.md#choose-a-suite) and separate
[reader diagnostics](reader-diagnostics.md) now cover selectivity, within-page
density, Top N projection, nested-field selection, Bloom filters and dictionary
encoding locally. Direct decoder counters and remote request measurements for
these variants remain open.

The goal is a public, reproducible benchmark for distributed data lake operations.
The project already has deterministic OCSF events, retained Iceberg snapshots,
sort and bin-pack compaction, cross-engine query checks, native execution
evidence and a [local CDC recovery test](structured-streaming-cdc.md).

**How many reads does it take to recover the cost of sorting a table?**
Answer this first by running a fixed query mix on the same logical rows in
small files, after bin-packing and after sorting. Repeat after updates and
deletes to see how long the benefit lasts.

## Prioritized checklist

- [ ] **1. Extend the existing suite.** Start with [Q16–Q22](#first-extensions-on-the-retained-map-snapshot) on the retained MAP snapshot. Add parameter selection, independent expected results, Spark and Trino fixtures, and executed-plan checks.
- [ ] **2. Connect compaction and reads.** Run the [layout comparison](#the-first-publishable-comparison) and calculate break-even for a declared query mix. Standardize timing boundaries before publishing comparisons.
- [ ] **3. Expand the dataset.** Add a separate [multi-day profile](#proposed-distributed-analytics-profile), machine inventory and enrichment history. Pin every table to a named snapshot.
- [ ] **4. Exercise distributed execution.** Add [Q23–Q30](#proposed-queries-beyond-the-current-snapshot), then test planning overhead, nested data and schema evolution. Record actual join strategies, filters, task skew and spill.
- [ ] **5. Measure mutable tables.** Replay a fixed change log and compare reader performance and correctness before and after maintenance.
- [ ] **6. Publish comparable results.** Add concurrent readers, a scheduled writer and scale-out runs. Publish [separate results by workload](#public-results) with raw samples, resource allocations and explicit validation outcomes.

## What the original 15 queries measure

| Existing workloads | What they exercise | What remains open |
|---|---|---|
| Q01, Q02, Q03 | Minute rollup, top 100 customer/executable pairs, exact distinct machines per destination | Baseline scan costs, high distinct cardinality within groups, large string grouping, multiple distinct aggregates |
| Q04, Q12, Q14 | Self-joins of event subsets, including a bounded anti-join and pre-aggregated three-way correlation | Independent tables, selective build sides, runtime filtering, hot keys, temporal attribution across repeated PIDs |
| Q05 | LAG on observed minute counts | A sort over raw events, rolling frames, per-group ranking, spill |
| Q06, Q13 | Two simultaneous attribute probes and expansion followed by key counting | Cost per key, typed nested leaf reads, array predicates, value processing after expansion |
| Q07 | All fields for the first ten minutes for the customer of the busiest machine | Projection width at fixed selectivity, frequent versus uncommon customers, hour pruning |
| Q08, Q11 | Rule bank and a rare filtered regex search that may have zero hits | Ordinary substring and prefix matching, computed keys, controlled positive rates |
| Q09, Q10, Q15 | Count versus payload at a calibrated activity/severity predicate, plus an absent ID with overlapping bounds | Successful ID lookup, key batches, and the same predicate at different projection widths |

The [200 GiB profile](../config/workloads/ocsf-200g-select.properties) inherits the [default identity counts](../config/workloads/ocsf-default.properties) through the 10 GiB profile. The [generator](../dataset-generator/src/main/java/dev/sparkbench/dataset/Identities.java) assigns exactly one of the 16 customers to each of 16 buckets. Each has 32 machines. The one-hour range bounds the window input of Q05 at 512 × 60 = 30,720 rows total and Q03 at 512 distinct machines **per group**. Q03 can still have many destination groups. A 10-minute filter can reject rows and files but cannot drop other hours on this input.

## Proposed distributed analytics profile

Keep the existing one-hour profile for wide reads and payload processing.
Pilot a separate profile with these starting values and calibrate them before
settling on scale factors.

| Dimension | Existing 200 GiB SELECT profile | Proposed starting point |
|---|---|---|
| Customers | 16 | 1,000 or more, with several per bucket |
| Machines | Up to 512 | 100,000 or more |
| Event history | 1 hour | 7–30 days |
| Skew | Weighted customer buckets and machine activity | Independently configurable tenant and machine skew |
| Tables | 1 | 3–5, including inventory and enrichment history |
| Scale | 200 GiB target | 200 GiB, 1 TiB and 10 TiB |

## First extensions on the retained MAP snapshot

The nine SQL examples below were checked against a 104-row SQLite fixture
during review. The local Spark suite now implements these query families.
Trino execution and distributed performance still need verification.

The SQL below uses logical names. Bind `events` to the exact snapshot for each physical reference, resolve promoted fields through the schema, and bind typed literal parameters outside timing. The examples use named placeholders for readability. They are separate measurements, with parameter variants grouped under the same query ID. Freeze the parameter list once across layouts and engines. Reject unintended empty inputs and report actual cardinalities.

### Q16 · What does one scan cost?

Run these separately. The first is eligible for a metadata answer. The second requires numeric values and returns a single row. Use the actual plan, files opened and bytes read to classify each result. A fast count alone says little about scan bandwidth.

```sql
SELECT COUNT(*) AS events FROM events
```

```sql
SELECT SUM(activity_id) AS activity_sum, SUM(severity_id) AS severity_sum
FROM events
```

### Q17 · How much does knowing the customer help?

Sample existing IDs deterministically, confirm each occurs once, and save the exact matching customer, event type and machine. Use Q15's projection, including its canonical MAP serialization. Repeat with the ID only as output to control for payload work.

```sql
SELECT eventid, attributes FROM events WHERE eventid = :id
```

```sql
SELECT eventid, attributes FROM events
WHERE eventid = :id AND cid = :customer AND eventtype = :kind AND sid = :machine
```

Both probes must return the same single record. Test intermediate variants adding customer, then event type, then machine. Report candidate files, actual opened files and scan bytes at each step. The extra predicates change several opportunities for pruning. The counters establish which ones the engine used. Add a separate batch lookup with small and large IN lists using a fixed hit rate.

### Q18 · How much does the projection cost?

Use Q07's exact customer and time boundaries. Run this narrow version, then expand to 20 fields, 200 fields, all scalar fields, and finally the full Q07 payload. Check row counts and a common event ID digest outside timing. The measured sink must consume all projected fields. Record result bytes, sink type and CPU alongside input bytes. Include a second, less active customer.

```sql
SELECT eventid, eventtime FROM events
WHERE cid = :customer AND eventtime >= :start_ts AND eventtime < :end_ts
```

### Q19 · How quickly can someone open the latest 100 events?

Q02 sorts grouped counts. Here the input to top-N is individual events. Compare narrow and wide output. Require a unique tie breaker and check the ordered list directly on this bounded result. Repeat with a continuation predicate on the last timestamp and ID to test page two.

```sql
SELECT eventtime, eventid, eventtype, severity_id FROM events
WHERE cid = :customer
ORDER BY eventtime DESC, eventid ASC
LIMIT 100
```

### Q20 · How expensive are large sets of distinct values?

Run one exact distinct at a time, then both. Confirm the per-customer distinct counts independently. Include input rows, distinct keys, peak memory, exchanges and spill. A tiny result avoids most sink work. For a second experiment group by a high-cardinality string such as file path and take a deterministic top 100. Verify the group count first.

```sql
SELECT cid, COUNT(DISTINCT eventid) AS unique_events,
       COUNT(DISTINCT sid) AS unique_machines
FROM events GROUP BY cid
```

### Q21 · Which machines see sustained high severity?

This frame covers 100 **events**, including the current event. The outer aggregate consumes the window values and bounds the result size. Check early partial frames, timestamp ties, null severity, hot machines and maximum task time versus median. Add an elapsed-time frame as a separate experiment with explicit tie semantics.

```sql
WITH history AS (
  SELECT cid, sid,
         SUM(CASE WHEN severity_id >= 4 THEN 1 ELSE 0 END) OVER (
           PARTITION BY cid, sid ORDER BY eventtime, eventid
           ROWS BETWEEN 99 PRECEDING AND CURRENT ROW
         ) AS recent_high
  FROM events
)
SELECT cid, sid, MAX(recent_high) AS peak_high
FROM history GROUP BY cid, sid
```

Choose the severity rule from the populated domain and exclude sentinel codes if the result is to be interpreted as a severity alert. For the benchmark the condition above is a numeric threshold.

### Q22 · Can ordinary text processing stay efficient?

Use file activity and select a real extension or path fragment from the input. Check selectivity, nulls and case conventions. Pin ASCII patterns with no wildcard characters in the literal fragment. Measure an anchored prefix, a contains pattern and an equivalent regex on identical strings where semantics agree.

```sql
SELECT LOWER(file__name) AS filename, COUNT(*) AS occurrences
FROM events
WHERE eventtype = 'file_activity' AND file__path LIKE :pattern
GROUP BY LOWER(file__name)
HAVING COUNT(*) >= 2
ORDER BY occurrences DESC, filename ASC
LIMIT 100
```

## Proposed queries beyond the current snapshot

Q23–Q28 benefit from independent tables or an explicit version history.
Q29 and Q30 can start on the existing data after defining tolerances and
grouping semantics. Give each query its own fixture, result checks and saved
parameters. Check the final execution plan to learn which optimizations ran.

| ID | Query | What to check |
|---|---|---|
| Q23 | Join events to a small machine inventory | Broadcast choice, build size and one inventory match per known machine |
| Q24 | Select events for an inventory group | Runtime filtering, dynamic partition pruning and agreement with an equivalent literal filter |
| Q25 | Join events with a large enrichment table by event ID | Shuffle volume, hash or sort-merge strategy, memory and spill |
| Q26 | Repeat a many-to-one join with hot keys | Adaptive skew handling, largest partition and slowest tasks |
| Q27 | Left join inventory to events, including machines with no events | Outer join semantics, unmatched counts and null handling |
| Q28 | Use `ROW_NUMBER()` to select the latest enrichment per event | Distributed sorting, deterministic version tie breakers and deduplication |
| Q29 | Estimate distinct machines and the 95th percentile of event rates | Approximation error against exact results, memory and CPU |
| Q30 | Roll up events by customer, class and time with `GROUPING SETS` | Subtotals against independent aggregates, grouping indicators and nulls |

Q31–Q48 add multi-table and temporal joins, complex data, a full sort, set
operations and a correlated scalar subquery. Q49–Q53 check
[Parquet page skipping](local-analytics.md#parquet-page-indexes) in local Trino
with a matched unsorted control and a wide MAP read. [Q54 and Q55](local-analytics.md#early-stopping-and-domain-watchlists)
cover early stopping without ordering and large literal domain lists at fixed
selectivity. [Q56](local-analytics.md#cte-reuse-and-materialization) compares
two references to a shared aggregate with separate inline subqueries and
a partition-wide window. The [window suite](local-analytics.md#window-functions)
also covers row and time frames, sort sharing, rank ties and skew.
[Q57, Q60 and Q61](local-analytics.md#boolean-predicates-and-set-operations)
exercise null-aware Boolean rewrites, full outer joins and the distinct and
duplicate-preserving forms of intersection and difference.
Decimal and floating-point expressions and distributed behavior at scale
remain open.

## What needs a new fixture or adapter

| Priority | Extension | Design and acceptance check |
|---|---|---|
| 1 | Time and tenant pruning | Create a separate multi-day profile with many customers per bucket, stable machine identities and disjoint event IDs. Allow events across hour boundaries. Run the same narrow summary over 10 minutes, one hour and a day, aligned and straddling a boundary. Include hot and typical tenants. Compare planned versus opened files, bytes and result counts. |
| 1 | Multi-table filtering | Persist a machine inventory keyed by customer and machine. Filter by a tag found only in the inventory, then semi-join to events. Use rare and common tags, compare with the equivalent literal key filter and test a left join with unmatched machines. Record build size, distribution, runtime filters, rows entering the join and exchange bytes. |
| 1 | Reads after changes | Replay the [CDC proposal](cdc-benchmark-proposal.md) on an isolated target. Track a cohort of inserted, updated, deleted and unchanged IDs. Check versions and payloads at specific snapshots and after maintenance. Include the same broad rollup at every checkpoint. Gate each reader on actual delete handling. |
| 2 | Planning and metadata | Vary manifest count with the data files held fixed. Separately vary file count with rows fixed. Measure planning, time to first task, catalog calls, manifests read, splits and data bytes. Keep inventory queries separate from the user query. |
| 2 | Skew, shuffle and spill | Materialize independent large event and enrichment tables joined on a unique event key. Separately create a skewed many-to-one join using an observed hot key. Verify multiplicity, build bytes and the actual join plan. Record task tails, busiest partition, peak memory and spill. A broadcast or a no-spill outcome is useful evidence. |
| 2 | Nested data | Represent the same values in a scalar, MAP, typed struct and array of structs. Retrieve a single leaf, filter on an array element, then aggregate expanded values. Test null, empty, missing and malformed inputs explicitly. Compare leaf reads with full-object reads. |
| 2 | Evolving data | Append across a field rename, an optional addition, a type widening and a partition-spec change. Read old and mixed files, plus historical snapshots. Assert field identity, old-row nulls and exact boundary counts. |
| 3 | Analytics extensions | Try conditional rollups with GROUPING SETS, approximate distinct and p95, and UNION ALL followed by version-based deduplication. Use exact references and agreed error tolerances for approximate results. For ordered output verify order directly or include a computed ordinal. |

Size the history fixture from **rows per machine and bytes per occupied partition**. Stretching a fixed 200 GiB across many hours and the same two 16-way bucket transforms can turn a pruning experiment into a small-file experiment. Publish the observed distribution, and keep a separate deliberate small-file case. Vary one factor at a time.

## The first publishable comparison

1. **Freeze the input.** Use the existing [fixed session count option](../dataset-generator/src/main/java/dev/sparkbench/dataset/Generator.java) for future regenerable scale factors. Pin seed, calibration, generator version, target bytes and other generation settings too. Store logical fingerprints, physical file inventory, snapshot mapping, parameter values, rendered SQL and expected outputs. A physical byte target alone can admit different row counts. Use the same physical files for all readers in a given case.
2. **Compare three layouts.** Produce small-file, bin-packed and sorted states from the same rows. If the original small files were retired, use a fresh isolated fixture for this comparison. Check row counts and all-column fingerprints outside timing, recording that these checks are probabilistic. Change the current [sorted-only check](../scripts/benchmarks/run-map-select.py) to allow an explicitly named, validated state. Keep snapshot pinning in every adapter.
3. **Run a short panel.** Start with Q01, Q07, Q09/Q10, Q16, Q17 and Q21. Save first execution and at least five measured repeats as separate samples. Rotate query order by seeded round. Apply identical preflight and parameter preparation before each engine's measurements. Avoid cold-cache claims when metadata checks or calibration have already touched the table.
4. **Report break-even.** With fixed resources, divide additional maintenance cost by average savings per query for a declared query mix. If sorting costs 600 more worker-seconds than bin-packing and saves 3 worker-seconds per query, it breaks even at 200 queries. If savings are zero or negative, report no break-even. For a cost comparison also include coordinator time, object requests and storage over the retention interval. These numbers illustrate the method.
5. **Add a changing table.** Measure bulk load and append separately, then query at baseline, after a fixed update log and after compaction. Compare copy-on-write, merge-on-read with position deletes and merge-on-read with deletion vectors where supported. Compare the updated state with a clean rewrite of those same live rows to measure the read penalty. A comparison with the older baseline alone also includes data growth. Include reader-visible freshness and committed-snapshot correctness. Keep the existing local recovery smoke separate from distributed results.
6. **Measure contention.** Run the same query mix with 1, 4 and 16 clients, then with one scheduled writer. Publish throughput, p50/p95 with sufficient observations, queue delay, errors, deadline misses and the snapshot observed. Include the offered arrival rate. Keep a separate scale-out test with a fixed input as node count changes. Match node counts and CPU limits across engines at each point.

## Public results

| Comparison | Primary measures |
|---|---|
| Queries | Relative latency, CPU, files and bytes read |
| Ingestion | Rows/s, GiB/s and commit latency |
| Maintenance | Rewrite throughput, write amplification and cost |
| Mutable tables | CDC latency, freshness and read degradation |
| Concurrency | Queries/s, p95 latency and failure rate |

- **Use two clocks.** Define the primary engine interval from statement submission inside the cluster through result consumption, including planning. Also display end-to-end client time. Keep raw counters in their original units. The [Q15 report](reports/q15-late-materialization-2026-12-08.md) uses 13.92 s for Trino server time, while the [adapter](../scripts/benchmarks/trino-select.py) summarizes client time. Its two reported client times average 17.87 s. Relative to the 76.54 s Spark driver time, the choice gives 5.5× or 4.3×. These are different boundaries.
- **Define validation by output.** The current order-independent SHA sums check the contents of unordered results probabilistically. A bounded top-N can be checked against an ordered list. Floating-point, decimal and sketch outputs need explicit contracts. The Trino fingerprint function has a restricted type list. Use independent tiny fixtures with expected answers so agreement with one engine is only one part of correctness.
- **Separate sink cost.** Spark consumes JVM rows and Trino uses SQL hashing. Keep the sink in the measured interval and disclose it. Favor small, useful outputs for operator tests and retain full materialization as a dedicated workload. Keep executed plans and runtime evidence of native execution and fallback.
- **Make the unit of comparison explicit.** Save one portable record per execution with suite version, case and parameters, data and layout identity, engine build, resources, cache policy, FileIO, compression, time boundaries, raw sample, verdict and plan reference. Use a public allowlist. Include unsupported, incorrect, timeout and failed cells. Rank only correct, complete runs within a comparable track. Show separate read, write, maintenance and mixed-load views.
- **Make a new engine easy to add.** Supply a small public fixture, dialect-specific SQL where needed, a per-table snapshot map and expected outputs. The [current translation](../scripts/benchmarks/trino-select.py) assumes one table and snapshot. The [SQL tests](../scripts/tests/test-select-sql.py) require unique primary feature names. Allow multiple cases per feature and score each family once to avoid overweighting parameter sweeps.

The [ClickBench SQL](https://raw.githubusercontent.com/ClickHouse/ClickBench/main/clickhouse/queries.sql) offers useful examples of small comparative probes, and [LST-Bench](https://github.com/microsoft/lst-bench) provides a model for coordinating sessions and phases. A short repeatable read panel across named Iceberg states would connect these ideas directly to this repository.

# Reader diagnostics

Use the [query catalog](query-catalog.md) to find the standard SQL and the
[controlled comparisons](query-catalog.md#controlled-comparisons) for each diagnostic.

Use these experiments to ask how much work a reader does for a small result.
The [local analytics launcher](local-analytics.md#choose-a-suite) reuses the
existing sorted Iceberg snapshots. The smoke fixture has 10,000 rows. The
Python reference is bounded to 50,000 rows. No cloud services are involved.

## Run locally

Start with a new directory. Keep the same warehouse for the second run.

```bash
python3 scripts/benchmarks/local-analytics.py --output build/analytics/readers \
  --suite selective-decoding --suite nested --suite storage --trace-reads

python3 scripts/benchmarks/local-analytics.py --output build/analytics/readers --phase queries \
  --suite selective-decoding --suite nested --vectorized
```

For a timing comparison, keep tracing **off** on both runs and change just one
setting. `--vectorized` requests Iceberg vectorization. Look at each physical
scan's `columnar` flag and read schema to see which plans changed. Direct
Parquet and Iceberg reads have separate settings. Trino off/on execution
remains specific to [Q49–Q53](local-analytics.md#parquet-page-indexes).

Every case gets rendered SQL, an executed plan and a fingerprint.
[Q54](query-catalog.md#q54-any-100-events-for-a-customer) validates the actual
subset returned by the timed action. Different runs may choose different events.
Preparation, calibration, file inspection and validation are outside the timed
SQL and result sink. Returning wider rows increases the cost of the sink.
For wide reads the existing digest consumes the complete MAP. The reference
checks scalar values and shares the opaque payload digest. Q51 and its Q52
control instead compare canonical MAP JSON to independently decoded values.

## Read the evidence

Start with the run's `status.json`, `summary.json` and `case-medians.csv`.
Use `diagnostics.csv` for the individual measurements behind each median.
`diagnostics.json` joins each fingerprint and physical scan schema to the
lightweight task counters for that execution. A blank optional CSV field means
the counter does not apply or was unavailable.

| Evidence | Meaning |
|---|---|
| `wallSeconds`, `planningSeconds`, `taskSpanSeconds`, `otherSeconds` | [Elapsed time and its components](local-analytics.md#adaptive-repetitions-and-timing). The task span includes gaps between stages. Compare it with executor CPU and bytes read to investigate a slow scan. |
| `outputRows` | Rows consumed by the sink. For a count query the output has one row even if the predicate matched zero events |
| `totalScans`, `subqueryScans` | Distinct physical scan nodes, including the subset inside subqueries such as dynamic partition pruning. Check `scans[].subquery` in the JSON report. These are plan counts, independent of file opens. |
| `aggregateNodes` | Hash, object-hash and sort aggregates in the physical plan. Partial and final aggregates count separately. |
| `sqlBytes`, `policyThresholds`, `branchCount`, `unionNodes` | Rendered SQL bytes for Q55, Q62 and Q63, number of Q62 thresholds, number of requested Q63 branches and observed physical union operators. One union can have many children. See the [planning cases](local-analytics.md#large-sql-and-many-branch-unions). |
| `windowNodes`, `sortNodes`, `shuffleExchanges` | Counts of Spark window, sort and shuffle exchange operators. Inspect their keys to identify shared orderings. A local sort can occur without a shuffle. |
| `windowPartitions`, `largestWindowRows` | Number of logical Q59 groups and size of the busiest group, computed independently from the pinned network events. Check actual task skew separately. |
| `reusedExchanges`, `reusedSubqueries`, `cacheScans` | Spark reuse operators and scans of cached relations. Check which intermediate each operator serves before claiming [CTE reuse](local-analytics.md#cte-reuse-and-materialization). |
| `matches`, `matchingMapPages`, `valuePageBytes` | Calibrated matching events, aligned MAP pages containing them and compressed MAP value data page sizes. These describe the layout, even for an ID-only projection |
| `localCalls`, `localBytes`, `localUniqueBytes` | Hadoop Parquet stream read calls that returned bytes, their total bytes and the union of byte ranges per file, including footers |
| `localMapValuePagesTouched`, `localMapValuePageBytes` | Pages with any overlap and unique bytes overlapping the MAP value data pages. Available with a MAP page inventory and traced MAP reads |
| `inputBytes`, `executorCpuNs`, shuffle, spill and memory columns | Spark task counters. CPU includes SQL, conversion and result consumption. The memory field is the largest task peak |
| `scans[].readSchema` and `scans[].columnar` in JSON | Fields requested by each physical scan and whether the scan supports columnar output in that plan |

The opt-in [local stream trace](../benchmarks/src/main/java/dev/sparkbench/benchmarks/LocalReadTrace.java)
records half-open ranges in `*-reads.json`. It wraps Hadoop's local Parquet
input streams only during each measured statement. It changes the stream
implementation, disables the local Hadoop file-system cache for this Spark
process and adds overhead. Reads can include prefetching and repeated ranges.
A range can touch a page without the reader decompressing it. Zero captured
bytes for an individual case means the tracer observed no such reads.
The launcher rejects an entirely empty trace across the run.

**Decode counts remain unknown.** These measurements cannot establish the
number of values decoded, pages decompressed, decoder CPU, physical disk
traffic or remote object requests. The `unavailable` list names these gaps.
The distributed suite runs locally to exercise SQL plans. Check exchanges,
observed joins, shuffle and spill before drawing conclusions. A single JVM
cannot establish network cost, multi-node scaling or performance at 1 TiB.

## Selective decoding

The [parameterized variants](../scripts/benchmarks/analytics_diagnostics.py)
add 31 cases to 19 standard cases, for 50 in `selective-decoding`.
Q17 now contributes twelve standard lookups across three customers.
The original Q09 count, Q10 payload and Q15 absent-ID checks remain.

| Comparison | Controlled change |
|---|---|
| Q09/Q10 `sweep-*` | Central ranges on unsorted event IDs select 0%, 0.01%, 0.1%, 1%, 10% and 100%. For each interval consume IDs alone, IDs with full MAP digest, then all scalar fields plus the digest |
| Q09/Q10 `per-page-*` | Select 1, 10, 50 and 100 rows per full page. Each case has an ID-only control and a MAP projection |
| Q51 and Q52 `payload` | Compare equal match counts and identical projections for clustered and scattered matches. Predicates, files and payload sizes also differ |
| Q19 `keys`, base and `wide` | Select the same latest 100 events for one customer using two, four or all fields. Check complete ordering, including the event-ID tie breaker |
| Q08 `scalar-first` and `regex-first` | Reverse the SQL order of a calibrated numeric predicate and a command regex. The optimizer may produce identical plans |

The sweep uses actual sorted ID ranks to set inclusive bounds. For zero
matches it uses an open interval between adjacent IDs. There is no constant
false predicate. One basis point (`1bp`) is 0.01%. At least 10,000 distinct
IDs are required. The reference checks the selected keys and projected values.

For the density test, Spark collects the actual Iceberg file paths and row
positions. [Parquet inspection](../scripts/benchmarks/analytics_pages.py)
reads both MAP key and value offset indexes. The runner checks page alignment,
row counts and position coverage before constructing a predicate on `_file`
and `_pos`. Only consecutive full 100-row pages from the beginning of each
file are eligible. Partial tails are excluded. The same eligible pages contain
matches at all four densities. This is a physical-position diagnostic. The
separate ID sweep exercises predicates on stored scalar data.

Inspect `page-index-pages.json`, `payload-geometry.json` and
`payload-locality.json` for offsets, page sizes, per-file cutoffs and matching
page counts. This experiment uses the smoke profile's page sizing. The large
profiles are unchanged.

## Nested-field pruning

In addition to the 40 existing Q35–Q44 cases, Q35 compares the existing domain
leaf to all five logical HTTP fields and compares header names to full
name/value structs. All four representations use a common reference derived
from the MAP values, including missing and empty arrays. The full HTTP
projection covers the five promoted fields and excludes unrelated attributes.
Inspect the scan schema for nested child pruning. MAP lookup, VARIANT
extraction and native struct reads use different physical paths.

## Storage controls

The [storage suite](../scripts/benchmarks/analytics_storage.py) retains Q16–Q18.
A metadata case sums live data-file record counts at the pinned snapshot and
checks the count against the reference events. This smoke fixture has no
deletes. Data-file record counts alone would be insufficient on a table with
delete files.

The runner creates three run-local, single-row-group ZSTD Parquet copies of
event ID, event type and severity. It checks all three fingerprints against
the source, verifies that probes fall within row-group statistics and inspects
the encoded pages and Bloom membership before executing the lookup pairs.

- Compare a present and an absent event ID with and without an event-ID Bloom filter.
- Compare a present and an absent event type with and without event-type dictionary encoding.

The controls live in `run-*/storage/` with the inventory in
`storage-controls.json`. They use Spark's direct Parquet reader. The pinned
Iceberg tables stay unchanged. Filter presence alone cannot establish reader use.

## Local validation on 14 December 2026

These counts predate the [revised fixture and SQL](analytics-observations.md).
The current full selection with all three diagnostic suites has 181 cases.
The measurements below describe the earlier queries and inputs.

Spark 4.1.4 with Iceberg 1.12.0, ZSTD and Iceberg vectorization disabled
validated the original 142 cases twice using the same tagged 10,000-event fixture.
All 180 original fingerprints agreed with the previous untraced full run.
A later traced run validated all 149 cases after adding Q54 and Q55. All
142 shared cases matched the earlier fingerprints and stream totals.
[Q54 and Q55](query-catalog.md#limits-and-watchlists) also passed two targeted
repetitions alongside Q19 and Q46.

The expanded suite passed 168 traced cases on the same fixture. All 152 cases
from the preceding run retained their fingerprints and stream byte totals.
The 20 standard cases for Q21 and Q56–Q61 also passed two targeted repetitions.
See the [window, Boolean and set comparisons](local-analytics.md#window-functions).

The following local stream counts repeated exactly. Bytes include metadata
and all projected columns. The page columns refer only to MAP values.

| Case | Matching events | Pages containing matches | Pages touched | Stream bytes |
|---|---:|---:|---:|---:|
| Q17 point lookup, event ID only as predicate | 1 | 1 | 27 | 7,549,225 |
| Q51 clustered payload | 13 | 1 | 51 | 11,781,385 |
| Q52 scattered payload | 13 | 11 | 102 | 25,187,388 |
| Q10 empty ID interval with MAP | 0 | 0 | 102 | 25,192,017 |
| Q10 one row per full page with MAP | 98 | 98 | 102 | 25,192,017 |
| Q10 all rows per full page with MAP | 9,800 | 98 | 102 | 25,192,017 |
| Q19 latest IDs and timestamps | 100 | 25 | 0 | 351,555 |
| Q19 latest full rows | 100 | 25 | 78 | 24,278,296 |

The ID-only density controls touched zero MAP value pages. Every MAP density
variant touched all 102 pages, including the four partial tails. These data
show how much the file-system interface returned. They leave open how many
values were decoded from those bytes.

On the direct Parquet copies, the absent-ID lookup dropped from 221,836 to
18,185 stream bytes with a Bloom filter. The matching ID increased from 221,836
to 238,253. The absent event type dropped from 221,803 to 1,979 bytes with
dictionary encoding. All probes were inside row-group bounds.

Spark requested only the header name in the nested names case and both name
and value in its control. Both returned 244,189 stream bytes. A separate
untraced run requested vectorization for the 94 selective and nested cases.
All results matched the row-based run. Only 33 cases showed a columnar scan
in the physical plan.

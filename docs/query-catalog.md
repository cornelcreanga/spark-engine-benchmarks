# Lake analytics query catalog

**63 default queries · 129 standard cases · 52 additional diagnostic cases · [25 opt-in queries](#opt-in-query-cases)**

Use this guide to choose a workload, understand its result and decide what
evidence would support an optimization claim. Each standard entry explains the
optimization, an efficient plan and what the closest query changes. It also
includes three review questions, a measured example and the SQL template.
Query IDs stay fixed when the filter, projection or storage layout changes.

## Opt-in query cases

Select [these suites](local-analytics.md#opt-in-queries) or individual IDs
with `--query-ids`. The [registry](../sql/select/analytics-extended.json) defines
the executable SQL. The [design notes](select-benchmark-proposals.md#proposed-analytics-queries)
include example SQL and further experiments. Case counts below use the
10,000-event fixture with both customer buckets and all four event layouts.

| ID | Cases | What to compare |
|---|---:|---|
| Q64 | 2 | Latest ten events per machine versus full row numbering. Break equal timestamps by event ID. |
| Q65 | 2 | Top ten destination ranks versus all ranks. Keep ties at the cutoff. |
| Q66 | 6 | Dynamic pruning on and off versus a literal filter for each cohort. Inspect buckets read. |
| Q67 | 4 | Runtime Bloom filtering on and off at two enrichment selectivities. |
| Q68 | 2 | Group file events by machine, then include the path. Measure aggregate state. |
| Q69 | 1 | All DNS and contact pairs within five seconds on a machine. Exclude the upper endpoint. |
| Q70 | 9 | Compare `NOT IN`, `NOT EXISTS` and anti joins with null, non-null and empty builds. |
| Q71 | 4 | Reverse inventory and enrichment selectivity and vary the written join order. Inspect the physical order. |
| Q72 | 1 | Number sessions with lag and a running sum. A gap of exactly 30 seconds stays in the session. |
| Q73 | 2 | Contact pairs per machine-minute versus the grouped `n*(n-1)/2` calculation. |
| Q74 | 4 | Three distinct aggregates together and individually. Check null paths. |
| Q75 | 8 | Literal lists versus semi joins for three list sizes and one higher hit rate. |
| Q76 | 2 | Collect unique paths and duplicate-preserving lists by customer. |
| Q77 | 4 | Expand categories alone or with HTTP headers on MAP and NESTED. |
| Q78 | 2 | JSON paths versus a typed first-header lookup. Compare names and total value lengths. |
| Q79 | 2 | Exact and approximate HTTP latency at p50 and p95. |
| Q80 | 2 | Rank wide event rows versus joining back the winning enrichment version. |
| Q81 | 1 | Join inventory and risk scores, group by minute and detect five-minute bursts. |
| Q82 | 9 | Compare 15, 30 and 60 scalar subqueries with conditional aggregates and repeated counts. |
| Q83 | 2 | Combine correlated existence tests with OR or one membership filter. |
| Q84 | 1 | Rank destinations within a rollup while keeping subtotal levels separate. |
| Q85 | 2 | Carry forward sparse DNS and contact totals versus a combined minute stream. |
| Q86 | 1 | Join six tables with time bounds, optional enrichment and multiple versions. |
| Q87 | 1 | Rank outbound share and sample deviation separately. Round to ten and three decimal places respectively before ranking. |
| [Q88](local-comparison.md#q88-large-skewed-join) | 2 | Join a wide event payload using unique keys or route 51 of 256 UUID prefixes to one fallback key. Check shuffle splits, longest task and spill. |

## Find a query

| Workload | Jump to a query |
|---|---|
| [Event analytics](#event-analytics) | [Q01](#q01-event-counts-by-minute) · [Q02](#q02-most-frequently-launched-executables) · [Q03](#q03-machines-contacting-each-destination) · [Q04](#q04-process-launches-with-network-activity) · [Q05](#q05-change-in-activity-between-observed-minutes) · [Q06](#q06-two-attribute-lookups-in-one-scan) · [Q07](#q07-wide-customer-read) |
| [Filtering and correlation](#filtering-and-correlation) | [Q08](#q08-command-line-regex-rules) · [Q09](#q09-selective-count-without-a-payload) · [Q10](#q10-payloads-for-the-selective-count) · [Q11](#q11-rare-powershell-command-matches) · [Q12](#q12-launches-without-a-network-contact) · [Q13](#q13-attribute-occurrences-after-expansion) · [Q14](#q14-launch-dns-and-network-correlation) · [Q15](#q15-absent-event-with-a-wide-payload) |
| [Scans and projections](#scans-and-projections) | [Q16](#q16-metadata-and-numeric-scan-baselines) · [Q17](#q17-point-lookup-with-progressively-stronger-filters) · [Q18](#q18-projection-width) · [Q19](#q19-latest-events-for-a-customer) · [Q20](#q20-two-exact-distinct-counts) · [Q21](#q21-peak-severity-in-a-rolling-window) · [Q22](#q22-recurring-filenames) |
| [Joins and aggregations](#joins-and-aggregations) | [Q23](#q23-events-by-inventory-department) · [Q24](#q24-events-on-critical-machines) · [Q25](#q25-event-enrichment-by-id) · [Q26](#q26-skewed-classification-join) · [Q27](#q27-machines-with-no-early-events) · [Q28](#q28-latest-enrichment-version) · [Q29](#q29-approximate-machine-count-and-activity-percentile) · [Q30](#q30-minute-rollups-with-grouping-sets) · [Q31](#q31-http-events-joined-to-two-dimensions) · [Q32](#q32-join-with-aligned-event-id-buckets) · [Q33](#q33-critical-machines-through-a-semi-join) · [Q34](#q34-department-at-event-time) |
| [Complex data](#complex-data) | [Q35](#q35-http-leaf-and-nested-field-pruning) · [Q36](#q36-http-domain-filter) · [Q37](#q37-category-membership) · [Q38](#q38-filter-and-transform-header-arrays) · [Q39](#q39-expand-and-group-http-headers) · [Q40](#q40-reduce-headers-inside-each-event) · [Q41](#q41-group-by-domain-and-user-agent) · [Q42](#q42-selective-http-payload-retrieval) · [Q43](#q43-join-expanded-headers-to-known-domains) · [Q44](#q44-domains-with-the-most-distinct-urls) |
| [Ordering and set operations](#ordering-and-set-operations) | [Q45](#q45-network-byte-totals) · [Q46](#q46-global-event-ordering) · [Q47](#q47-deduplicate-overlapping-event-sets) · [Q48](#q48-http-latency-above-each-customers-average) |
| [Parquet page indexes](#parquet-page-indexes) | [Q49](#q49-file-activity-for-one-busy-machine) · [Q50](#q50-narrow-time-interval-on-the-same-machine) · [Q51](#q51-full-map-for-the-time-interval) · [Q52](#q52-equal-selectivity-on-unsorted-ids) · [Q53](#q53-disjoint-machine-ids) |
| [Limits and watchlists](#limits-and-watchlists) | [Q54](#q54-any-100-sparse-events) · [Q55](#q55-large-domain-watchlists) |
| [Common table expressions](#common-table-expressions) | [Q56](#q56-cte-reuse-and-materialization) |
| [Predicates, windows and reconciliation](#predicates-windows-and-reconciliation) | [Q57](#q57-overlapping-predicates-and-nulls) · [Q58](#q58-sharing-window-sorts) · [Q59](#q59-running-traffic-totals-under-skew) · [Q60](#q60-full-outer-machine-reconciliation) · [Q61](#q61-intersection-and-difference) |
| [Large SQL and many-branch unions](#large-sql-and-many-branch-unions) | [Q62](#q62-expanded-risk-policies) · [Q63](#q63-many-branch-union-all) |

## Choose a comparison

| Question | Run together | What to hold constant |
|---|---|---|
| What does expanding a rule cost? | [Q62](#q62-expanded-risk-policies) compact and expanded | Keep both joins, machine population, thresholds and all output columns fixed. Compare with [Q55](#q55-large-domain-watchlists) for large literal lists. |
| How much work do repeated branches add? | [Q63](#q63-many-branch-union-all) with 1, 8 and 32 branches | Keep the same customer and event class pairs. Compare planning, scan counts, bytes and task counts. |
| Does naming a shared aggregate save work? | [Q56](#q56-cte-reuse-and-materialization) `base`, `subqueries` and `window` | Keep the result fixed. Use `filtered` separately to test predicate pushdown. |
| Can several functions share a sort? | [Q58](#q58-sharing-window-sorts) `base` and `reverse` | Keep the same network events and the same two neighbors. Reverse both ordering keys to preserve ties. |
| Which machines appeared in both halves of the hour? | [Q60](#q60-full-outer-machine-reconciliation) and [Q61](#q61-intersection-and-difference) | Match the intersection to rows with both counts present and the difference to first-half-only rows. |
| Can grouped counts stay in one customer bucket? | [Q01](#q01-event-counts-by-minute) and [Q30](#q30-minute-rollups-with-grouping-sets) | Read the same three columns and check [Q30](#q30-minute-rollups-with-grouping-sets) level 0 against [Q01](#q01-event-counts-by-minute). Compare hash exchanges and shuffle bytes. |
| What does adding a DNS branch cost? | [Q04](#q04-process-launches-with-network-activity) and [Q14](#q14-launch-dns-and-network-correlation) | Compare the shared identity keys and network counts. [Q14](#q14-launch-dns-and-network-correlation) also tightens the time window. |
| How does exact distinct aggregation change the plan? | [Q01](#q01-event-counts-by-minute), [Q03](#q03-machines-contacting-each-destination) and [Q20](#q20-two-exact-distinct-counts) | Inspect the grouping and exchange keys. Input scope and group counts vary, so these are different workloads. |
| Are two IN predicates testing the same work? | [Q53](#q53-disjoint-machine-ids) and [Q55](#q55-large-domain-watchlists) | For [Q53](#q53-disjoint-machine-ids) toggle the page index on the same scan. For [Q55](#q55-large-domain-watchlists) vary list size within a layout and keep the hits fixed. |
| Can the reader stop after finding enough rows? | [Q54](#q54-any-100-sparse-events) and [Q19](#q19-latest-events-for-a-customer) | Q54 accepts any 100 sparse matches. Q19 needs the latest 100 events for one customer. |
| How much does a long literal list cost? | [Q55](#q55-large-domain-watchlists) at three list sizes | Keep the ten matching domains fixed. Compare sizes within each layout before comparing layouts. |
| Does the reader avoid fetching rejected payloads? | [Q09](#q09-selective-count-without-a-payload) and [Q10](#q10-payloads-for-the-selective-count), then [Q15](#q15-absent-event-with-a-wide-payload) | First use the same predicate. Treat the absent ID as a separate test. |
| How expensive is a wider row? | [Q07](#q07-wide-customer-read), [Q18](#q18-projection-width) and [Q19](#q19-latest-events-for-a-customer) | Compare widths inside each fixed row set. Use identical ordered winners for Top N. |
| Do aligned buckets save a shuffle? | [Q25](#q25-event-enrichment-by-id) and [Q32](#q32-join-with-aligned-event-id-buckets) | Match the result and count event-ID exchanges separately from final aggregation. |
| Does a semi join change the work? | [Q24](#q24-events-on-critical-machines) and [Q33](#q33-critical-machines-through-a-semi-join) | Use the same region and the same unique inventory. |
| Does reading fewer nested fields help? | [Q35](#q35-http-leaf-and-nested-field-pruning), [Q36](#q36-http-domain-filter) and [Q42](#q42-selective-http-payload-retrieval) | Compare the same logical case across layouts. Compare count and payload for the same domain. |
| Can the engine reduce an array without expanding it? | [Q39](#q39-expand-and-group-http-headers) and [Q40](#q40-reduce-headers-inside-each-event) | Compare character totals across all groups, then inspect generated rows and shuffle. |
| Does the page index save I/O? | [Q49](#q49-file-activity-for-one-busy-machine) through [Q53](#q53-disjoint-machine-ids) | Compare off and on within each query. Then compare [Q51](#q51-full-map-for-the-time-interval) with the [Q52](#q52-equal-selectivity-on-unsorted-ids) payload control. |

## How to read an entry

Start with **Optimization under test** to see what work the engine might
avoid. **Efficient plan** describes one way to do that. Operator names
follow the saved Spark plans where appropriate. Different engines may
achieve the same result with different operators. **Why this query**
identifies the closest comparison and explains when their results can differ.

Check the returned values first. Then use the physical plan to identify the
strategy and runtime counters to measure the work. For example, a scan
filter alone cannot establish that the reader skipped data. The examples use two generations of the small fixture. Compare measurements
only when the input revision, vectorization setting and timing policy match.

**Where the examples come from.** Q04, Q11, Q14, Q17, Q22, Q31 and Q60–Q63
use the [revised 10,000-event fixture](analytics-observations.md) with vectorized
Iceberg reads enabled. The direct Parquet controls and other examples describe
the original 14 December 2026
[local validation](reader-diagnostics.md#local-validation-on-14-december-2026)
with 10,000 synthetic events, Spark 4.1.4, Iceberg 1.12.0 and Iceberg
vectorization disabled. Unless a layout is named, the event source is MAP.
The [page-index examples](local-analytics.md#parquet-page-indexes) use Trino
484. The numbers illustrate this fixture. Use your own run's reference
values and plans when data volume, layout or engine changes.

- **Stream bytes** are bytes returned through local Hadoop Parquet streams,
  including metadata and repeated reads. **Shuffle bytes** measure data
  redistributed between Spark stages. A local shuffle does not measure network traffic.
- **Matching pages** contain at least one selected event. **Touched pages**
  overlap a traced read, even if the reader requested only part of a page.
  These observations leave individual value decoding unmeasured.
- **Trino input positions** count physical input rows at the scan. Compare
  them with indexes off and on for the same query. Trino physical input
  bytes and Spark stream bytes have different measurement boundaries.

### Running and comparing cases

- **Suites.** Every ID belongs to `full`. Each entry lists the other [named suites](local-analytics.md#choose-a-suite) that select it. `core` contains 25 IDs and 53 standard cases. Adding `page-index` gives 30 IDs and 58 cases. Only the corresponding diagnostic suite activates its extra variants.
- **SQL.** Expand a query to see its Spark template from [Q01–Q15](../sql/select/queries.json) or [Q16–Q63](../sql/select/analytics-v1.json). Braces mark substitutions. The launcher supplies pinned table references, fields, expressions and quoted literals. Use the rendered `Qxx-layout-case.sql` files for a particular run.
- **Input.** The [ten tables](../sql/schema/analytics-v1.sql) cover one hour of synthetic OCSF events. Event tables use customer buckets and sort by `eventtype, cid, sid, eventtime`. The local fixture has two buckets. The larger profiles use 50. The default customer owns the busiest machine. The common time window covers the first ten minutes, excluding the end.
- **Correctness.** Start with `status.json` and `query-validation.json`. Compare fingerprints only when the projected values are identical. Ordered queries have an additional order check. Q29 uses explicit error tolerances. Q54 checks each returned row because different subsets can be valid. An aggregate can emit one output row even when zero input rows matched.
- **Performance.** Use [case medians](local-analytics.md#adaptive-repetitions-and-timing) for comparisons, `diagnostics.csv` for per-execution metrics, `diagnostics.json` for read schemas and `*.plan.txt` for physical operators. Timings include consuming and hashing all results. Task input, local stream bytes and engine-specific counters have different scopes. Optional `--trace-reads` records byte ranges. Page contact cannot establish which individual values were decoded.

[Controlled comparisons](#controlled-comparisons) · [Run the queries](#run-the-queries) · [Measurement guide](reader-diagnostics.md)

## Event analytics

A customer is identified by `cid`, a machine by `sid` and an event by `eventid`. Process IDs can recur. Include both customer and machine when correlating processes.

### Q01 Event counts by minute

`smoke` · `core` · 1 standard case

Count events for each customer, event type and observed minute.

**Purpose** — Establish a baseline for counting events by minute when all rows of a group can stay in one task.

**Optimization under test** — Partition-aware aggregation. Every group includes `cid`, so all its rows belong to one customer bucket.

**Efficient plan** — Read only `cid`, `eventtype` and `eventtime`. If the scan keeps each bucket together, partial and final `HashAggregate` can run without an intervening `Exchange`. Check both the plan and shuffle bytes.

**Why this query** — [Q30](#q30-minute-rollups-with-grouping-sets) includes these exact groups at level 0 and adds three rollups. Q01 isolates the single-level cost. [Q03](#q03-machines-contacting-each-destination) groups across customers and needs distinct machine counts.

**What are we looking for?**

- **How much can each task combine locally?** Look for a partial count before the final aggregation. Repeated keys within a task give it more opportunities to combine rows.
- **Does grouping by customer keep the work local?** Check the exchange keys and shuffle bytes. Compare [Q30](#q30-minute-rollups-with-grouping-sets), which also needs totals across customers.
- **Do the minute counts add up to the number of input events?** A mismatch suggests lost or duplicated rows.

**Local example** — Spark grouped 10,000 events into 3,338 rows with no exchange. [Q30](#q30-minute-rollups-with-grouping-sets) read the same columns from the same snapshot. Adding subtotals introduced a hash exchange even though the scan volume stayed constant.

| Local Spark measure | Q01 minute counts | [Q30](#q30-minute-rollups-with-grouping-sets) grouping sets |
|---|---:|---:|
| Event scans | 1 | 1 |
| Stream bytes | 264,748 | 264,748 |
| Grouping levels | 1 | 4 |
| Hash exchanges | 0 | 1 |
| Shuffle bytes written | 0 | 29,866 |
| Output rows | 3,338 | 3,559 |

<details>
<summary>SQL template</summary>

```sql
SELECT cid, eventtype, date_trunc('minute', eventtime) AS minute, count(*) AS events
FROM {table}
GROUP BY cid, eventtype, date_trunc('minute', eventtime);
```

</details>

### Q02 Most frequently launched executables

`core` · 1 standard case

Count process launches by customer and executable, then return the 100 most frequent pairs across all customers.

**Purpose** — Test whether the engine can keep a bounded set of candidates after grouping.

**Optimization under test** — Bounded Top N over aggregated counts. A frequent executable can rank highly even if its launches are spread across tasks.

**Efficient plan** — Apply the launch filter, combine counts by customer and executable, then rank complete groups. Look for `TakeOrderedAndProject` or a bounded local Top N followed by a merge. Preserve both tie breakers.

**Why this query** — [Q19](#q19-latest-events-for-a-customer) ranks individual events by time. Q02 has to finish counting launches before it can safely discard low-ranking groups.

**What are we looking for?**

- **Can each task keep just its best candidates?** Look for a bounded Top N operator such as `TakeOrderedAndProject` after the launch counts are computed.
- **Where is the cost?** Even a small final list may require grouping every launch. Separate the aggregation exchange from the final merge and compare the sort with [Q46](#q46-global-event-ordering).
- **Is the ranking global?** Check the 100-row limit across all customers, descending counts and the customer and executable tie breakers.

**Local example** — Spark used `TakeOrderedAndProject` and returned 100 rows. The leading customer/executable pair had 46 launches.

<details>
<summary>SQL template</summary>

```sql
SELECT cid, {process_name} AS executable, count(*) AS launches
FROM {table}
WHERE eventtype = 'process_activity'
  AND activity_id = 1
GROUP BY cid, {process_name}
ORDER BY launches DESC, cid, executable
LIMIT 100;
```

</details>

### Q03 Machines contacting each destination

`full` only · 1 standard case

For every destination IP and port, return the number of network events and the exact number of distinct machines.

**Purpose** — Measure the cost of eliminating duplicates within groups while also counting every row.

**Optimization under test** — Exact deduplication alongside an ordinary count. A machine contacting a destination ten times contributes one machine and ten events.

**Efficient plan** — Filter network rows early. Combine by IP, port and `sid`, carrying the event count. Merge duplicate machines across tasks before finishing each destination. Spark used two hash exchanges here.

**Why this query** — [Q01](#q01-event-counts-by-minute) can exploit customer buckets. A destination can span them. [Q20](#q20-two-exact-distinct-counts) adds a second independent distinct key, which can require a different aggregation strategy.

**What are we looking for?**

- **Does the engine remove repeated machine IDs before shuffling them?** Inspect the grouping keys on both sides of each exchange.
- **Are a few popular destinations driving memory and spill?** Look at the largest groups and distinct-state size where available. [Q20](#q20-two-exact-distinct-counts) adds a second independent distinct set.
- **Does every destination have at most as many machines as events?** The event counts should sum to all network activity.

**Local example** — One destination saw 10 events from 8 machines. Q03 redistributed rows first by IP, port and machine, then by IP and port. The inputs and grouping keys differ across these queries, so the table compares plan shapes. It cannot isolate the cost of one additional distinct expression.

| Local Spark measure | [Q01](#q01-event-counts-by-minute) | Q03 | [Q20](#q20-two-exact-distinct-counts) |
|---|---:|---:|---:|
| Exact distinct expressions | 0 | 1 | 2 |
| Input events after filtering | 10,000 | 1,800 | 10,000 |
| Hash exchanges | 0 | 2 | 2 |
| Shuffle bytes written | 0 | 28,254 | 216,040 |
| Output groups | 3,338 | 635 | 16 |

<details>
<summary>SQL template</summary>

```sql
SELECT {dst_ip} AS ip, {dst_port} AS port, count(DISTINCT sid) AS machines, count(*) AS events
FROM {table}
WHERE eventtype = 'network_activity'
GROUP BY {dst_ip}, {dst_port};
```

</details>

### Q04 Process launches with network activity

`full` only · 1 standard case

Match the first launch to the first network contact for each customer, machine and process ID. Keep identities whose first contact was at or after launch and return their network event counts.

**Purpose** — Test a self-join between two independently filtered and aggregated scans of the event table.

**Optimization under test** — Pre-aggregation before a two-way self-join. Collapsing repeated launches and contacts bounds each side to one row per customer, machine and process ID.

**Efficient plan** — Filter each branch at the scan, aggregate by the three identity keys, then join the smaller results. A hash join can use all three equalities and check `contacted >= launched` on candidate pairs.

**Why this query** — [Q14](#q14-launch-dns-and-network-correlation) also requires DNS, a five-minute launch window and a contact within one second of DNS. Q04 alone accepts a contact after six minutes or a contact without DNS. Use it as the single-join baseline.

**What are we looking for?**

- **Does each side filter and aggregate before joining?** Joining raw events could multiply contacts by the number of launches for a reused process ID.
- **Are customer, machine and process all present in the join key?** Omitting one can silently connect unrelated events.
- **What happens when the first contact precedes the first launch?** That identity is excluded even if a later contact qualifies. Returned counts cover the entire network group.

**Local example** — The single broadcast hash join returned 480 identities. Of those, 80 lacked DNS and 249 more missed the one-second deadline in [Q14](#q14-launch-dns-and-network-correlation).

<details>
<summary>SQL template</summary>

```sql
WITH launches AS (
  SELECT cid, sid, {process_pid} AS pid, min(eventtime) AS launched
  FROM {table}
  WHERE eventtype = 'process_activity'
    AND activity_id = 1
  GROUP BY cid, sid, {process_pid}
),
network AS (
  SELECT cid, sid, {actor_pid} AS pid, min(eventtime) AS contacted, count(*) AS events
  FROM {table}
  WHERE eventtype = 'network_activity'
  GROUP BY cid, sid, {actor_pid}
)
SELECT l.cid, l.sid, l.pid, n.events
FROM launches l
JOIN network n
  ON l.cid = n.cid
  AND l.sid = n.sid
  AND l.pid = n.pid
WHERE n.contacted >= l.launched;
```

</details>

### Q05 Change in activity between observed minutes

`windows` · `distributed` · 1 standard case

Count events per customer, machine and minute, then subtract the previous observed count with `lag`.

**Purpose** — Measure the repartitioning and ordering needed to evaluate a window after aggregation.

**Optimization under test** — Reuse of partitioning between grouped counts and an ordered window. The number of rows entering the sort matters more than the raw event count.

**Efficient plan** — Aggregate to one row per observed machine-minute first. Keep each customer's machines together, sort by customer, machine and minute, then evaluate `lag` in one window pass.

**Why this query** — [Q01](#q01-event-counts-by-minute) groups by event type and stops at counts. Q05 needs the previous observed minute for each machine. [Q21](#q21-peak-severity-in-a-rolling-window) orders raw events and uses a moving frame.

**What are we looking for?**

- **Can the engine reuse the customer layout for the machine window?** Check whether it sorts within partitions or also redistributes the minute counts.
- **Does the aggregation shrink the input before sorting?** Compare rows entering the window with raw event volume, especially on busy machines.
- **What does a gap mean?** The first delta per machine must be null. Counts of 3 at 12:01 and 8 at 12:04 produce a delta of 5 because the previous observed minute is 12:01.

**Local example** — The window processed 729 machine-minute groups. Spark sorted them and reported zero shuffle bytes.

<details>
<summary>SQL template</summary>

```sql
WITH counts AS (
  SELECT cid, sid, date_trunc('minute', eventtime) AS minute, count(*) AS events
  FROM {table}
  GROUP BY cid, sid, date_trunc('minute', eventtime)
)
SELECT *, events - lag(events) OVER (PARTITION BY cid, sid ORDER BY minute) AS delta
FROM counts;
```

</details>

### Q06 Two attribute lookups in one scan

`full` only · 1 standard case

Count HTTP events matching the selected domain and user agent in two independent counters. A row can contribute to both.

**Purpose** — Measure the cost of extracting two keys from one payload without expanding the whole map into rows.

**Optimization under test** — Conditional aggregation with two key lookups. A reader can share the input payload and skip unnecessary lookups when the scope condition fails.

**Efficient plan** — Look for one scan feeding both conditional counts and a small merge of partial results. A `CASE` inside a count can guard evaluation even if the scan still opens files for other event types.

**Why this query** — [Q13](#q13-attribute-occurrences-after-expansion) expands entries and counts key occurrences. Q06 compares values directly. A present key with a different value counts in [Q13](#q13-attribute-occurrences-after-expansion) alone.

**What are we looking for?**

- **Can one scan answer both lookups?** Check the number of scans, the projected payload and bytes touched for the two keys.
- **How expensive is looking up one additional key?** [Q36](#q36-http-domain-filter) counts the same domain using a different filter shape. Account for the change in event filtering before attributing extra reads to the user agent.
- **Are both counters independent?** Verify them against `http-keys.json`. One request can satisfy both conditions. The local MAP case cannot demonstrate physical VARIANT shredding.

**Local example** — The domain matched 111 requests and the user agent matched 164. Seventeen matched both. The single MAP scan touched all 102 MAP value pages.

<details>
<summary>SQL template</summary>

```sql
SELECT count(CASE WHEN {shredded_scope}
                   AND {shredded_expr} = {shredded_value} THEN 1 END) AS primary_matches,
       count(CASE WHEN {residual_scope}
                   AND {residual_expr} = {residual_value} THEN 1 END) AS secondary_matches
FROM {table};
```

</details>

### Q07 Wide customer read

`full` only · 1 standard case

Read every projected field for the customer of the busiest machine during the first ten minutes of the hour. Include all of that customer's machines.

**Purpose** — Measure a wide, filtered scan with full result consumption, including the attribute digest.

**Optimization under test** — Customer bucket pruning and time filtering before constructing a wide row. The payload digest makes the engine consume the MAP values.

**Efficient plan** — Use `cid` to restrict buckets and apply the time bounds as early as possible. Look for a scan, filter and wide projection with no sort or redistribution. Check how much payload data the reader fetched.

**Why this query** — [Q18](#q18-projection-width)'s all-fields case deliberately repeats Q07. Q07 anchors the original workload. Use [Q18](#q18-projection-width)'s narrower cases for the incremental cost and count this wide read once when choosing a minimal set.

**What are we looking for?**

- **How early does the engine narrow the input?** Compare the customer bucket, files opened and MAP pages touched with the rows that actually qualify.
- **Which cost grows with width?** Compare [Q18](#q18-projection-width)'s narrow projections with this query. Include the CPU needed to hash every projected value.
- **Are both wide reads consistent?** [Q18](#q18-projection-width)'s `all` case uses the same interval and fields, so the two fingerprints should agree. Treat them as one comparison when scoring width.

**Local example** — Both wide cases returned 474 rows and read 24,278,296 stream bytes each. The two-column [Q18](#q18-projection-width) case returned the same number of rows with 351,555 bytes.

<details>
<summary>SQL template</summary>

```sql
SELECT {wide_fields}
FROM {table}
WHERE cid = {customer}
  AND eventtime >= TIMESTAMP {start}
  AND eventtime < TIMESTAMP {end};
```

</details>

## Filtering and correlation

The base cases run against MAP. The [regex rules](../sql/select/regex-rules.json) and [PowerShell fixtures](../sql/select/powershell-hunt.json) define separate checks. In [Q08](#q08-command-line-regex-rules), `{regex_counts}` expands to one conditional sum per rule over the two command-line fields.

### Q08 Command-line regex rules

`smoke` · `core` · `selective-decoding` · 1 standard case + 2 diagnostics

Evaluate 25 independent patterns on the process command line, falling back to the actor's command line. Return one count per rule.

**Purpose** — Measure CPU spent evaluating many expressions on the same strings.

**Optimization under test** — Reuse of the command expression and compiled regex patterns across 25 independent counters. A single command can contribute to multiple rules.

**Efficient plan** — Read the two command sources once, evaluate all rule counters in a partial aggregate and merge the small counter vectors. Check executor CPU separately. The plan alone cannot show whether patterns were compiled once.

**Why this query** — [Q11](#q11-rare-powershell-command-matches) selects matching rows with one pattern after filtering launches. Q08 measures sustained expression work across the whole input, even when every rule count is zero.

**What are we looking for?**

- **How much CPU does evaluating 25 patterns require even on misses?** Check all 25 counts and compare task CPU across engines on the same strings.
- **Does the engine reuse the fallback command expression?** Inspect the projection and filter plan for repeated extraction. More than one rule can match the same event.
- **Does writing the cheap predicate first change execution?** Compare the two diagnostic plans, output IDs and CPU. Identical SQL results alone cannot tell you evaluation order.

**Local example** — All 25 base rule counts were zero. The two separate predicate-order cases each returned 47 IDs and read 406,857 bytes. They use a different, single regex.

**Variants** — The `selective-decoding` suite adds `scalar-first` and `regex-first`. Both return IDs for the same numeric filter and single regex. Compare their fingerprints, optimized predicate order and CPU. The optimizer may produce identical plans.

<details>
<summary>SQL template</summary>

```sql
SELECT {regex_counts}
FROM {table};
```

</details>

### Q09 Selective count without a payload

`core` · `selective-decoding` · 1 standard case + 10 diagnostics

Count matches for an observed activity and severity pair calibrated to about 0.5% of the input.

**Purpose** — Establish a narrow baseline for [Q10](#q10-payloads-for-the-selective-count) using exactly the same predicate.

**Optimization under test** — Predicate pushdown and column pruning for a selective count. The base case needs only activity and severity to decide which rows qualify.

**Efficient plan** — Look for a narrow read schema, a filter and partial counts before the final sum. Check that the MAP is absent from the scan and that the trace shows no MAP value reads.

**Why this query** — [Q10](#q10-payloads-for-the-selective-count) applies the same predicate and consumes each accepted payload. The Q09 count must equal the number of [Q10](#q10-payloads-for-the-selective-count) rows. Their timing difference also includes output handling.

**What are we looking for?**

- **Is the filter as selective as intended?** Read the count value and divide it by the input row count. The aggregate itself always emits one row.
- **Can the scan answer the count using only activity and severity?** Inspect `readSchema` and confirm that the trace avoids MAP value pages.
- **Does [Q10](#q10-payloads-for-the-selective-count) return exactly that many IDs?** For the diagnostic sweeps, compare the ID-only output to the same selection with the payload included.

**Local example** — The pair selected 47 of 10,000 rows, or 0.47%. Spark read 166,537 bytes for the count and touched zero MAP value pages.

**Variants** — The `selective-decoding` cases return IDs instead of a count. The six `sweep-*-keys` cases vary selectivity. The four `per-page-*-keys` cases control how many rows match per page. Pair each with the corresponding [Q10](#q10-payloads-for-the-selective-count) variant.

| MAP measure | Q09 count | [Q10](#q10-payloads-for-the-selective-count) payload |
|---|---:|---:|
| Qualifying events | 47 | 47 |
| Output rows | 1 | 47 |
| MAP value pages touched | 0 | 78 |
| Stream bytes | 166,537 | 19,766,359 |

<details>
<summary>SQL template</summary>

```sql
SELECT count(*) AS matches
FROM {table}
WHERE {late_predicate};
```

</details>

### Q10 Payloads for the selective count

`smoke` · `core` · `selective-decoding` · 1 standard case + 16 diagnostics

Return each [Q09](#q09-selective-count-without-a-payload) matching event ID with a digest that consumes the complete attribute MAP.

**Purpose** — Test whether the reader can defer payload work until the narrow predicate has rejected rows.

**Optimization under test** — Late materialization. A reader can build a selection from the cheap scalar columns and fetch or decode payload values only for surviving rows.

**Efficient plan** — Look for the scalar filter below the payload projection. Compare MAP pages touched with pages containing hits. When the same pages are touched, vary hit density and inspect CPU or decoder counters to test for work saved inside a page.

**Why this query** — [Q09](#q09-selective-count-without-a-payload) establishes the filter cost. [Q15](#q15-absent-event-with-a-wide-payload) has no surviving rows. Q10 forces correct reconstruction of real payloads even when most rows are rejected.

**What are we looking for?**

- **Can the engine postpone the MAP read until it knows the matching IDs?** Compare [Q09](#q09-selective-count-without-a-payload)'s count with the number of Q10 rows, then compare bytes and CPU for the two scans.
- **Do reads shrink as matches become rarer?** In the selectivity sweep, compare the zero-match and one-match cases with the full scan using the same projection.
- **Can the reader avoid work inside a page?** Hold the matching pages fixed and vary rows per page. Flat read bytes can coexist with different decoding costs. Confirm value skipping only with decoder counters.

**Local example** — Only 15 MAP value pages contained the 47 base matches. The stream trace touched 78. In the fixed-page experiment, both 98 and 9,800 matches touched all 102 pages.

| Matching events | Pages containing matches | MAP value pages touched | MAP pages touched by ID-only control |
|---:|---:|---:|---:|
| 98 | 98 | 102 | 0 |
| 980 | 98 | 102 | 0 |
| 4,900 | 98 | 102 | 0 |
| 9,800 | 98 | 102 | 0 |

**Variants** — The `selective-decoding` suite adds six `sweep-*-map`, six `sweep-*-wide` and four `per-page-*-map` cases. The wide projection includes all scalars and the digest. Compare the same selected IDs at each width. See the [controlled comparisons](#controlled-comparisons).

<details>
<summary>SQL template</summary>

```sql
SELECT eventid, {attribute_payload} AS attributes
FROM {table}
WHERE {late_predicate};
```

</details>

### Q11 Rare PowerShell command matches

`full` only · 1 standard case

Return launch details for the selected PowerShell executable names whose command line matches the long encoded-argument pattern.

**Purpose** — Test a selective executable and event filter combined with a regex on a long string.

**Optimization under test** — Cheap predicates before expensive string matching. Restrict regex evaluation to eligible process launches.

**Efficient plan** — Look for class and activity restrictions at the scan, executable filtering and a residual `RLIKE` on the command. Use the positive fixtures and CPU measurements to check the path. Printed predicate order alone is inconclusive.

**Why this query** — [Q08](#q08-command-line-regex-rules) counts many patterns on the whole input. Q11 tests a single search with narrow eligibility and returns the command text for inspection.

**What are we looking for?**

- **Can the engine reject unrelated event types and executables before evaluating the long regex?** Inspect pushed filters and residual expressions.
- **How many rows were eligible to reach the regex?** Use `powershell-hunt-selection.json` to distinguish a rare expression from a dataset with no candidates.
- **Does the matcher handle known positives and near misses?** The generated 120-character argument must match. The 119-character near miss must be excluded. Check the separate regex fixtures as well.

**Local example** — One of 40 eligible launches matched. Expect one match per 65,536 sessions starting at session zero. The 0.1% ceiling allows a single hit on the tiny fixture.

<details>
<summary>SQL template</summary>

```sql
SELECT eventid, eventtime, cid, sid, {process_name} AS executable, {powershell_command} AS command_line
FROM {table}
WHERE {powershell_scope}
  AND {powershell_command} RLIKE {powershell_hunt_regex};
```

</details>

### Q12 Launches without a network contact

`core` · 1 standard case

Return individual launches for which no network contact from the same customer, machine and process falls in the next five minutes.

**Purpose** — Test correlated `NOT EXISTS` with equality keys and a time range.

**Optimization under test** — Decorrelation of `NOT EXISTS` into an anti join with a time condition. A launch can be discarded as soon as one qualifying contact is found.

**Efficient plan** — Look for `LeftAnti` on customer, machine and process ID. Apply the half-open five-minute interval inside the join. Keep each launch separate, including launches that reuse a process ID.

**Why this query** — [Q04](#q04-process-launches-with-network-activity) compares the earliest timestamps per identity. Q12 checks each launch against every possible contact in its own window, so subtracting [Q04](#q04-process-launches-with-network-activity) from the launch count gives the wrong test.

**What are we looking for?**

- **Can the optimizer turn the correlated lookup into a single anti join?** Inspect the physical operator and check that the time condition survives the rewrite.
- **Which launches survive?** A contact exactly at launch rules it out. A contact exactly five minutes later falls outside the interval.
- **Are launches checked individually?** Repeated process IDs can produce several launches with different outcomes. Ordinary equality also leaves null keys unmatched.

**Local example** — Spark used a broadcast hash join with `LeftAnti` semantics and returned 160 launches. [Q04](#q04-process-launches-with-network-activity) groups by identity, so its counts cannot be subtracted to predict this result.

<details>
<summary>SQL template</summary>

```sql
WITH launches AS (
  SELECT eventid, cid, sid, {process_pid} AS pid, eventtime AS launched
  FROM {table}
  WHERE eventtype = 'process_activity'
    AND activity_id = 1
),
network AS (
  SELECT cid, sid, {actor_pid} AS pid, eventtime AS contacted
  FROM {table}
  WHERE eventtype = 'network_activity'
)
SELECT l.eventid, l.cid, l.sid, l.pid, l.launched
FROM launches l
WHERE NOT EXISTS (
  SELECT 1
  FROM network n
  WHERE n.cid = l.cid AND n.sid = l.sid AND n.pid = l.pid
    AND n.contacted >= l.launched
    AND n.contacted < l.launched + INTERVAL 5 MINUTES
);
```

</details>

### Q13 Attribute occurrences after expansion

`core` · 1 standard case

Expand the attribute MAP into key/value rows, keep the two selected HTTP keys and count occurrences by event type and key.

**Purpose** — Measure the cost of expanding a collection before filtering and regrouping.

**Optimization under test** — Filter placement around collection expansion. The event type is known before expansion and each key becomes available as an entry is produced.

**Efficient plan** — Restrict the source rows first, retain only the needed entry fields, then filter keys next to `Generate` and partially count by type and key before shuffling. Watch for large intermediate row counts.

**Why this query** — [Q06](#q06-two-attribute-lookups-in-one-scan) directly probes values for two keys. Q13 counts occurrences even when those values differ. [Q39](#q39-expand-and-group-http-headers) expands an array of structs and also consumes element values.

**What are we looking for?**

- **How many intermediate rows does expansion create?** A small result can hide a large number of generated entries. Inspect `Generate` and where the key filter sits.
- **Can the engine discard unrelated events before expanding their payloads?** Check the event-type predicate at the scan and the input to the generator.
- **What exactly is counted?** Every occurrence of a selected key contributes, regardless of its value. Compare with [Q06](#q06-two-attribute-lookups-in-one-scan)'s value-specific counters.

**Local example** — Each selected key occurred in all 1,200 HTTP requests. Only 111 domain values and 164 user-agent values matched [Q06](#q06-two-attribute-lookups-in-one-scan)'s selected literals.

<details>
<summary>SQL template</summary>

```sql
SELECT e.eventtype, a.key, count(*) AS occurrences
FROM {table} e, LATERAL {attribute_generator} a
WHERE ({expanded_scope})
  AND a.key IN ({expanded_keys})
GROUP BY e.eventtype, a.key;
```

</details>

### Q14 Launch, DNS and network correlation

`full` only · 1 standard case

For each process identity, return the earliest launch, DNS lookup and network contact with DNS and network counts. Both observations must fall in the five minutes starting at launch. The first contact must be at or after the first lookup and at most one second later.

**Purpose** — Stress three scans, pre-aggregation and a three-way self-join while bounding output multiplicity.

**Optimization under test** — Join ordering and reuse of reduced inputs in a three-way self-join. Each extra branch can increase both scan cost and the amount of data carried through the next join.

**Efficient plan** — Pre-aggregate each branch by customer, machine and process ID. Join the reduced branches, checking each five-minute condition as soon as its timestamps are available. Look for two keyed joins and inspect the build sizes.

**Why this query** — Every Q14 identity qualifies for [Q04](#q04-process-launches-with-network-activity). Q14 excludes connections without a lookup and requires rapid contact after DNS. The counts still cover the whole identity group. Use [Q04](#q04-process-launches-with-network-activity) to isolate the single-join case.

**What are we looking for?**

- **Do the three branches shrink before the joins?** Each should have at most one row per customer, machine and process ID. Raw joins could multiply DNS and network events.
- **Does the extra DNS branch change the join order, build sides or bytes read?** Compare the plan with [Q04](#q04-process-launches-with-network-activity) before interpreting time differences.
- **Which condition removes identities?** Check `distribution.correlation` for missing DNS, ordering and the inclusive one-second cutoff. The reported event counts still include all events in each group.

**Local example** — Of 480 Q04 identities, 400 had DNS and an ordered contact inside the launch window. Only 151 contacted within one second. A further 80 identities had DNS without any network contact.

| Local Spark measure | [Q04](#q04-process-launches-with-network-activity) | Q14 |
|---|---:|---:|
| Event scans | 2 | 3 |
| Broadcast hash joins | 1 | 2 |
| Stream bytes | 294,238 | 442,974 |
| Output identities | 480 | 151 |

<details>
<summary>SQL template</summary>

```sql
WITH launches AS (
  SELECT cid, sid, {process_pid} AS pid, min(eventtime) AS launched
  FROM {table}
  WHERE eventtype = 'process_activity'
    AND activity_id = 1
  GROUP BY cid, sid, {process_pid}
),
dns AS (
  SELECT cid, sid, {actor_pid} AS pid, min(eventtime) AS resolved, count(*) AS dns_events
  FROM {table}
  WHERE eventtype = 'dns_activity'
  GROUP BY cid, sid, {actor_pid}
),
network AS (
  SELECT cid, sid, {actor_pid} AS pid, min(eventtime) AS contacted, count(*) AS network_events
  FROM {table}
  WHERE eventtype = 'network_activity'
  GROUP BY cid, sid, {actor_pid}
)
SELECT l.cid, l.sid, l.pid, l.launched, d.resolved, n.contacted, d.dns_events, n.network_events
FROM launches l
JOIN dns d
  ON l.cid = d.cid
  AND l.sid = d.sid
  AND l.pid = d.pid
JOIN network n
  ON l.cid = n.cid
  AND l.sid = n.sid
  AND l.pid = n.pid
WHERE d.resolved >= l.launched
  AND d.resolved < l.launched + INTERVAL 5 MINUTES
  AND n.contacted >= l.launched
  AND n.contacted < l.launched + INTERVAL 5 MINUTES
  AND n.contacted >= d.resolved
  AND n.contacted <= d.resolved + INTERVAL 1 SECOND;
```

</details>

### Q15 Absent event with a wide payload

`core` · `selective-decoding` · 1 standard case

Request an event ID and its attribute digest for a verified-absent ID that survives the conservative file-bound check.

**Purpose** — Find out how much payload work remains when the scalar predicate accepts no rows.

**Optimization under test** — Complete rejection before materializing a wide column. A reader can skip the MAP when the separate event-ID predicate finds no rows.

**Efficient plan** — Check which files and row groups survived statistics pruning. Within retained groups, an ID-only pass could reject every row and avoid MAP data reads. Zero output proves only that no row passed.

**Why this query** — [Q17](#q17-point-lookup-with-progressively-stronger-filters) reconstructs one known event. [Q10](#q10-payloads-for-the-selective-count) reconstructs many. Q15 removes all legitimate payload output work and reveals any reads that remain.

**What are we looking for?**

- **Did the lookup actually reach the reader?** Check `zero-match-selection.json` for files whose bounds admit the absent ID, then inspect files opened and the scan plan.
- **Can the reader reject all rows without fetching payload pages?** Compare the empty fingerprint with the traced MAP ranges. [Q17](#q17-point-lookup-with-progressively-stronger-filters) gives a positive equality lookup.
- **If reads are low, which mechanism explains them?** Check row-group, Bloom, dictionary and page pruning before crediting deferred payload decoding. [Q09](#q09-selective-count-without-a-payload) uses a different filter.

**Local example** — No rows survived, yet Spark touched all 102 MAP value pages and read 25,192,017 bytes. An empty result can still involve a large read.

<details>
<summary>SQL template</summary>

```sql
SELECT eventid, {attribute_payload} AS attributes
FROM {table}
WHERE {zero_match_predicate};
```

</details>

## Scans and projections

Use [Q16](#q16-metadata-and-numeric-scan-baselines) to establish scan baselines, [Q17](#q17-point-lookup-with-progressively-stronger-filters) to change the predicates on one ID, [Q18](#q18-projection-width) to change the width for the same rows and [Q19](#q19-latest-events-for-a-customer) to change the width after ranking.

### Q16 Metadata and numeric scan baselines

`smoke` · `core` · `storage` · 2 standard cases + 1 diagnostic

Count all events in `base`. In `numeric`, sum activity and severity separately over the same snapshot.

**Purpose** — Distinguish a count that the engine may answer from metadata from a query that needs numeric values.

**Optimization under test** — Aggregate pushdown into Iceberg metadata. An eligible snapshot can supply row counts without opening data files.

**Efficient plan** — For `count(*)`, look for a metadata result such as Spark's `LocalTableScan` and confirm zero Parquet stream bytes. The numeric case should scan the two required fields and merge partial sums. Check snapshot and delete semantics before trusting a metadata count.

**Why this query** — [Q09](#q09-selective-count-without-a-payload) has a row-level predicate that can require reading data. Q16 separates the cheapest possible table count from the cost of actually scanning numeric values.

**What are we looking for?**

- **Can the engine answer the row count from metadata?** Look for a local or metadata-only plan and check whether any Parquet streams were opened.
- **How much work does a real scalar scan require?** Use the numeric variant to force two value sums and inspect its read schema.
- **Does the explicit Iceberg record count agree with the table count?** This is valid on the delete-free fixture. Delete files can make data-file counts overstate live rows.

**Local example** — The base count returned 10,000 with no traced Parquet reads. The numeric case opened four files and read 220,946 bytes. The explicit metadata count also returned 10,000.

**Variants** — The `storage` suite adds `metadata`, which sums record counts in the pinned Iceberg files table for data files only. It must match the base count on this delete-free fixture. Deleted rows would require additional accounting.

<details>
<summary>SQL templates</summary>

```sql
SELECT count(*) events
FROM {table};

-- numeric
SELECT sum(activity_id) activity_sum, sum(severity_id) severity_sum
FROM {table};
```

</details>

### Q17 Point lookup with progressively stronger filters

`core` · `selective-decoding` · `storage` · 12 standard cases + 8 diagnostics

Fetch one existing event and its payload digest for each of three customers near the lower quartile, median and upper quartile by volume. Select interior UUIDs [deterministically](local-analytics.md#checking-selectivity-after-generation). Start with the ID, then add the customer, event type and machine cumulatively.

**Purpose** — Separate the effect of knowing the partition key from extra predicates on sorted columns.

**Optimization under test** — Progressive pruning of a point lookup by partition, file and finer-grained statistics. The target event stays fixed as more of its location becomes known.

**Efficient plan** — Compare the same scan and projection as the predicates grow. The customer key can eliminate buckets. The leading sort keys can then narrow the remaining ranges. Use file and page counts to see which step helped.

**Why this query** — [Q15](#q15-absent-event-with-a-wide-payload) is a miss. Q17 must return one exact payload. Its direct Parquet probes separately test Bloom filters and dictionaries, while [Q49](#q49-file-activity-for-one-busy-machine) tests a whole run of machine events.

**What are we looking for?**

- **Which extra predicate first reduces the number of files or pages?** Within each of `low`, `mid` and `high`, compare `base`, `tenant`, `kind` and `machine` in order. Compare candidate files and row groups in `point-selection.json` with actual read counters. Only the customer can prune buckets directly.
- **How much does one hit cost?** Require the same single record in all four cases, then compare the one page containing the match with the pages touched.
- **Do absence checks save more than successful lookups?** Compare hit and miss probes separately on identical direct Parquet copies. A filter may add overhead on hits.

**Local example** — Each ID alone opened all four MAP files. Adding the customer reduced that to one file each for the lower and middle tiers and three files for the upper tier. Adding the class reduced the last to one file. Machine gave no further reduction. All twelve results contained exactly one event. The separate original Parquet probes below show the largest savings on misses.

| Direct Parquet lookup | Plain bytes | With filter or dictionary | Bytes with feature |
|---|---:|---|---:|
| Event ID found | 221,836 | Bloom filter | 238,253 |
| Event ID absent | 221,836 | Bloom filter | 18,185 |
| Event type found | 221,803 | Dictionary | 210,933 |
| Event type absent | 221,803 | Dictionary | 1,979 |

**Variants** — The `storage` suite adds eight direct Parquet cases. Repeat a present and absent ID on plain and Bloom copies. Repeat a present and absent event type on plain and dictionary copies. These return ID, event type and severity. Check `storage-controls.json`, then compare reads within each pair.

<details>
<summary>SQL templates</summary>

```sql
SELECT eventid, {attribute_payload} payload
FROM {table}
WHERE eventid = {id};

-- tenant
SELECT eventid, {attribute_payload} payload
FROM {table}
WHERE eventid = {id}
  AND cid = {cid};

-- kind
SELECT eventid, {attribute_payload} payload
FROM {table}
WHERE eventid = {id}
  AND cid = {cid}
  AND eventtype = {kind};

-- machine
SELECT eventid, {attribute_payload} payload
FROM {table}
WHERE eventid = {id}
  AND cid = {cid}
  AND eventtype = {kind}
  AND sid = {sid};
```

</details>

### Q18 Projection width

`core` · `storage` · 4 standard cases

Read the first 2, 20, 200 or all fields for one customer in the first ten minutes of the hour.

**Purpose** — Measure how the cost grows as a scan requests more columns and eventually consumes the MAP.

**Optimization under test** — Physical column pruning as projection width grows. A reader still needs filter columns even when the caller omits them from the result.

**Efficient plan** — Check each scan schema for the requested fields plus the customer and time filters. The MAP should appear only when requested. Compare bytes, CPU and sink cost at a fixed row count.

**Why this query** — [Q07](#q07-wide-customer-read) is the all-fields endpoint of this sweep. The 2-, 20- and 200-field cases reveal where the cost changes. [Q35](#q35-http-leaf-and-nested-field-pruning) varies fields inside a complex column.

**What are we looking for?**

- **Do bytes track the requested width?** Check that only output columns and fields needed for filtering appear in the scan schema.
- **Where is the biggest jump?** Compare 2, 20, 200 and all fields. The final step adds the payload digest and the remaining scalar columns together.
- **Do all widths select the same events?** Compare IDs and row counts. Only the full-width fingerprint should be compared directly with [Q07](#q07-wide-customer-read).

**Local example** — All four widths returned 474 rows. The first 200 fields read 5,227,008 bytes. Reading all fields raised that to 24,278,296 and touched 78 MAP value pages.

| Projection | Output rows | Local stream bytes | MAP value pages touched |
|---|---:|---:|---:|
| 2 columns | 474 | 351,555 | 0 |
| 20 columns | 474 | 625,170 | 0 |
| 200 columns | 474 | 5,227,008 | 0 |
| All fields | 474 | 24,278,296 | 78 |

<details>
<summary>SQL template</summary>

```sql
SELECT {projection}
FROM {table}
WHERE cid = {customer}
  AND eventtime >= TIMESTAMP {start}
  AND eventtime < TIMESTAMP {end};
```

</details>

### Q19 Latest events for a customer

`smoke` · `selective-decoding` · 1 standard case + 2 diagnostics

Return the 100 latest events for the customer of the busiest machine. The base case returns time, ID, event type and severity.

**Purpose** — Test bounded sorting on raw events and whether the reader can defer wide payload work until it knows the winners.

**Optimization under test** — Bounded Top N with a deterministic tie breaker. Each partition can keep its best 100 candidates for the final merge.

**Efficient plan** — Look for `TakeOrderedAndProject` or a comparable bounded merge on descending time and ascending ID. Compare the wide and key-only cases for evidence of early payload reads. A bounded candidate set can still require scanning every qualifying event.

**Why this query** — [Q54](#q54-any-100-sparse-events) can stop after any 100 matches. Q19 must rule out newer events elsewhere. [Q46](#q46-global-event-ordering) orders every output row across all customers.

**What are we looking for?**

- **Can the engine choose the latest 100 using a bounded Top N operator?** Check whether each task keeps a bounded candidate list before the final merge. Compare the files read with [Q54](#q54-any-100-sparse-events), which can stop after any 100 matches.
- **When is the wide payload fetched?** Compare pages containing the winning IDs with pages touched by the wide scan. A bounded sort can still receive fully materialized rows.
- **Do the two-field, four-field and full projections return the same ordered IDs?** Check descending timestamps with ascending IDs on ties. Different projections need separate fingerprints.

**Local example** — The 100 winners occupied 25 MAP value pages. The wide scan touched 78 and read 24,278,296 bytes. The keys-only case touched none and read 351,555 bytes.

| Projection | Ordered events | Local stream bytes | MAP value pages touched |
|---|---:|---:|---:|
| ID and time | 100 | 351,555 | 0 |
| Four fields | 100 | 361,693 | 0 |
| All fields | 100 | 24,278,296 | 78 |

**Variants** — The `selective-decoding` suite adds `keys` for ID and timestamp, and `wide` for all fields. Both must return the same ordered IDs as the four-field base case. Different projections have different fingerprints.

<details>
<summary>SQL template</summary>

```sql
SELECT eventtime, eventid, eventtype, severity_id
FROM {table}
WHERE cid = {customer}
ORDER BY eventtime DESC, eventid ASC
LIMIT 100;
```

</details>

### Q20 Two exact distinct counts

`core` · `distributed` · 1 standard case

Count distinct event IDs and distinct machines for each customer.

**Purpose** — Measure the cost of maintaining two different sets of distinct values in a single aggregation.

**Optimization under test** — Multiple exact distinct aggregates sharing a scan. Event IDs are nearly all different, while many events reuse the same machine ID.

**Efficient plan** — Project the three identifiers once. Spark can use `Expand` to tag the two distinct sets, deduplicate within each set, then merge by customer. Check intermediate rows and spill. Other engines may keep separate states per group.

**Why this query** — [Q03](#q03-machines-contacting-each-destination) combines one distinct count with a row count. Q20 must preserve two separate notions of uniqueness. [Q29](#q29-approximate-machine-count-and-activity-percentile) provides an approximate machine count at a different grouping level.

**What are we looking for?**

- **How does the engine maintain two independent distinct sets?** Look for row expansion, deduplication stages and extra exchanges compared with [Q03](#q03-machines-contacting-each-destination).
- **Which set drives memory?** Unique event IDs grow with input volume while the machine set can stay small. Compare peak task memory and spill as volume rises.
- **Are both counts plausible?** Event IDs are unique here, so their counts must sum to all events. Machine counts must include each active machine only once per customer.

**Local example** — Spark used `Expand` and two exchanges to produce 16 customer groups. One customer had 167 distinct events from only 3 machines.

<details>
<summary>SQL template</summary>

```sql
SELECT cid, count(DISTINCT eventid) events, count(DISTINCT sid) machines
FROM {table}
GROUP BY cid;
```

</details>

### Q21 Peak severity in a rolling window

`core` · `windows` · `distributed` · 2 standard cases

For each customer and machine, find the peak number of events with severity from 4 through 6. Compare the last 100 events with the last five minutes.

**Purpose** — Test a bounded row window followed by a second aggregation.

**Optimization under test** — Incremental maintenance of a sliding sum. A row frame evicts one old event once full. In a time frame, one timestamp change can expire many events at once.

**Efficient plan** — Keep each machine's rows together, sort once by time and event ID, evaluate the current and preceding 99 rows, then reduce to one peak per machine. Check for an extra sort or redistribution between stages.

**Why this query** — [Q05](#q05-change-in-activity-between-observed-minutes) works on pre-aggregated minutes. Q21 orders raw events. [Q59](#q59-running-traffic-totals-under-skew) accumulates values without evicting any.

**What are we looking for?**

- **Can the engine maintain the rolling sum as rows enter and leave the frame?** Inspect the window and compare CPU on long machine histories.
- **How much sorting is needed?** Check exchanges, sorts and spill before the window, especially for the busiest machines.
- **Are the boundaries correct?** The row case uses up to 99 predecessors and breaks ties by ID. The time case includes events exactly five minutes earlier and all peers at the current timestamp. A burst can put more than 100 events in the time frame.

**Local example** — Both cases returned 84 machine peaks. The peak changed for 60 machines. Each plan used one sort and one window with zero shuffle bytes. The time case omitted the event ID tie breaker, reducing the columns read.

| Frame | Largest peak | Stream bytes |
|---|---:|---:|
| 100 rows | 49 | 483,472 |
| Five minutes | 67 | 279,400 |

<details>
<summary>SQL templates</summary>

```sql
-- base
WITH w AS (
  SELECT cid, sid,
         sum(CASE WHEN severity_id BETWEEN 4 AND 6 THEN 1 ELSE 0 END) OVER (
           PARTITION BY cid, sid ORDER BY eventtime, eventid
           ROWS BETWEEN 99 PRECEDING AND CURRENT ROW
         ) n
  FROM {table}
)
SELECT cid, sid, max(n) peak
FROM w
GROUP BY cid, sid;

-- range-5m
WITH w AS (
  SELECT cid, sid,
         sum(CASE WHEN severity_id BETWEEN 4 AND 6 THEN 1 ELSE 0 END) OVER (
           PARTITION BY cid, sid ORDER BY eventtime
           RANGE BETWEEN INTERVAL 5 MINUTES PRECEDING AND CURRENT ROW
         ) n
  FROM {table}
)
SELECT cid, sid, max(n) peak
FROM w
GROUP BY cid, sid;
```

</details>

### Q22 Recurring filenames

`full` only · 1 standard case

Filter file events by a calibrated path suffix, group by lowercase filename, retain groups reaching the calibrated hit threshold and return the most frequent 100.

**Purpose** — Exercise suffix matching, string normalization, a post-aggregation filter and ordered limiting together.

**Optimization under test** — String predicate evaluation and early reduction before ranking. A leading wildcard limits what simple filename bounds can eliminate.

**Efficient plan** — Restrict to file events, test the path suffix and group by normalized filename. Apply `HAVING` after counts are complete, then feed only qualifying groups into a bounded Top N.

**Why this query** — [Q02](#q02-most-frequently-launched-executables) ranks launch counts without a minimum frequency. Q22 tests the order of suffix matching, normalization and frequency filtering. Scaled inputs require at least 1,000 survivors and some rejected names. The small fixture can return fewer than 100.

**What are we looking for?**

- **Can the scan eliminate work for the suffix pattern?** Check pushed and residual conditions. A leading wildcard can leave many paths to inspect.
- **Is the right field normalized?** Apply the suffix to the path, group by lowercase filename and apply the selected frequency threshold before ranking.
- **How much work precedes the limit?** Inspect the aggregate and Top N operators. Verify descending counts and alphabetical ties even when fewer than 100 names qualify.

**Local example** — On the small fixture, `%.log` and a threshold of two retained 86 of 244 names. Applying the same [calibration rule](local-analytics.md#checking-selectivity-after-generation) to the original S input picked `%.tmp` and ten hits. It retained 2,714 of 4,470 names. Inspect `filename-selection.json` for each run.

<details>
<summary>SQL template</summary>

```sql
SELECT lower(file__name) filename, count(*) n
FROM {table}
WHERE eventtype = 'file_activity'
  AND file__path LIKE {file_pattern}
GROUP BY lower(file__name)
HAVING count(*) >= {file_min}
ORDER BY n DESC, filename
LIMIT 100;
```

</details>

## Joins and aggregations

The [join tables](local-analytics.md#4-add-independent-join-inputs) include the complete fleet, department history, event enrichment and version history. Join selection is unhinted. Inspect the executed plan to see which strategy each engine chose. The earlier local examples for Q23, Q25, Q26 and Q32 used explicit join hints.

### Q23 Events by inventory department

`smoke` · `core` · `distributed` · 1 standard case · `unhinted`

Join every event to the machine inventory by customer and machine, then count events by department and type.

**Purpose** — Test whether the engine recognizes that the full machine inventory is small enough to broadcast.

**Optimization under test** — Broadcasting a small dimension to avoid redistributing the event table on machine keys.

**Efficient plan** — Project only the required inventory columns, broadcast that side when it fits and probe on both `cid` and `sid`. Distinguish the broadcast from a later exchange by department and event type.

**Why this query** — [Q24](#q24-events-on-critical-machines) uses inventory attributes to reject events. Q23 needs the department value for every matched event, so a membership test alone cannot produce its result.

**What are we looking for?**

- **Did Spark broadcast the inventory?** Check for `BroadcastHashJoin` and confirm that the build side contains machine records. Compare the initial and final join strategies.
- **What still moves across the cluster?** Look for an exchange after the join for the department and event-type totals. Separate that shuffle from the cost of broadcasting the inventory.
- **Does each event find exactly one machine?** The sum of the output counts should recover every event. Missing keys reduce that sum and duplicate inventory rows inflate it.

**Earlier hinted example** — Spark broadcast the 128-row inventory and returned 163 department/type groups. It still wrote 4,347 shuffle bytes for aggregation.

<details>
<summary>SQL template</summary>

```sql
SELECT m.department, e.eventtype, count(*) n
FROM {table} e
JOIN {inventory} m
  ON e.cid = m.cid
  AND e.sid = m.sid
GROUP BY m.department, e.eventtype;
```

</details>

### Q24 Events on critical machines

`core` · `distributed` · 1 standard case

Select critical inventory machines in a calibrated region, join them to events and count matches by event type.

**Purpose** — Check whether a selective dimension filter reduces work on the larger event input.

**Optimization under test** — Runtime filtering from a selective dimension. The chosen region and criticality exist only in inventory, so the useful machine keys become known during execution.

**Efficient plan** — Filter inventory before building the join. Look for a runtime predicate reaching the event scan and check actual event files and bytes. A customer filter can still cover all buckets if the chosen machines are scattered.

**Why this query** — [Q33](#q33-critical-machines-through-a-semi-join) expresses the same membership test as a semi join. Inventory keys are unique here, so their grouped counts must match. Compare whether both plans reduce the fact scan equally.

**What are we looking for?**

- **Can the small inventory side tell the event reader which customers to skip?** Inspect the scan for a runtime filter on `cid`.
- **Did that filter actually avoid files?** Count the event files in the read trace separately from inventory files. Several customers share a bucket, so a selective machine list can still reach every bucket.
- **Does the join preserve event counts?** Compare the complete result with [Q33](#q33-critical-machines-through-a-semi-join) using the same region and critical-machine flag.

**Local example** — The plan contained a customer pruning expression, but the trace still touched all four event files. Both Q24 and [Q33](#q33-critical-machines-through-a-semi-join) returned the same 14 event-type groups.

| Local Spark measure | Q24 inner join | [Q33](#q33-critical-machines-through-a-semi-join) semi join |
|---|---:|---:|
| Event files touched | 4 | 4 |
| Stream bytes across inputs | 233,989 | 233,989 |
| Shuffle bytes written | 911 | 911 |
| Event-type groups | 14 | 14 |

<details>
<summary>SQL template</summary>

```sql
SELECT e.eventtype, count(*) n
FROM {table} e
JOIN {inventory} m
  ON e.cid = m.cid
  AND e.sid = m.sid
WHERE m.is_critical
  AND m.region = {region}
GROUP BY e.eventtype;
```

</details>

### Q25 Event enrichment by ID

`smoke` · `core` · `distributed` · 1 standard case · `unhinted`

Join events to the independently stored enrichment rows by event ID. Return counts and summed risk by customer and classification.

**Purpose** — Establish the cost of a large join when the event table is organized by customer and the enrichment table by event ID.

**Optimization under test** — Repartitioning for a large equijoin between differently organized tables. Inspect the chosen join strategy and the movement of join keys.

**Efficient plan** — Project only needed columns, repartition by `eventid` where necessary and check whether Spark chose a sort-merge or hash join. Count join exchanges separately from the later exchange for customer and classification totals.

**Why this query** — [Q32](#q32-join-with-aligned-event-id-buckets) repeats the same calculation with compatible event-ID buckets. Identical results make this pair useful for measuring the shuffle saved and any additional scan cost.

**What are we looking for?**

- **How much work is needed to bring matching event IDs together?** Look for exchanges on both sides of the join, then inspect the sorts and any spill.
- **Which shuffle belongs to the join?** Separate event-ID exchanges from the final exchange by customer and classification. Use [Q32](#q32-join-with-aligned-event-id-buckets) as the aligned control.
- **Are risk sums and group counts preserved?** Only enriched events should contribute. With one enrichment row per ID, the total matched count should equal the enrichment population.

**Earlier hinted example** — Spark used a sort-merge join, with two event-ID exchanges and one final aggregation exchange. Q25 and [Q32](#q32-join-with-aligned-event-id-buckets) returned identical results for 665 groups.

<details>
<summary>SQL template</summary>

```sql
SELECT e.cid, x.classification, count(*) n, sum(x.risk_score) risk
FROM {table} e
JOIN {enrichment} x
  ON e.eventid = x.eventid
GROUP BY e.cid, x.classification;
```

</details>

### Q26 Skewed classification join

`core` · `distributed` · 1 standard case · `unhinted`

Compute the maximum risk per classification, join it back to every enrichment row and sum each row's distance from that maximum.

**Purpose** — Test the effect of a very common key on a many-to-one join and the following aggregation.

**Optimization under test** — Handling a hot join key. A single frequent classification can concentrate most of the work in one partition even when the other input has few rows.

**Efficient plan** — Compute one maximum per classification before joining. Check whether the engine broadcasts that small result or shuffles both sides on the hot key. Inspect the slowest task and spill. If the plan uses a shuffled join, check for skew splits. A broadcast can avoid a skewed join without exercising split handling.

**Why this query** — [Q25](#q25-event-enrichment-by-id) joins on high-cardinality event IDs. Q26 deliberately concentrates rows on a few keys. A small final result can hide a severely imbalanced join.

**What are we looking for?**

- **How concentrated is the most common key?** Compare its event count with the total before looking at execution time.
- **Does the join send most records to a single task?** Check partition sizes, the slowest task and spill where those metrics are available. Aggregate elapsed time can hide imbalance.
- **Is there one peak row per class?** Counts should sum to all enrichment rows. Each risk gap must be nonnegative and equal zero for a row at its class maximum.

**Earlier hinted example** — The common classification accounted for 6,442 of 8,010 enrichment rows, about 80%. Spark repartitioned both inputs by classification and reported zero disk spill. This run cannot establish the slowest partition's cost.

<details>
<summary>SQL template</summary>

```sql
WITH peaks AS (
  SELECT classification, max(risk_score) peak
  FROM {enrichment}
  GROUP BY classification
)
SELECT x.classification, count(*) n, sum(p.peak-x.risk_score) gap
FROM {enrichment} x
JOIN peaks p
  ON x.classification = p.classification
GROUP BY x.classification;
```

</details>

### Q27 Machines with no early events

`distributed` · 1 standard case

Start from all inventory machines and return those without a matching event before the first minute ends.

**Purpose** — Test a left outer join with a time condition inside the join and an unmatched-row filter.

**Optimization under test** — Preservation of unmatched rows through an outer join. The early-time restriction applies to the event side while inventory supplies the complete population.

**Efficient plan** — Filter event times before building the right side. Look for a keyed `LeftOuter` followed by the null test, or a valid anti-join rewrite. Retain idle machines as well as machines whose first event is later.

**Why this query** — [Q12](#q12-launches-without-a-network-contact) starts from observed launches. Q27 can return machines that never produced a single event. Moving the time condition into a post-join filter would lose those rows.

**What are we looking for?**

- **Does the query preserve the full inventory on the left?** Machines with no events must be eligible for the result.
- **Where is the time condition applied?** A machine first seen exactly at the one-minute cutoff belongs in the result. A first event just before it rules the machine out.
- **Does the engine recognize the unmatched-row pattern?** Inspect the join type and null test. Compare with [Q12](#q12-launches-without-a-network-contact)'s explicit anti join while keeping the different time windows in mind.

**Local example** — The left outer join returned 119 of 128 machines. Only nine had activity before the cutoff, even though 84 were active during the hour.

<details>
<summary>SQL template</summary>

```sql
SELECT m.cid, m.sid
FROM {inventory} m
LEFT JOIN {table} e
  ON m.cid = e.cid
  AND m.sid = e.sid
  AND e.eventtime < TIMESTAMP {start}+INTERVAL 1 MINUTE
WHERE e.eventid IS NULL;
```

</details>

### Q28 Latest enrichment version

`windows` · `distributed` · 1 standard case

Rank versions for each enriched event by descending version number and retain the first row.

**Purpose** — Measure per-key ordering and deduplication of versioned data.

**Optimization under test** — Per-key Top 1 pruning for versioned data. Each partition can discard older versions of an event before sending its best candidate onward.

**Efficient plan** — Look for partial and final `WindowGroupLimit` around the event-ID exchange, or an equivalent per-key maximum that retains the winning row. Check that the risk score belongs to the selected version.

**Why this query** — [Q19](#q19-latest-events-for-a-customer) keeps 100 winners for one customer. Q28 keeps one winner for every event ID. A single global limit would discard valid events.

**What are we looking for?**

- **Can the engine discard older versions before moving rows?** Inspect the plan for a partial per-group limit below the exchange and a final limit above it.
- **Does sorting by event ID and version cause spill?** Compare the intermediate sort volume with the number of IDs that survive.
- **Does each ID retain the risk score from its highest version?** Check both one-version and two-version histories. Picking the highest score alone would implement a different rule.

**Local example** — Spark used two `WindowGroupLimit` operators. The query reduced 12,048 version rows to 8,010 distinct enriched events.

<details>
<summary>SQL template</summary>

```sql
WITH r AS (
  SELECT eventid, version, risk_score,
         row_number() OVER (PARTITION BY eventid ORDER BY version DESC) rn
  FROM {versions}
)
SELECT eventid, version, risk_score
FROM r
WHERE rn = 1;
```

</details>

### Q29 Approximate machine count and activity percentile

`core` · `distributed` · 1 standard case

Count events per active machine, then estimate the number of active machines and the 95th percentile of their event counts.

**Purpose** — Measure the accuracy and cost of approximate aggregates after an exact grouping.

**Optimization under test** — Mergeable approximate states for distinct counting and quantiles. The exact per-machine event totals must be complete before they enter the percentile calculation.

**Efficient plan** — Group by machine first, build partial sketches over the resulting rows and merge the states. Compare CPU, state size and the observed rank error against the reference, including ties at the percentile.

**Why this query** — [Q20](#q20-two-exact-distinct-counts) measures exact distinct sets per customer. Q29 estimates a global machine count and an activity percentile. The change in grouping and the extra statistic prevent a direct speedup claim.

**What are we looking for?**

- **How close is the estimated machine count?** Compare with the exact active population. The allowed absolute error is the larger of one machine or 10% of the exact count.
- **Is the reported p95 in the correct part of the distribution?** The value must occur in the data. Its rank interval, including ties, must intersect the 93rd through 97th percentiles.
- **What does the approximation save?** Separate the cost of building exact per-machine counts from the final estimates. Compare memory and CPU with an exact calculation of the same quantities when available.

**Local example** — The estimate was 84 machines and the exact count was 84. The reported p95 of 394 events spanned approximately the 94.05th through 95.24th percentiles.

<details>
<summary>SQL template</summary>

```sql
WITH rates AS (
  SELECT sid, count(*) n
  FROM {table}
  GROUP BY sid
)
SELECT approx_count_distinct(sid, 0.02) machines, percentile_approx(n, 0.95, 10000) p95
FROM rates;
```

</details>

### Q30 Minute rollups with grouping sets

`distributed` · 1 standard case

Produce customer/type/minute counts, customer/type subtotals, customer totals and a grand total in one query.

**Purpose** — Assess the cost of expanding rows into several grouping levels in a single aggregation.

**Optimization under test** — Sharing one scan across four aggregation levels. Spark's `Expand` gives each input row four logical contributions before partial aggregation.

**Efficient plan** — Read the same three columns as [Q01](#q01-event-counts-by-minute) once. Look for `Expand`, a partial aggregate keyed by level and surviving dimensions, an exchange and a final aggregate. Four contributions per row do not imply four scans or four times the shuffle.

**Why this query** — Level 0 reproduces [Q01](#q01-event-counts-by-minute) exactly after dropping the level ID and aligning the count name. Levels 1, 3 and 7 add customer/type, customer and grand totals. The grand total crosses customer buckets, so [Q01](#q01-event-counts-by-minute) is the baseline for the extra work.

**What are we looking for?**

- **Can one scan produce all four levels?** Compare the scan schema and input bytes with [Q01](#q01-event-counts-by-minute), then look for row expansion before aggregation.
- **How much work do the subtotals add?** Check shuffle volume and peak memory. A grand total needs contributions from every customer.
- **Do the levels reconcile?** Expect IDs 0, 1, 3 and 7. Detail rows should reproduce [Q01](#q01-event-counts-by-minute) after removing the level ID. Each level must sum to the event count. Summing all four levels together quadruples it.

**Local example** — The four projections in Spark’s `Expand` imply 40,000 logical contributions from 10,000 input events. Partial aggregation reduces what crosses the exchange. A check of the pinned data matched all 3,338 detail rows to [Q01](#q01-event-counts-by-minute) and found 221 extra subtotal and total rows.

| `level_id` | Grouping keys retained | Output rows | Sum of event counts |
|---:|---|---:|---:|
| 0 | Customer, type and minute, as in [Q01](#q01-event-counts-by-minute) | 3,338 | 10,000 |
| 1 | Customer and type | 204 | 10,000 |
| 3 | Customer | 16 | 10,000 |
| 7 | Grand total | 1 | 10,000 |

<details>
<summary>SQL template</summary>

```sql
WITH t AS (
  SELECT cid, eventtype, date_trunc('minute', eventtime) minute
  FROM {table}
)
SELECT cid, eventtype, minute, grouping_id(cid, eventtype, minute) level_id, count(*) n
FROM t
GROUP BY GROUPING SETS ((cid, eventtype, minute), (cid, eventtype), (cid), ());
```

</details>

### Q31 HTTP events joined to two dimensions

`distributed` · 1 standard case

Filter to HTTP events on critical machines in the same region as Q24, join event enrichment, then report counts and risk by department and classification.

**Purpose** — Test join ordering when a selective fact filter and two different join keys compete.

**Optimization under test** — Join ordering when a selective fact scan feeds two joins on different keys. An early reduction can make the next join cheaper.

**Efficient plan** — Push the HTTP filter below both joins and project only the necessary keys and measures. Inspect which side is built at each join, the size of the first result and whether the second join needs redistribution.

**Why this query** — [Q23](#q23-events-by-inventory-department) and [Q25](#q25-event-enrichment-by-id) isolate the inventory and enrichment joins. Q31 combines them on a filtered fact stream, so the best first join depends on size and selectivity.

**What are we looking for?**

- **Do the filters run early?** Look for HTTP on the event scan and critical status and region on the inventory scan. Compare intermediate counts with `distribution.httpJoins`.
- **Which relationship is resolved first?** Joining inventory uses customer and machine. Joining enrichment uses event ID. Check whether switching keys requires an extra exchange.
- **Are only enriched HTTP events counted once?** A duplicate inventory or enrichment key would inflate both counts and risk sums. Compare build strategies with [Q23](#q23-events-by-inventory-department) and [Q25](#q25-event-enrichment-by-id) as inputs grow.

**Local example** — Of 1,200 HTTP events, 180 qualified on inventory alone and 965 on enrichment alone. Both together left 152 events in 35 groups. Spark used two broadcast hash joins.

<details>
<summary>SQL template</summary>

```sql
SELECT m.department, x.classification, count(*) n, sum(x.risk_score) risk
FROM {table} e
JOIN {inventory} m
  ON e.sid = m.sid
  AND e.cid = m.cid
JOIN {enrichment} x
  ON x.eventid = e.eventid
WHERE e.eventtype = 'http_activity'
  AND m.is_critical
  AND m.region = {region}
GROUP BY m.department, x.classification;
```

</details>

### Q32 Join with aligned event-ID buckets

`core` · `distributed` · 1 standard case · `unhinted`

Repeat [Q25](#q25-event-enrichment-by-id) using the flat event table whose event-ID buckets align with the enrichment table.

**Purpose** — Test whether the engine can use compatible storage partitioning to avoid repartitioning for the join.

**Optimization under test** — Storage-partitioned joining. Matching Iceberg bucket transforms can put corresponding event IDs together without a new hash exchange.

**Efficient plan** — Look for compatible scan grouping on both sides and no `Exchange` on `eventid` before the join. Local sorts can remain for the merge, and a later aggregation can still shuffle.

**Why this query** — [Q25](#q25-event-enrichment-by-id) computes the same groups and risk sums from a customer-bucketed input. Q32 changes the physical layout to separate the benefit of avoiding exchanges from changes in read volume.

**What are we looking for?**

- **Does the engine recognize compatible event-ID buckets?** Compare `eventIdExchanges` with [Q25](#q25-event-enrichment-by-id). A sort can remain even when both join inputs are already colocated.
- **Does less shuffling reduce total work?** Check read bytes as well as shuffle bytes. The flat table changes physical width and file organization, so timing alone cannot isolate bucket alignment.
- **Are all matched rows preserved?** Compare the complete [Q25](#q25-event-enrichment-by-id) and Q32 fingerprints, including risk sums. A join that loses rows could also appear cheaper.

**Earlier hinted example** — Both plans used sort-merge joins. Q32 eliminated the two event-ID exchanges, while the exchange for final aggregation remained. The aligned plan wrote fewer shuffle bytes but read more Parquet bytes.

| Measure | [Q25](#q25-event-enrichment-by-id) customer buckets | Q32 aligned buckets |
|---|---:|---:|
| Result groups | 665 | 665 |
| Event-ID exchanges | 2 | 0 |
| Shuffle bytes written | 419,818 | 12,841 |
| Local stream bytes | 593,241 | 1,817,651 |

<details>
<summary>SQL template</summary>

```sql
SELECT e.cid, x.classification, count(*) n, sum(x.risk_score) risk
FROM {aligned} e
JOIN {enrichment} x
  ON e.eventid = x.eventid
GROUP BY e.cid, x.classification;
```

</details>

### Q33 Critical machines through a semi join

`distributed` · 1 standard case

Count events whose customer and machine have a matching critical inventory row in the same region as [Q24](#q24-events-on-critical-machines).

**Purpose** — Test an existence check when the result needs no inventory columns.

**Optimization under test** — Existence-only matching with a semi join. The build side can retain just the eligible machine keys and each event contributes at most once.

**Efficient plan** — Filter the inventory and look for a `LeftSemi` join on both identity keys. Check whether the runtime filter reaches the event scan and whether duplicate inventory keys could multiply output rows.

**Why this query** — [Q24](#q24-events-on-critical-machines) uses an inner join and relies on unique inventory keys for identical counts. Q33 expresses existence directly, which remains safe even if a key occurs more than once.

**What are we looking for?**

- **Does the engine emit a left semi join?** Check that only qualifying left-side events flow into the aggregate and the right side supplies membership keys.
- **Does the existence check change pruning or shuffle?** Compare runtime filters, files touched and shuffle bytes with [Q24](#q24-events-on-critical-machines).
- **When should counts agree?** This inventory has one row per machine. With duplicate inventory rows, a semi join still emits a qualifying event once, while an inner join can multiply it.

**Local example** — Spark used a broadcast left semi join. [Q24](#q24-events-on-critical-machines) and Q33 each read 233,989 bytes, wrote 911 shuffle bytes and produced the same 14 groups. Changing the join form alone saved no stream bytes here.

<details>
<summary>SQL template</summary>

```sql
SELECT e.eventtype, count(*) n
FROM {table} e
LEFT SEMI JOIN {inventory} m
  ON e.cid = m.cid
  AND e.sid = m.sid
  AND m.is_critical
  AND m.region = {region}
GROUP BY e.eventtype;
```

</details>

### Q34 Department at event time

`core` · `distributed` · 1 standard case

Join each event to the machine's department history using customer, machine and the event timestamp, then count events by department.

**Purpose** — Test an equality join with a validity interval and a change of ownership halfway through the hour.

**Optimization under test** — Temporal join evaluation using equality keys to narrow candidates before testing a validity interval.

**Efficient plan** — Join by customer and machine first, then evaluate `valid_from <= eventtime` and `eventtime < valid_until` on matching history rows. Check for a keyed join and exactly one valid interval at the handover.

**Why this query** — [Q23](#q23-events-by-inventory-department) assigns the current department to every event. Q34 must use the department at event time. Their department totals can differ while the overall number of assigned events remains equal.

**What are we looking for?**

- **Can the engine use customer and machine as equality keys and apply the time range to a small set of candidate history rows?** Inspect the join keys and interval condition together.
- **Which department owns an event exactly at the half-hour change?** The old interval ends exclusively and the new interval starts inclusively.
- **Does each event have one owner?** Gaps can lose events and overlaps can duplicate them. Compare each department with the reference as well as checking the grand total.

**Local example** — The 128 machines had 256 history rows. Spark used a broadcast hash join with the interval condition and produced 24 department groups covering all 10,000 events.

<details>
<summary>SQL template</summary>

```sql
SELECT m.department, count(*) n
FROM {table} e
JOIN {history} m
  ON e.cid = m.cid
  AND e.sid = m.sid
  AND e.eventtime >= m.valid_from
  AND e.eventtime < m.valid_until
GROUP BY m.department;
```

</details>

## Complex data

Every query here runs on MAP, NESTED, VARIANT and MIXED. MAP stores arrays as JSON text. NESTED exposes a typed HTTP struct. VARIANT uses typed paths. MIXED stores the domain and arrays in a struct, the user agent in MAP and the URL in VARIANT. Compare the same case across all four representations.

### Q35 HTTP leaf and nested-field pruning

`nested` · 4 standard cases + 12 diagnostics

Return each HTTP event ID and its domain across all four representations.

**Purpose** — Test how much of a complex column the reader requests for a single leaf.

**Optimization under test** — Nested column pruning. A typed struct can expose a single leaf to the reader. A MAP key or VARIANT path may require reading a wider physical representation.

**Efficient plan** — Inspect the scan schema for `http.domain` and the filter and output columns. Compare stream bytes with the full HTTP object. For the header diagnostics, check whether omitting the value child saves any reads.

**Why this query** — [Q18](#q18-projection-width) drops entire columns. Q35 asks whether the reader can drop siblings inside one column. [Q36](#q36-http-domain-filter) uses the same domain as a predicate and produces a count.

**What are we looking for?**

- **Can the reader request just the domain?** Inspect the nested scan schema for `http.domain`, then compare with the full five-field HTTP projection for the same IDs.
- **Can it also prune fields inside a repeated struct?** Compare the `names` and `headers` cases. Check that the header value disappears from the requested fields.
- **Do fewer requested fields lead to fewer bytes?** Compare the same projection across the four layouts and verify the corresponding fingerprints before drawing conclusions.

**Local example** — The nested names scan requested only the header name. The full header scan requested both name and value. Each read 244,189 bytes. The schema showed pruning even though this trace showed no byte savings for that pair. The table compares local stream bytes for each projection.

| Layout | Domain only | Five HTTP fields | Header names | Full headers |
|---|---:|---:|---:|---:|
| MAP | 12,206,267 | 12,206,267 | 12,206,267 | 12,206,267 |
| NESTED | 217,165 | 267,101 | 244,189 | 244,189 |
| VARIANT | 12,690,517 | 12,690,517 | 12,690,517 | 12,690,517 |
| MIXED | 222,125 | 12,167,021 | 249,218 | 249,218 |

**Variants** — The `nested` suite adds `http` for the five HTTP fields, `names` for header names and `headers` for full name/value structs. Compare `base` with `http` and `names` with `headers` in each layout. Preserve missing and empty arrays as distinct values.

<details>
<summary>SQL template</summary>

```sql
SELECT eventid, {domain} domain
FROM {table}
WHERE eventtype = 'http_activity';
```

</details>

### Q36 HTTP domain filter

`smoke` · `core` · `nested` · 4 standard cases

Count HTTP requests for a frequent domain selected from the data.

**Purpose** — Compare filtering on a typed child field, a MAP entry and a path inside VARIANT with minimal output cost.

**Optimization under test** — Predicate pushdown on a nested value. Field representation determines whether the scan can use domain statistics or must evaluate an extraction on each candidate row.

**Efficient plan** — Apply the HTTP restriction early and look for the domain equality in the scan filters. A residual filter may remain for correctness. Merge partial counts and compare actual bytes across layouts.

**Why this query** — [Q35](#q35-http-leaf-and-nested-field-pruning) returns every HTTP domain. [Q42](#q42-selective-http-payload-retrieval) returns payload fields for the same matches as Q36. [Q55](#q55-large-domain-watchlists) replaces equality with a large list and uses a different set of matching domains.

**What are we looking for?**

- **How much data must the engine read to evaluate one domain equality?** Compare the requested field paths and bytes across MAP, NESTED, VARIANT and MIXED.
- **Can a typed field be filtered in the reader?** Inspect pushed predicates and residual extraction. A small count does not establish that the filter ran before decoding.
- **Does the same domain match the same requests?** Check all four count values and compare them with [Q42](#q42-selective-http-payload-retrieval)'s output row count.

**Local example** — All layouts counted 111 requests. The MAP version read 12,104,122 bytes and NESTED read 115,484. The result was one aggregate row in each case.

<details>
<summary>SQL template</summary>

```sql
SELECT count(*) n
FROM {table}
WHERE eventtype = 'http_activity'
  AND {domain} = {chosen_domain};
```

</details>

### Q37 Category membership

`nested` · 4 standard cases

Count HTTP requests whose category array contains the string `store`.

**Purpose** — Measure the cost of testing array membership, including conversion from JSON text on the MAP path.

**Optimization under test** — Array membership without multiplying rows. Once a matching category is found, the remaining elements need no further comparisons.

**Efficient plan** — Read the category array, apply `array_contains` within each request and merge partial counts. Inspect the MAP expression for JSON parsing. The absence of `Generate` confirms row preservation, while early exit inside the array needs separate evidence.

**Why this query** — [Q38](#q38-filter-and-transform-header-arrays) must produce all matching elements. [Q55](#q55-large-domain-watchlists) checks one scalar against a constant list. Q37 searches a different stored array in each row for one constant.

**What are we looking for?**

- **Can the engine test membership without generating one row per category?** Look for array membership in the filter and check whether an expansion appears.
- **How expensive is reconstructing a typed array?** Compare JSON parsing on MAP with the typed categories in NESTED and MIXED. Check both CPU and bytes for identical filters.
- **Does one request count only once?** A duplicate matching category must not increase the count. Empty or missing arrays cannot qualify.

**Local example** — All four layouts counted 614 of the 1,200 HTTP requests. NESTED read 114,679 bytes and MIXED read 117,482 for the same logical test.

<details>
<summary>SQL template</summary>

```sql
SELECT count(*) n
FROM {table}
WHERE eventtype = 'http_activity'
  AND array_contains({categories}, 'store');
```

</details>

### Q38 Filter and transform header arrays

`core` · `nested` · 4 standard cases

For each HTTP event, keep headers whose names start with `X-Tag-`, uppercase their values and return the resulting array as JSON.

**Purpose** — Test higher-order functions on arrays of structs while retaining one output row per request.

**Optimization under test** — Higher-order array evaluation without exploding and rebuilding the collection. Only the selected header values need case conversion.

**Efficient plan** — Filter by header name, transform matching values in array order and serialize the resulting array in a projection. Look for one output per HTTP event and no regrouping exchange. Check empty arrays separately from missing ones.

**Why this query** — [Q37](#q37-category-membership) needs a Boolean. Q38 preserves every matching value and its order. [Q39](#q39-expand-and-group-http-headers) deliberately expands the headers because its groups span requests.

**What are we looking for?**

- **Can the engine filter and transform header elements without expanding the number of event rows?** Look for array expressions and check output cardinality.
- **Are order and duplicates preserved?** Verify the uppercase values in their original order. Missing headers should remain null, while an empty array or no matching tags should yield an empty array.
- **Which part of the work is expensive?** Compare input bytes and CPU across layouts. [Q39](#q39-expand-and-group-http-headers) provides a separate example of a plan that expands rows.

**Local example** — There were 219 missing and 119 empty header arrays in the fixture. The query retained all 1,200 HTTP events, including those with no tags to emit.

<details>
<summary>SQL template</summary>

```sql
SELECT eventid, to_json(transform(filter({headers}, h -> h.name LIKE 'X-Tag-%'), h -> upper(h.value))) tags
FROM {table}
WHERE eventtype = 'http_activity';
```

</details>

### Q39 Expand and group HTTP headers

`smoke` · `core` · `nested` · 4 standard cases

Expand each header array into individual rows, then count occurrences and sum value lengths by header name.

**Purpose** — Measure row multiplication and the shuffle needed to regroup a repeated field.

**Optimization under test** — Local aggregation after row expansion. Repeated header names can be combined before data moves between partitions.

**Efficient plan** — Filter to HTTP events, expand each array once with `Generate`, then compute partial counts and value lengths by name. Check how many expanded rows reach the exchange after local aggregation.

**Why this query** — [Q40](#q40-reduce-headers-inside-each-event) can reproduce the grand total of characters without expanding rows, but it groups by customer and cannot answer the per-name question. [Q43](#q43-join-expanded-headers-to-known-domains) also expands headers and then joins a filtered subset.

**What are we looking for?**

- **How large does the intermediate result become?** Compare the number of header entries with the request count and the much smaller set of final names.
- **Can the engine aggregate near the expansion before shuffling?** Look for partial aggregation after `Generate` and measure shuffle bytes. Repeated names should increase counts.
- **Do lengths reconcile?** Missing and empty arrays add no header rows. Sum character totals across all names and compare with [Q40](#q40-reduce-headers-inside-each-event) across all customers.

**Local example** — The 1,200 requests contained 6,449 header entries and produced 128 name groups. The header values contained 47,734 characters in total.

| MAP measure | Q39 expand | [Q40](#q40-reduce-headers-inside-each-event) reduce |
|---|---:|---:|
| HTTP requests | 1,200 | 1,200 |
| Output groups | 128 | 16 |
| Total header value characters | 47,734 | 47,734 |
| Stream bytes | 12,104,122 | 12,106,830 |
| Shuffle bytes written | 1,235 | 0 |

<details>
<summary>SQL template</summary>

```sql
SELECT h.name, count(*) n, sum(length(h.value)) chars
FROM {table}
LATERAL VIEW explode({headers}) a AS h
WHERE eventtype = 'http_activity'
GROUP BY h.name;
```

</details>

### Q40 Reduce headers inside each event

`nested` · 4 standard cases

Sum header value lengths within each request and then aggregate those lengths by customer.

**Purpose** — Compare per-row array reduction with [Q39](#q39-expand-and-group-http-headers)'s expansion and regrouping.

**Optimization under test** — Reduction inside each row. An accumulator can traverse the header values once and emit one scalar per event.

**Efficient plan** — Look for an array `aggregate` expression feeding a sum by customer, with no `Generate`. If the scan preserves customer grouping, both stages of the customer sum can stay local.

**Why this query** — [Q39](#q39-expand-and-group-http-headers) needs one group per header name. Q40 can exploit the existing customer buckets. Compare the total characters across groups, since the group keys and output rows differ.

**What are we looking for?**

- **Can the engine compute a sum inside each row and shuffle only customer totals?** Check for a per-array reduction and whether the plan avoids `Generate`.
- **Does avoiding expansion also reduce input?** Compare bytes, CPU and shuffle separately with [Q39](#q39-expand-and-group-http-headers). The queries group by different keys, which also affects redistribution.
- **How are empty and missing arrays handled?** The empty array contributes zero. A missing array produces null for the outer sum. The overall character total should match [Q39](#q39-expand-and-group-http-headers).

**Local example** — The MAP plan emitted 16 customer groups and wrote zero shuffle bytes. Its total was the same 47,734 characters as [Q39](#q39-expand-and-group-http-headers), whose MAP plan wrote 1,235 shuffle bytes.

<details>
<summary>SQL template</summary>

```sql
SELECT cid, sum(aggregate({headers}, 0L, (acc, h) -> acc+length(h.value))) chars
FROM {table}
WHERE eventtype = 'http_activity'
GROUP BY cid;
```

</details>

### Q41 Group by domain and user agent

`nested` · 4 standard cases

Group HTTP requests by domain and user agent, counting requests and summing URL lengths.

**Purpose** — Test multiple field extractions in the same scan with two string grouping keys.

**Optimization under test** — Reuse of field extraction across grouping and aggregation. Two string keys determine how many groups each task must retain.

**Efficient plan** — Extract the domain, agent and URL from the same HTTP scan. Compute lengths and partial counts locally, then exchange grouped states by domain and agent. Inspect the scan schema and peak memory as key cardinality grows.

**Why this query** — [Q42](#q42-selective-http-payload-retrieval) extracts the same three fields for selected requests. Q41 uses all HTTP requests and groups by two of the fields. [Q44](#q44-domains-with-the-most-distinct-urls) adds URL deduplication and ranking.

**What are we looking for?**

- **What happens when one query needs all three storage representations?** In MIXED, confirm that the scan requests the typed domain, MAP user agent and VARIANT URL.
- **Does the second grouping key increase the number of groups enough to drive shuffle or spill?** Inspect the number of domain/agent combinations and peak memory.
- **Are the results equivalent across layouts?** Compare each group's request count and summed URL character length, including repeated URLs.

**Local example** — The 1,200 requests formed 787 groups. MIXED read 12,026,171 bytes for these three fields, compared with 118,286 for [Q36](#q36-http-domain-filter)'s domain filter alone. Their different predicates and aggregation work also affect cost.

<details>
<summary>SQL template</summary>

```sql
SELECT {domain} domain, {agent} agent, count(*) n, sum(length({url})) chars
FROM {table}
WHERE eventtype = 'http_activity'
GROUP BY {domain}, {agent};
```

</details>

### Q42 Selective HTTP payload retrieval

`core` · `nested` · 4 standard cases

Apply [Q36](#q36-http-domain-filter)'s domain filter and return ID, domain, user agent and URL for every matching request.

**Purpose** — Measure the incremental cost of retrieving sibling fields after a selective filter.

**Optimization under test** — Late retrieval of sibling fields. A reader may decide which requests qualify from the domain before fetching the user agent and URL.

**Efficient plan** — Look for the domain filter below the final projection. On MIXED, check whether evaluating the typed domain first reduces reads of the MAP and VARIANT payloads. Use byte ranges to verify savings.

**Why this query** — [Q36](#q36-http-domain-filter) supplies the matched count on each layout. Q42 must produce that many complete rows. [Q10](#q10-payloads-for-the-selective-count) tests a similar idea with scalar predicates and a complete MAP payload.

**What are we looking for?**

- **Can the engine defer the user agent and URL until it knows the domain matches?** Compare the scan schema and bytes with [Q36](#q36-http-domain-filter) on the same layout.
- **What does projecting several representations cost?** Check whether MIXED needs both its residual MAP and VARIANT column for the qualifying rows.
- **Is the domain evaluated consistently?** Check the same set of IDs across layouts and compare their count with [Q36](#q36-http-domain-filter). Check the optimized plan for repeated extraction.

**Local example** — For the same 111 matches, MIXED read 118,286 bytes for [Q36](#q36-http-domain-filter) and 12,130,010 for Q42. NESTED went from 115,484 to 230,238 bytes.

| Layout | [Q36](#q36-http-domain-filter) count, bytes | Q42 projected fields, bytes |
|---|---:|---:|
| MAP | 12,104,122 | 12,206,267 |
| NESTED | 115,484 | 230,238 |
| VARIANT | 12,586,909 | 12,690,517 |
| MIXED | 118,286 | 12,130,010 |

<details>
<summary>SQL template</summary>

```sql
SELECT eventid, {domain} domain, {agent} agent, {url} url
FROM {table}
WHERE eventtype = 'http_activity'
  AND {domain} = {chosen_domain};
```

</details>

### Q43 Join expanded headers to known domains

`nested` · 4 standard cases

Expand HTTP headers, retain entries named `Host`, join their values to the distinct domain table and count matches by domain.

**Purpose** — Measure filtering and joining after a collection has expanded into many rows.

**Optimization under test** — Early reduction of expanded rows before joining a small dictionary. Only the Host values need a domain lookup.

**Efficient plan** — Restrict to HTTP events, discard non-Host entries at or immediately after expansion, then probe the domain table. Broadcast the dictionary when small and combine counts locally before the final exchange.

**Why this query** — [Q39](#q39-expand-and-group-http-headers) processes every header. Q43 measures how effectively the engine can narrow that larger stream before a join. [Q23](#q23-events-by-inventory-department) joins scalar keys that already exist in the source rows.

**What are we looking for?**

- **How many entries reach the join?** Check that the header-name filter removes non-Host entries before the domain lookup, and inspect the order of the generator, filter and join.
- **Does the engine broadcast the small domain dictionary?** Check the build side and whether a further exchange is needed to aggregate by domain.
- **Can the join multiply rows?** The domain table is unique. Repeated matching Host entries count separately, and unknown hosts should drop out.

**Local example** — The fixture contained 862 Host entries among 6,449 headers. The MAP plan broadcast the domain side and returned 249 matching domain groups out of 254 known domains.

<details>
<summary>SQL template</summary>

```sql
WITH h AS (
  SELECT head.value host
  FROM {table}
  LATERAL VIEW explode({headers}) a AS head
  WHERE eventtype = 'http_activity'
    AND head.name = 'Host'
)
SELECT d.domain, count(*) n
FROM h
JOIN {domains} d
  ON h.host = d.domain
GROUP BY d.domain;
```

</details>

### Q44 Domains with the most distinct URLs

`nested` · 4 standard cases

For each domain, count distinct URLs and sum response body bytes, then rank the first 100 domains by distinct URLs.

**Purpose** — Combine nested string extraction, exact distinct aggregation, a scalar sum and a bounded sort.

**Optimization under test** — Exact URL deduplication combined with a sum that must retain every response, followed by bounded ranking.

**Efficient plan** — Combine response bytes by domain and URL before merging distinct URL keys across tasks. Finish the domain totals before selecting the top 100 with the domain tie breaker. Verify repeated URLs still contribute all their bytes.

**Why this query** — [Q03](#q03-machines-contacting-each-destination) combines a distinct count with a row count on scalar keys. Q44 extracts long URL strings and adds a final ranking. [Q41](#q41-group-by-domain-and-user-agent) needs neither distinct URLs nor a ranking.

**What are we looking for?**

- **Does the engine compute an exact distinct URL count and a regular byte sum in the same aggregation?** Inspect intermediate grouping keys, memory and exchanges.
- **Are duplicate URLs handled correctly?** Two responses for one URL add one distinct URL and both response sizes.
- **Can the engine limit after grouping?** Check for a bounded Top N, descending URL counts and alphabetical ties. Compare the ordered results across layouts.

**Local example** — All four layouts returned the same ordered 100 domains. The first domain had 111 distinct URLs and 178,509,097 total response bytes.

<details>
<summary>SQL template</summary>

```sql
SELECT {domain} domain, count(DISTINCT {url}) urls, sum(http_response__body_length) bytes
FROM {table}
WHERE eventtype = 'http_activity'
GROUP BY {domain}
ORDER BY urls DESC, domain
LIMIT 100;
```

</details>

## Ordering and set operations

These queries check properties that can be easy to lose during optimization, including the scope of a condition, total ordering, overlap and the grouping key of a correlated calculation.

### Q45 Network byte totals

`full` only · 1 standard case

For each customer, sum inbound plus outbound bytes and separately sum the recorded traffic bytes for connections to destination port 443.

**Purpose** — Test arithmetic and conditional aggregation on narrow numeric fields.

**Optimization under test** — Shared arithmetic and conditional aggregation. A single pass can maintain both byte totals without splitting the scan by port.

**Efficient plan** — Push down the network event filter and read only customer, port and byte fields plus the filter column. Keep the port test inside its sum and combine both totals by customer in one aggregation.

**Why this query** — [Q03](#q03-machines-contacting-each-destination) reads the same event class and groups by destination across customers. Q45 keeps customer grouping and measures numeric expression work without distinct state.

**What are we looking for?**

- **Can a single narrow scan feed both sums?** Check that only the customer, event type, port and required byte counters enter the scan.
- **Is the condition scoped correctly?** A connection on another port must still contribute to the first sum. Filtering the whole query to port 443 would change the answer.
- **Do the totals use the intended fields?** Validate the sum of inbound plus outbound bytes separately from the port-specific recorded traffic bytes.

**Local example** — Of 1,800 network events, 1,256 used destination port 443. Moving the port test into the scan filter would drop 544 events from the first calculation.

<details>
<summary>SQL template</summary>

```sql
SELECT cid, sum(traffic__bytes_in + traffic__bytes_out) bytes,
       sum(CASE WHEN dst_endpoint__port = 443 THEN traffic__bytes ELSE 0 END) tls_port_bytes
FROM {table}
WHERE eventtype = 'network_activity'
GROUP BY cid;
```

</details>

### Q46 Global event ordering

`distributed` · 1 standard case

The [timing runner](local-comparison.md#result-consumption-and-timing)
checks executed ordering evidence. Earlier Trino measurements with an outer
fingerprint aggregate lost the sort and are invalid for Q46.

Return event time, ID, customer and machine for every event, ordered by time and then ID.

**Purpose** — Model a chronological export across all customers and measure the cost of producing the complete ordered result.

**Optimization under test** — Range partitioning and full sorting. The storage order starts with event type, so per-file time order cannot establish a single chronological stream.

**Efficient plan** — Project the four required fields, distribute nonoverlapping ranges of time and ID, then sort each range. Check order across partition boundaries, shuffle volume, memory and disk spill as the input grows.

**Why this query** — [Q19](#q19-latest-events-for-a-customer) can discard all but the latest 100 candidates. [Q54](#q54-any-100-sparse-events) can stop at any 100 matches. Q46 must consume every event in global order, which makes it a distributed stress test.

**What are we looking for?**

- **How does the engine establish one order across partitions?** Look for a range exchange on time and ID followed by sorting within each resulting partition.
- **What is the cost of ordering the entire input?** Compare shuffle, peak task memory and spill with the bounded Top N plan in [Q19](#q19-latest-events-for-a-customer). Their input scopes also differ.
- **Is the result ordered even across partition boundaries?** Check all rows and use the ID to break time ties. A multiset fingerprint would also match a randomly permuted result.

**Local example** — Spark range-partitioned and sorted all 10,000 rows. The two repetitions wrote 282,947 and 283,003 shuffle bytes. Both passed the complete order check.

<details>
<summary>SQL template</summary>

```sql
SELECT eventtime, eventid, cid, sid
FROM {table}
ORDER BY eventtime, eventid;
```

</details>

### Q47 Deduplicate overlapping event sets

`distributed` · 1 standard case

Combine HTTP event IDs and all event IDs for one customer with `UNION ALL`, then remove duplicates.

**Purpose** — Test the cost of reading overlapping branches and enforcing uniqueness across them.

**Optimization under test** — Early duplicate elimination for overlapping branches. A local reduction can shrink the data sent to the global distinct stage.

**Efficient plan** — Apply each branch's filter near its scan, carry only `eventid` through `Union` and deduplicate by ID across partitions. A single scan with an OR predicate can also work if it preserves distinct semantics.

**Why this query** — [Q20](#q20-two-exact-distinct-counts) counts distinct values within each customer. Q47 must emit the unique IDs themselves and remove duplicates that cross branch boundaries, including HTTP events for the chosen customer.

**What are we looking for?**

- **Can the engine prune each branch independently?** Inspect the HTTP scan and customer scan separately, then look for the union and the exchange used to remove duplicates.
- **How much overlap must the engine remove?** Compare the two branch counts with their intersection. Overlap changes the number of records that reach the final result.
- **Is each ID emitted once?** The correct result size is the HTTP count plus the customer count minus the count of HTTP events belonging to that customer.

**Local example** — The two inputs contained 1,200 and 2,524 IDs. They shared 318 IDs, so the union had 3,406 unique events. Simply concatenating the branches would return 3,724 rows.

<details>
<summary>SQL template</summary>

```sql
SELECT DISTINCT eventid
FROM (
  SELECT eventid FROM {table} WHERE eventtype = 'http_activity'
  UNION ALL
  SELECT eventid FROM {table} WHERE cid = {customer}
) u;
```

</details>

### Q48 HTTP latency above each customer's average

`distributed` · 1 standard case

Count HTTP requests whose latency is strictly greater than the average HTTP latency for the same customer.

**Purpose** — Check how the optimizer handles a correlated scalar aggregate.

**Optimization under test** — Decorrelation of a scalar subquery. All requests for one customer share the same average, so computing it once can replace repeated work.

**Efficient plan** — Look for one aggregate by customer over HTTP events and a keyed join back to the filtered events, or an equivalent window. Apply the strict latency comparison before counting. Two scans can still avoid per-row subqueries.

**Why this query** — [Q24](#q24-events-on-critical-machines) reads a filter from a separate dimension. Q48 derives its own filter threshold from the fact table. [Q12](#q12-launches-without-a-network-contact) asks only whether a correlated match exists.

**What are we looking for?**

- **Does the optimizer compute one average per customer and join it back?** Look for a grouped aggregate and an equality join on customer, with the latency comparison still present.
- **How much work is repeated?** Inspect both HTTP scan branches and the strategy used to distribute the small averages table. The number of distinct files opened cannot tell you how many times a branch read them.
- **Whose average is used?** A request equal to its own customer's mean must be excluded. A customer with no above-average requests contributes no group.

**Local example** — Spark broadcast the grouped averages and applied the latency comparison in the join. All 16 customers had at least one request above their own average.

<details>
<summary>SQL template</summary>

```sql
SELECT e.cid, count(*) n
FROM {table} e
WHERE e.eventtype = 'http_activity'
  AND e.http_response__latency > (
    SELECT avg(s.http_response__latency)
    FROM {table} s
    WHERE s.eventtype = 'http_activity' AND s.cid = e.cid
  )
GROUP BY e.cid;
```

</details>

## Parquet page indexes

The [Trino comparison](local-analytics.md#parquet-page-indexes) alternates `bench.parquet_use_column_index` off and on for the five base cases. Each pair uses one pinned MAP snapshot. For Q49, Q50, Q51 and Q53, the positive `ParquetColumnIndexRowsFiltered` counter must equal the drop in physical input positions. Q52 is the negative control. A missing counter stays null.

### Q49 File activity for one busy machine

`smoke` · `page-index` · 1 standard case

Count file events and sum severity for a calibrated customer and machine.

**Purpose** — Establish how much pruning the first three sort keys provide inside surviving row groups.

**Optimization under test** — Parquet page pruning inside surviving row groups. Fixing event type, customer and machine identifies a contiguous portion of the physical sort order.

**Efficient plan** — Check bucket and file pruning first. In the paired Trino scans, look for fewer input positions with column indexes enabled and reconcile the difference with the skipped-row counter. Check bytes independently.

**Why this query** — [Q50](#q50-narrow-time-interval-on-the-same-machine) adds a time interval to this same machine. [Q53](#q53-disjoint-machine-ids) replaces the single machine with two separated IDs. Q49 provides the single-run baseline for both.

**What are we looking for?**

- **How many positions remain after partition, file and row-group pruning?** Use the index-off scan as the baseline for this exact customer, machine and event type.
- **Does the index skip additional rows within those groups?** Compare the drop in physical input positions with `ParquetColumnIndexRowsFiltered`. Both settings must agree on count and severity sum.
- **Is skipping profitable for a narrow result?** Check physical input bytes and CPU as well as positions. Reading index metadata can outweigh small data-page savings.

**Local example** — Trino returned 267 matches in both modes. Physical input fell from 5,046 positions to 770, yet bytes rose from 378,566 to 396,657. Use [Q50](#q50-narrow-time-interval-on-the-same-machine) to test the last sort key.

| Trino measure | Q49 one machine | [Q50](#q50-narrow-time-interval-on-the-same-machine) plus time | [Q53](#q53-disjoint-machine-ids) two machines |
|---|---:|---:|---:|
| Input positions with index off | 5,046 | 5,046 | 5,046 |
| Input positions with index on | 770 | 770 | 700 |
| Positions skipped | 4,276 | 4,276 | 4,346 |
| Input bytes with index off | 378,566 | 402,078 | 378,566 |
| Input bytes with index on | 396,657 | 415,464 | 396,585 |

<details>
<summary>SQL template</summary>

```sql
SELECT count(*) n, sum(severity_id) severity
FROM {table}
WHERE eventtype = 'file_activity'
  AND cid = {page_cid}
  AND sid = {page_sid};
```

</details>

### Q50 Narrow time interval on the same machine

`page-index` · 1 standard case

Repeat [Q49](#q49-file-activity-for-one-busy-machine) for a half-open interval covering about the middle 5% of the machine's distinct timestamps.

**Purpose** — Test the usefulness of the final sort key when the first three keys are fixed.

**Optimization under test** — Pruning by the last sort key. Time bounds can narrow a machine's run only when the page boundaries and recorded time ranges allow it.

**Efficient plan** — Compare the index-off and index-on scan for Q50 first. Then compare surviving positions with [Q49](#q49-file-activity-for-one-busy-machine). If both scans reach the same pages, the residual time filter can still remove rows without saving page reads.

**Why this query** — [Q49](#q49-file-activity-for-one-busy-machine) selects the entire machine run. Q50 isolates the additional time restriction. [Q52](#q52-equal-selectivity-on-unsorted-ids) returns the same number of events through an unsorted key, providing a locality control.

**What are we looking for?**

- **Does the time interval remove additional pages after the machine filter?** Compare index-on positions with [Q49](#q49-file-activity-for-one-busy-machine). The last sort key helps only when the reader can exclude more candidate data.
- **How selective is the interval in rows?** Compare the count with [Q49](#q49-file-activity-for-one-busy-machine). Tied timestamps stay together and the end bound is excluded.
- **Are the controls comparable?** [Q51](#q51-full-map-for-the-time-interval) must emit the same number of records. [Q52](#q52-equal-selectivity-on-unsorted-ids) must count the same number, although it selects different events.

**Local example** — Adding the time condition reduced matches from 267 to 13. Trino still read 770 positions with indexes enabled in both queries. This run showed no additional page reduction from the narrower interval.

<details>
<summary>SQL template</summary>

```sql
SELECT count(*) n, sum(severity_id) severity
FROM {table}
WHERE eventtype = 'file_activity'
  AND cid = {page_cid}
  AND sid = {page_sid}
  AND eventtime >= TIMESTAMP {page_start}
  AND eventtime < TIMESTAMP {page_end};
```

</details>

### Q51 Full MAP for the time interval

`page-index` · `selective-decoding` · 1 standard case

Use exactly [Q50](#q50-narrow-time-interval-on-the-same-machine)'s predicate and return each event ID with the complete attribute MAP serialized as canonical JSON.

**Purpose** — Test whether page pruning on narrow keys avoids reads of a much larger payload.

**Optimization under test** — Using row ranges selected on narrow keys to avoid fetching unrelated pages of a wide MAP column.

**Efficient plan** — Look for reduced physical input bytes with the page index enabled, alongside fewer scanned positions. Confirm the full canonical payload for every returned ID. Page selection and the number of MAP values decoded are separate measurements.

**Why this query** — [Q50](#q50-narrow-time-interval-on-the-same-machine) uses the identical filters with a narrow aggregate. Q51 makes skipped payload reads visible. Compare the index on and off within each query because the projections and result sinks differ.

**What are we looking for?**

- **Can filtering scalar columns first save reads of a much larger MAP?** Compare index off and on for the same payload query, then use [Q50](#q50-narrow-time-interval-on-the-same-machine) as the narrow control.
- **Does skipping rows translate into fewer physical bytes?** Compare the change in positions with the change in input bytes. A narrow scan and a payload scan can have similar position counts but very different savings.
- **Did the engine retrieve the complete payload for every match?** Check the canonical JSON fingerprints across Spark and both Trino settings. Use [Q52](#q52-equal-selectivity-on-unsorted-ids)'s payload case for a less clustered selection.

**Local example** — Trino skipped 4,276 positions, just as in [Q50](#q50-narrow-time-interval-on-the-same-machine). Here physical input fell from 6,543,821 to 2,982,100 bytes, about 54%. The wider projection made the byte savings visible.

| Trino measure | [Q50](#q50-narrow-time-interval-on-the-same-machine) narrow | Q51 with MAP |
|---|---:|---:|
| Matching events | 13 | 13 |
| Positions skipped | 4,276 | 4,276 |
| Input bytes with index off | 402,078 | 6,543,821 |
| Input bytes with index on | 415,464 | 2,982,100 |

<details>
<summary>SQL template</summary>

```sql
SELECT eventid, to_json(map_from_entries(array_sort(map_entries(attributes)))) payload
FROM {table}
WHERE eventtype = 'file_activity'
  AND cid = {page_cid}
  AND sid = {page_sid}
  AND eventtime >= TIMESTAMP {page_start}
  AND eventtime < TIMESTAMP {page_end};
```

</details>

### Q52 Equal selectivity on unsorted IDs

`page-index` · `selective-decoding` · 1 standard case + 1 diagnostic

Count rows and sum severity in a central range of unsorted event IDs calibrated to match [Q50](#q50-narrow-time-interval-on-the-same-machine)'s row count.

**Purpose** — Use an unsorted column as a negative control for page indexes. This tests how much the physical ordering of matches matters when the number of matches stays fixed.

**Optimization under test** — A negative control for page pruning. Unsorted UUID values can give nearly every page a range overlapping the predicate, even for very few hits.

**Efficient plan** — When the ranges overlap, expect the reader to evaluate the residual predicate across the candidate pages. Check unchanged input positions and measure any extra index bytes. An absent skip counter alone cannot establish zero savings.

**Why this query** — [Q50](#q50-narrow-time-interval-on-the-same-machine) holds the number of hits constant on sorted keys. Q52 changes the matching events and their physical spread. Compare its payload variant with [Q51](#q51-full-map-for-the-time-interval) to see how locality affects wide reads.

**What are we looking for?**

- **Can two equally selective predicates skip different amounts of data?** [Q50](#q50-narrow-time-interval-on-the-same-machine) follows the sort keys. Q52 filters an unsorted UUID range, so many pages can contain IDs on both sides of the interval.
- **What does the index cost when it skips nothing?** Compare Q52's input bytes and CPU with the index off and on. The control expects unchanged positions and no positive skipped-row counter. An absent counter by itself is inconclusive.
- **How scattered are the matches?** Compare [Q51](#q51-full-map-for-the-time-interval) with Q52's payload variant using `payload-locality.json`. Check the number of matching pages and files before comparing bytes. The base queries should agree on counts, while the severity sums can differ.

**Local example** — Both filters matched 13 events. [Q50](#q50-narrow-time-interval-on-the-same-machine)'s matches occupied one MAP value page in one file. Q52's occupied 11 pages across four files. Trino read 30,702 extra bytes with the index enabled on Q52 and skipped no positions. The zero below comes from unchanged input positions. Trino omitted the skipped-row counter for this control.

| Trino measure | [Q50](#q50-narrow-time-interval-on-the-same-machine) sorted keys | Q52 unsorted IDs |
|---|---:|---:|
| Matching events | 13 | 13 |
| Severity sum | 136 | 236 |
| Input positions with index off | 5,046 | 10,000 |
| Input positions with index on | 770 | 10,000 |
| Positions skipped | 4,276 | 0 |
| Input bytes with index off | 402,078 | 1,007,577 |
| Input bytes with index on | 415,464 | 1,038,279 |

**Variants** — The `selective-decoding` suite adds `payload` with [Q51](#q51-full-map-for-the-time-interval)'s ID and canonical MAP projection. Compare `payload-locality.json` and traced bytes. Matching rows occupy more pages, but the files and payload sizes also change.

<details>
<summary>SQL template</summary>

```sql
SELECT count(*) n, sum(severity_id) severity
FROM {table}
WHERE eventid >= {page_low}
  AND eventid < {page_high};
```

</details>

### Q53 Disjoint machine IDs

`page-index` · 1 standard case

Count file events and sum severity for the first and last active machine IDs in the selected customer, using one `IN` predicate.

**Purpose** — Test whether the reader skips pages between separated matches in a sorted column.

**Optimization under test** — Preservation of disjoint ranges through predicate pushdown. The two machine IDs can identify separate page ranges with a gap between them.

**Efficient plan** — Look for both IDs in the scan constraint. With Trino indexes enabled, compare skipped positions with the pages covering each endpoint. Use page ranges to distinguish skipping the gap from pruning pages outside both endpoints.

**Why this query** — [Q49](#q49-file-activity-for-one-busy-machine) tests a single machine. [Q55](#q55-large-domain-watchlists) tests the cost of thousands of literals. Q53 keeps the list at two so the important variable is the distance between IDs in the sorted column.

**What are we looking for?**

- **Can the reader exploit two separated keys?** Look for the two discrete machine IDs in the predicate. Treating them as one broad interval would admit all the IDs in between.
- **How much work disappears?** Compare index-off and index-on positions, bytes and CPU for this query. The two IDs define a different population from [Q49](#q49-file-activity-for-one-busy-machine)'s single machine.
- **Are both endpoints represented?** Verify the combined event count and severity sum. The skipped-row counter gives a total. To locate skips specifically between the keys, inspect page ranges against the physical sort order.

**Local example** — The two machines contributed 260 events. Trino reduced physical input from 5,046 to 700 positions, skipping 4,346. Bytes still increased from 378,566 to 396,585.

<details>
<summary>SQL template</summary>

```sql
SELECT count(*) n, sum(severity_id) severity
FROM {table}
WHERE eventtype = 'file_activity'
  AND cid = {page_cid}
  AND sid IN ({page_sids});
```

</details>

## Limits and watchlists

### Q54 Any 100 sparse events

`core` · 1 standard case · `sparse`

Return any 100 events whose ID ends in `0000` or `0001`, across all customers.
For uniformly distributed hexadecimal suffixes about one event in 32,768
qualifies. The suffixes stay fixed across datasets. A small fixture can have
fewer than 100 matches, including none.

**Purpose** — Measure how much input an engine reads to find 100 scattered matches.

**Optimization under test** — Early termination of a filtered scan. The suffix
filter is independent of the customer buckets and sort keys.

**Efficient plan** — Look for a terminal limit such as Spark's `CollectLimit`
above the filtered projection, with no sort. Check how much input the timed
action actually requested. Parallel readers can scan ahead.

**Why this query** — [Q19](#q19-latest-events-for-a-customer) must find the
latest events for one customer. Q54 can stop at any 100 matches. The predicates
also differ, so the timing gap alone cannot isolate the cost of ordering.

**What are we looking for?**

- **Did the scan stop early?** Compare files opened, tasks or splits started and physical input bytes against a full scan. An engine can return 100 rows even if it reads every file.
- **How widely are matches spread?** On the 32,828,125-row M snapshot, 950 events qualified across 202 of 205 files. No file held more than 11 matches.
- **Is the subset valid?** Check exactly `min(100, eligible rows)` distinct event IDs and all four projected values against qualifying events in the pinned snapshot. Use the rows returned by the timed action. Another run may choose a different subset.

<details>
<summary>SQL template</summary>

```sql
SELECT eventtime, eventid, eventtype, severity_id
FROM {table}
WHERE eventid LIKE '%0000' OR eventid LIKE '%0001'
LIMIT 100;
```

</details>

### Q55 Large domain watchlists

`planning` · 6 standard cases

Find HTTP event IDs whose domain appears in a literal `IN` list. Run 10, 1,000 and 10,000 distinct domains against both MAP and the typed NESTED domain.

**Purpose** — Isolate the cost of a growing watchlist from changes in the number of matches. The same ten observed domains appear in every list. The extra entries are absent from this snapshot’s HTTP traffic.

**Optimization under test** — Efficient membership lookup for a large constant list. Building a reusable set can reduce comparisons per row while increasing SQL processing and setup costs.

**Efficient plan** — Inspect the transition from `IN` to a set lookup such as `INSET`. Check scan pushdown separately. Compare SQL creation time, executor CPU and bytes within each layout while the matching events stay fixed.

**Why this query** — [Q53](#q53-disjoint-machine-ids) uses two sorted machine IDs to test page gaps. Q55 varies list length on the HTTP domain from 10 to 10,000. [Q36](#q36-http-domain-filter) selects one domain and cannot reveal how list construction scales.

**What are we looking for?**

- **How expensive is submitting a large statement?** Compare `sqlBytes`, `sqlCreationSeconds` and total wall time within one layout. The creation interval includes the call across the Python and JVM boundary. Some planning can still happen afterwards.
- **How does the engine evaluate membership?** Inspect the filter for `IN` or `INSET`, then check which predicates reached the scan. Compare executor CPU and bytes at the same list size. A set lookup can still require reading an entire MAP.
- **Do all six cases agree?** Compare event-ID fingerprints and the independently calculated count. Check `domain-list-selection.json` for the ten matching domains. Matching counts alone can hide a change in which events were returned.

**Local example** — All six cases returned the same 78 of 1,200 HTTP events. Spark switched to `INSET` for both larger lists. Stream bytes stayed at 12,206,267 for MAP and 217,165 for NESTED across all sizes. The SQL grew considerably even though the read volume stayed constant within each layout.

| Distinct literals | Spark filter | MAP SQL bytes | NESTED SQL bytes | Matching events |
|---|---|---:|---:|---:|
| 10 | `IN` | 494 | 438 | 78 |
| 1,000 | `INSET` | 15,461 | 15,405 | 78 |
| 10,000 | `INSET` | 159,706 | 159,650 | 78 |

<details>
<summary>SQL template</summary>

```sql
SELECT eventid
FROM {table}
WHERE eventtype = 'http_activity'
  AND {domain} IN ({domain_list});
```

</details>

## Common table expressions

### Q56 CTE reuse and materialization

`windows` · `distributed` · 4 standard cases

Find machines that transferred more bytes than the mean for network-active machines in their customer. Return each machine's bytes, the group total and the number of machines used for the comparison.

**Purpose** — Determine whether two consumers of the same per-machine totals cause the engine to read and aggregate network events twice.

**Optimization under test** — The optimizer can compute the common table expression (CTE) once and share its result, or inline it into both branches. Inlining can help when each branch can push different predicates into the scan.

**Efficient plan** — Look for a single per-machine aggregate feeding both branches. The `window` case can skip the join and evaluate the customer sum and count together over each complete partition. A physical sort by customer may still occur without a SQL `ORDER BY`.

**Why this query** — [Q45](#q45-network-byte-totals) aggregates traffic once. [Q48](#q48-http-latency-above-each-customers-average) tests decorrelation. Q56 explicitly refers to one grouped result twice and includes the equivalent SQL without a CTE.

**What are we looking for?**

- **Which result did the engine share?** Locate both aggregations by `cid, sid` in the plan if present. A broadcast of customer totals can serve both runtime pruning and the join while the per-machine totals are still computed twice.
- **Does the CTE save work?** Compare `base`, `subqueries` and `window` on identical fingerprints. Check scan nodes, stream bytes, CPU, shuffle and spill. Look for an extra sort or partition buffering in the window case.
- **Can the branches filter independently?** In `filtered`, the customer restriction can reach both sides. The busiest machine must remain eligible as a candidate even though it is excluded from the mean. Check the returned group total and count, including strict exclusion of ties.

**Local example** — The window, CTE and repeated subqueries returned the same 29 machines. The window used a single scan and a customer sort. The two join plans each scanned twice and shared a broadcast of customer totals between pruning and the join. The filtered case compared one customer's machines against the mean of six peers.

| Spark measure | Base CTE | Filtered CTE | Repeated subqueries | Window |
|---|---:|---:|---:|---:|
| Output machines | 29 | 2 | 29 | 29 |
| Scan nodes including subqueries | 2 | 2 | 2 | 1 |
| Of which inside subqueries | 1 | 0 | 1 | 0 |
| Aggregate nodes including partial stages | 6 | 6 | 6 | 2 |
| Reused exchanges | 1 | 0 | 1 | 0 |
| Stream bytes | 249,818 | 129,036 | 249,818 | 124,909 |
| Unique stream bytes | 124,579 | 63,604 | 124,579 | 124,579 |

<details>
<summary>SQL templates</summary>

```sql
-- base
WITH traffic AS (
  SELECT cid, sid, sum(traffic__bytes) machine_bytes
  FROM {table}
  WHERE eventtype = 'network_activity'
  GROUP BY cid, sid
)
SELECT m.cid, m.sid, m.machine_bytes, a.total_bytes, a.machines
FROM traffic m
JOIN (
  SELECT cid, sum(machine_bytes) total_bytes, count(*) machines
  FROM traffic
  GROUP BY cid
) a ON m.cid = a.cid
WHERE m.machine_bytes * a.machines > a.total_bytes;

-- filtered
WITH traffic AS (
  SELECT cid, sid, sum(traffic__bytes) machine_bytes
  FROM {table}
  WHERE eventtype = 'network_activity'
  GROUP BY cid, sid
)
SELECT m.cid, m.sid, m.machine_bytes, a.total_bytes, a.machines
FROM traffic m
JOIN (
  SELECT cid, sum(machine_bytes) total_bytes, count(*) machines
  FROM traffic
  WHERE sid <> {machine}
  GROUP BY cid
) a ON m.cid = a.cid
WHERE m.cid = {customer}
  AND m.machine_bytes * a.machines > a.total_bytes;

-- subqueries
SELECT m.cid, m.sid, m.machine_bytes, a.total_bytes, a.machines
FROM (
  SELECT cid, sid, sum(traffic__bytes) machine_bytes
  FROM {table}
  WHERE eventtype = 'network_activity'
  GROUP BY cid, sid
) m
JOIN (
  SELECT cid, sum(machine_bytes) total_bytes, count(*) machines
  FROM (
    SELECT cid, sid, sum(traffic__bytes) machine_bytes
    FROM {table}
    WHERE eventtype = 'network_activity'
    GROUP BY cid, sid
  ) t
  GROUP BY cid
) a ON m.cid = a.cid
WHERE m.machine_bytes * a.machines > a.total_bytes;

-- window
WITH traffic AS (
  SELECT cid, sid, sum(traffic__bytes) machine_bytes
  FROM {table}
  WHERE eventtype = 'network_activity'
  GROUP BY cid, sid
)
SELECT cid, sid, machine_bytes, total_bytes, machines
FROM (
  SELECT cid, sid, machine_bytes,
         sum(machine_bytes) OVER (PARTITION BY cid) total_bytes,
         count(*) OVER (PARTITION BY cid) machines
  FROM traffic
) w
WHERE machine_bytes * machines > total_bytes;
```

</details>

## Predicates, windows and reconciliation

### Q57 Overlapping predicates and nulls

`full` only · 3 standard cases

Return the ID of every event on destination port 443 or with severity from 4 through 6. An event satisfying both conditions belongs in the result once.

**Purpose** — Compare a disjunction, a negated conjunction and two disjoint branches that must return identical rows.

**Optimization under test** — Boolean simplification and predicate pushdown across different columns. Splitting the filter can expose simpler predicates to the reader at the cost of another scan.

**Efficient plan** — Look for a single scan with equivalent filters for the first two forms. In the split form, each branch can filter independently and a plain union can concatenate results without a global distinct.

**Why this query** — [Q12](#q12-launches-without-a-network-contact) uses `NOT EXISTS` to test an anti join. Q57 tests three-valued logic inside each row. [Q47](#q47-deduplicate-overlapping-event-sets) removes overlap after a union.

**What are we looking for?**

- **Can the optimizer simplify the negation?** Compare the residual expressions and the filters that reached each scan. Rejecting rows by port alone could lose qualifying events.
- **Does the split form preserve nulls and multiplicity?** The second branch uses `IS NOT TRUE` so a missing port remains eligible. A port 443 event already emitted by the first branch must stay out of the second.
- **Do simpler filters save enough input to justify two scans?** Compare total and unique bytes, CPU and matching event fingerprints for all three cases.

**Local example** — All forms returned the same 5,221 events. Both predicates matched 899 events, and 2,024 qualifying events had a missing port. Spark simplified the negation to the same residual disjunction as the base case.

| Predicate form | Scans | Stream bytes |
|---|---:|---:|
| OR | 1 | 430,531 |
| Negated conjunction | 1 | 430,531 |
| Disjoint UNION ALL | 2 | 852,575 |

<details>
<summary>SQL templates</summary>

```sql
-- base
SELECT eventid FROM {table}
WHERE dst_endpoint__port = 443 OR severity_id BETWEEN 4 AND 6;

-- negated
SELECT eventid FROM {table}
WHERE NOT (dst_endpoint__port <> 443 AND severity_id NOT BETWEEN 4 AND 6);

-- disjoint
SELECT eventid FROM {table} WHERE dst_endpoint__port = 443
UNION ALL
SELECT eventid FROM {table}
WHERE severity_id BETWEEN 4 AND 6 AND (dst_endpoint__port = 443) IS NOT TRUE;
```

</details>

### Q58 Sharing window sorts

`windows` · `distributed` · 4 standard cases

Find each network event's previous and next contacts. Vary the ordering and partition keys, then compare two ways to rank equal severity values.

**Purpose** — Separate the cost of adding a window expression from the cost of sorting again or redistributing rows.

**Optimization under test** — Functions with compatible partition and order keys can share one physical sort and window operator. Reversing the order or changing the partition key can break that sharing.

**Efficient plan** — Look for one sort feeding both offsets in the base case. Reversing both keys makes a backward lookup equivalent to the forward lookup. Inspect the destination variant for an exchange by IP. Both ranking functions can share the same severity ordering.

**Why this query** — [Q05](#q05-change-in-activity-between-observed-minutes) uses one offset. [Q28](#q28-latest-enrichment-version) selects a single winner. Q58 retains every event and makes sharing and tie semantics visible.

**What are we looking for?**

- **Do the base and reverse cases agree?** Compare fingerprints, including null neighbors at the edges. Reversing time alone would break ties incorrectly.
- **When does the second window force redistribution?** Compare sort and exchange keys. The destination variant finds the next contact to the same IP across machines, so it has its own reference.
- **Do ties receive the correct ranks?** For severities 6, 6, 4, expect ranks 1, 1, 3 and dense ranks 1, 1, 2. Adding an event ID to the ranking order would erase ties.

**Local example** — All four cases returned 1,800 rows. The base and reverse cases returned identical neighbors. Spark sorted twice for the reverse case. In the ranking case the two ranks differed on 1,437 rows.

| Case | Window operators | Sorts | Shuffle exchanges | Shuffle bytes written |
|---|---:|---:|---:|---:|
| Shared order | 1 | 1 | 0 | 0 |
| Reverse order | 2 | 2 | 0 | 0 |
| Next by destination | 2 | 2 | 1 | 63,332 |
| Rank and dense rank | 1 | 1 | 0 | 0 |

<details>
<summary>SQL templates</summary>

```sql
-- base
SELECT eventid,
       lag(eventid) OVER (PARTITION BY cid, sid ORDER BY eventtime, eventid) prev_id,
       lead(eventid) OVER (PARTITION BY cid, sid ORDER BY eventtime, eventid) next_id
FROM {table} WHERE eventtype = 'network_activity';

-- reverse
SELECT eventid,
       lag(eventid) OVER (PARTITION BY cid, sid ORDER BY eventtime, eventid) prev_id,
       lag(eventid) OVER (PARTITION BY cid, sid ORDER BY eventtime DESC, eventid DESC) next_id
FROM {table} WHERE eventtype = 'network_activity';

-- destination
SELECT eventid,
       lag(eventid) OVER (PARTITION BY cid, sid ORDER BY eventtime, eventid) prev_id,
       lead(eventid) OVER (PARTITION BY dst_endpoint__ip ORDER BY eventtime, eventid) next_id
FROM {table} WHERE eventtype = 'network_activity';

-- ranks
SELECT eventid,
       rank() OVER (PARTITION BY cid, sid ORDER BY severity_id DESC) severity_rank,
       dense_rank() OVER (PARTITION BY cid, sid ORDER BY severity_id DESC) dense_severity_rank
FROM {table} WHERE eventtype = 'network_activity';
```

</details>

### Q59 Running traffic totals under skew

`windows` · `distributed` · 2 standard cases

For every network event, return the cumulative bytes on its destination port. Repeat with a separate running sum for each destination IP and port.

**Purpose** — Measure how an ordered, highly concentrated group affects sorting, spill and the slowest tasks.

**Optimization under test** — A running sum can update one accumulator as ordered events arrive. A popular port can still concentrate the preceding shuffle and sort on one worker.

**Efficient plan** — Distribute by the window key, sort each group by time and event ID, then evaluate an unbounded prefix through the current event. Inspect spill and task memory separately from the accumulator.

**Why this query** — [Q21](#q21-peak-severity-in-a-rolling-window) evicts old events. Q59 retains the entire prefix. [Q26](#q26-skewed-classification-join) concentrates a join on a hot key without requiring time order.

**What are we looking for?**

- **How concentrated are the logical groups?** Compare `largestWindowRows` and `windowPartitions` with task-level evidence. A task may own several groups.
- **What work changes when IP is added?** The second case reads another key and creates more groups. Check CPU, shuffle and spill before attributing elapsed time to skew.
- **Does each cumulative sum restart at the right boundary?** Check every event against a sorted running total. The final row of each group must equal its full byte sum.

**Local example** — Port 443 accounted for 1,256 of 1,800 events. Adding IP reduced the largest group to 114 events and increased shuffle bytes. Neither case spilled on this fixture.

| Partition keys | Logical groups | Largest group | Shuffle bytes written |
|---|---:|---:|---:|
| Port | 4 | 1,256 | 57,774 |
| IP and port | 635 | 114 | 67,209 |

<details>
<summary>SQL templates</summary>

```sql
-- base
SELECT eventid, sum(traffic__bytes) OVER (
  PARTITION BY dst_endpoint__port ORDER BY eventtime, eventid
  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
) running_bytes
FROM {table} WHERE eventtype = 'network_activity';

-- endpoint
SELECT eventid, sum(traffic__bytes) OVER (
  PARTITION BY dst_endpoint__ip, dst_endpoint__port ORDER BY eventtime, eventid
  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
) running_bytes
FROM {table} WHERE eventtype = 'network_activity';
```

</details>

### Q60 Full outer machine reconciliation

`distributed` · 1 standard case

Compare event counts per customer and machine before and after the midpoint of the hour. Keep machines present on either side, leaving missing counts null.

**Purpose** — Test a full outer join with real matches and unmatched rows on both sides.

**Optimization under test** — Pre-aggregation reduces repeated event keys to a single row per machine per half. Existing customer grouping may reduce redistribution if the engine can preserve unmatched rows correctly.

**Efficient plan** — Apply the time filters separately, aggregate each side before joining and use both identity keys. Inspect the exchanges and local sorts on either side of the full outer join.

**Why this query** — [Q27](#q27-machines-with-no-early-events) preserves one inventory side. Q60 must retain first-only and second-only machines as well as matches. [Q61](#q61-intersection-and-difference) checks the same keys with different multiplicity rules.

**What are we looking for?**

- **Did both inputs shrink before joining?** Check for aggregation below the join. Joining raw events could multiply counts for a machine active in both halves.
- **Can the engine exploit the customer layout?** Check whether the join requires two new exchanges and whether sorting or spill dominates. A matching bucket count alone cannot guarantee locality.
- **Do missing counts and keys survive?** Verify the coalesced key, both counts and the midpoint boundary. An event exactly at minute 30 belongs to the second half.

**Local example** — Spark used a full outer sort-merge join with two sorts and two shuffle exchanges. It returned 84 machines. The two sides together accounted for all 10,000 events. The generator keeps machines starting with `0` in the first half and `1` in the second. Other machines can appear in either or both.

| Population | Machines |
|---|---:|
| Both halves | 45 |
| First half only | 22 |
| Second half only | 17 |

<details>
<summary>SQL template</summary>

```sql
SELECT coalesce(a.cid,b.cid) cid, coalesce(a.sid,b.sid) sid,
       a.n first_events, b.n second_events
FROM (
  SELECT cid, sid, count(*) n FROM {table}
  WHERE eventtime < TIMESTAMP {start} + INTERVAL 30 MINUTES
  GROUP BY cid, sid
) a
FULL OUTER JOIN (
  SELECT cid, sid, count(*) n FROM {table}
  WHERE eventtime >= TIMESTAMP {start} + INTERVAL 30 MINUTES
  GROUP BY cid, sid
) b ON a.cid = b.cid AND a.sid = b.sid;
```

</details>

### Q61 Intersection and difference

`distributed` · 4 standard cases

Project the customer and machine key once per event in each half of the hour. Find common keys and first-half differences with and without duplicates.

**Purpose** — Check how the engine implements set operations when some keys occur many times on both sides.

**Optimization under test** — Distinct intersection and difference can use semi and anti joins with deduplication. The `ALL` forms must account for the frequency of each key on both sides.

**Efficient plan** — Look for keyed membership checks and early deduplication in the distinct forms. For `ALL`, inspect whether the engine combines counts locally, merges by key and emits only the required number of copies.

**Why this query** — [Q47](#q47-deduplicate-overlapping-event-sets) returns a union. [Q60](#q60-full-outer-machine-reconciliation) returns one row with both counts. Q61 tests membership, direction of subtraction and duplicate preservation.

**What are we looking for?**

- **Do the distinct cases agree with Q60?** Intersection selects machines in both halves. Difference selects those present only in the first half.
- **Do the ALL cases preserve the right number of copies?** With five events before the midpoint and three after, expect three intersection rows and two difference rows. Check every key's multiplicity.
- **Where does the extra work occur?** Compare join types, grouping exchanges, output rows and shuffle bytes. The sink must consume many more rows for the duplicate-preserving cases.

**Local example** — Spark used a left semi join for distinct intersection and a left anti join for distinct difference. Both `ALL` plans combined the branches with a union, aggregated counts and generated repeated rows.

| Operation | Output rows | Shuffle bytes written |
|---|---:|---:|
| INTERSECT | 45 | 0 |
| INTERSECT ALL | 3,206 | 7,225 |
| EXCEPT | 22 | 0 |
| EXCEPT ALL | 1,941 | 7,303 |

<details>
<summary>SQL templates</summary>

```sql
-- base
SELECT cid, sid FROM {table} WHERE eventtime < TIMESTAMP {start} + INTERVAL 30 MINUTES
INTERSECT
SELECT cid, sid FROM {table} WHERE eventtime >= TIMESTAMP {start} + INTERVAL 30 MINUTES;

-- intersect-all
SELECT cid, sid FROM {table} WHERE eventtime < TIMESTAMP {start} + INTERVAL 30 MINUTES
INTERSECT ALL
SELECT cid, sid FROM {table} WHERE eventtime >= TIMESTAMP {start} + INTERVAL 30 MINUTES;

-- except
SELECT cid, sid FROM {table} WHERE eventtime < TIMESTAMP {start} + INTERVAL 30 MINUTES
EXCEPT
SELECT cid, sid FROM {table} WHERE eventtime >= TIMESTAMP {start} + INTERVAL 30 MINUTES;

-- except-all
SELECT cid, sid FROM {table} WHERE eventtime < TIMESTAMP {start} + INTERVAL 30 MINUTES
EXCEPT ALL
SELECT cid, sid FROM {table} WHERE eventtime >= TIMESTAMP {start} + INTERVAL 30 MINUTES;
```

</details>

## Large SQL and many-branch unions

### Q62 Expanded risk policies

`planning` · `distributed` · 2 standard cases

For each department, count machines with network activity and report how
many reach each of 28 score thresholds. A qualifying critical machine counts
twice in the threshold columns. The machine count is unweighted.

**Purpose** — Measure the cost of a report generator expanding arithmetic
rules into a large SQL expression tree. Both statements read the same data
and return the same wide report.

**Optimization under test** — Compare analysis, Boolean simplification,
reuse of repeated expressions, code generation and serialization of the plan.

**Efficient plan** — Aggregate network and HTTP events by customer and machine
before joining the two results to inventory. Compute all threshold totals
together. A machine without HTTP activity contributes zero HTTP errors.

**Why this query** — [Q55](#q55-large-domain-watchlists) grows a list of
literals inside one predicate. Q62 generates 224 conjunctions across 28
conditional aggregates, including repeated comparisons and nested `CASE`
expressions. [Q63](#q63-many-branch-union-all) increases the number of
branches independently.

**What are we looking for?**

- **How much extra work happens before tasks run?** Compare `sqlBytes`,
  `sqlCreationSeconds`, `planningSeconds` and the task span. SQL creation
  overlaps planning. Review the [timing definitions](local-analytics.md#adaptive-repetitions-and-timing).
- **Does the expression tree grow during execution?** Check task binary
  warnings, compiler errors, fallback operators and executor CPU. Look for
  similar scan counts and input bytes in both cases.
- **Does every threshold agree?** Add 8 to the inventory score for a critical
  machine, 6 when outbound bytes exceed inbound bytes and 4 for at least one
  HTTP response with status 400 or above. At each threshold from 20 through
  101 in steps of three, include scores equal to the threshold. Compare the
  full report with the Python calculation locally and the compact query on
  the pre-sort MAP snapshot at scale.

**Local example** — The compact and expanded statements were 12,031 and
52,401 bytes respectively. Both returned 12 department rows. The
[local guide](local-analytics.md#large-sql-and-many-branch-unions) records
the Comet memory observation that informed the choice of 28 thresholds.

<details>
<summary>SQL template and policy expansion</summary>

```sql
WITH traffic AS (
  SELECT cid, sid, sum(traffic__bytes_in) bytes_in, sum(traffic__bytes_out) bytes_out
  FROM {table} WHERE eventtype = 'network_activity' GROUP BY cid, sid
), web AS (
  SELECT cid, sid, sum(CASE WHEN http_response__code >= 400 THEN 1 ELSE 0 END) errors
  FROM {table} WHERE eventtype = 'http_activity' GROUP BY cid, sid
), machine_signals AS (
  SELECT i.department, i.risk_score AS inventory_risk_score,
         i.is_critical AS is_critical_asset, t.bytes_in AS inbound_network_bytes,
         t.bytes_out AS outbound_network_bytes, coalesce(w.errors, 0) AS http_error_count
  FROM traffic t JOIN {inventory} i ON t.cid = i.cid AND t.sid = i.sid
  LEFT JOIN web w ON t.cid = w.cid AND t.sid = w.sid
)
SELECT department, count(*) machines, {policy_columns}
FROM machine_signals GROUP BY department
```

For each threshold the [renderer](../scripts/benchmarks/analytics_planning.py)
generates a weighted sum. For example, the compact first column is

```sql
SUM(CASE WHEN inventory_risk_score
         + CASE WHEN is_critical_asset THEN 8 ELSE 0 END
         + CASE WHEN outbound_network_bytes > inbound_network_bytes THEN 6 ELSE 0 END
         + CASE WHEN http_error_count > 0 THEN 4 ELSE 0 END >= 20
    THEN CASE WHEN is_critical_asset THEN 2 ELSE 1 END ELSE 0 END) AS risk_20
```

The expanded predicate joins all eight combinations of the three flags with
`OR`. For a critical machine with outbound traffic greater than inbound and
at least one HTTP error, the first threshold requires an inventory score of
at least 2. Open `Q62-map-expanded.sql` in the run directory for every clause.

</details>

### Q63 Many-branch UNION ALL

`planning` · `distributed` · 3 standard cases

Report event count and total severity for each of eight customers and four
event classes. The three statements partition the same 32 groups differently.

| Case | Work per branch | Expected rows |
|---|---|---:|
| `branches-1` | All customers and all classes | 32 |
| `branches-8` | One customer and all classes | 32 |
| `branches-32` | One customer and one class | 32 |

**Purpose** — Measure how planning, task scheduling and file access scale
when a report generator issues many small queries in a single statement.

**Optimization under test** — An engine can prune each branch by customer
bucket and event class, share scans, or combine compatible aggregates.

**Efficient plan** — Check for filters near the scans, partial aggregation
and parallel branches. The inputs are disjoint, so concatenation needs no
global deduplication.

**Why this query** — [Q47](#q47-deduplicate-overlapping-event-sets) removes
duplicates. [Q57](#q57-overlapping-predicates-and-nulls) splits a nullable
predicate in two. Q63 increases branch count while holding the selected rows,
group keys, output and snapshot fixed.

**What are we looking for?**

- **Does time grow before the first task?** Compare planning time, other
  overhead and task span separately. Check task counts and shuffle exchanges.
- **Do the branches read the same files repeatedly?** Compare `branchCount`,
  `unionNodes`, `totalScans` and input bytes. A single physical union can
  have 32 children. Local tracing can separate repeated from unique bytes.
- **Is the report complete?** Require all 32 keys with the exact counts and
  severity sums. Local validation groups events in Python. Scale runs use
  the one-branch query over the pre-sort MAP snapshot as their control.

**Local example** — On the revised fixture, the two multi-branch cases each
used one physical union operator. Spark reported more task input as the
branches split, even though all three results matched.

| Branches | Scans | Task attempts | Spark task input bytes | Output groups |
|---:|---:|---:|---:|---:|
| 1 | 1 | 2 | 505,934 | 32 |
| 8 | 8 | 8 | 1,772,998 | 32 |
| 32 | 32 | 32 | 4,443,592 | 32 |

These are local Spark counters. Use file or request tracing to attribute
the increase to particular files or remote reads.

<details>
<summary>SQL for each branch</summary>

```sql
SELECT cid, eventtype, count(*) events, sum(severity_id) severity_total
FROM {table}
WHERE cid IN ({customers}) AND eventtype IN ({event_types})
GROUP BY cid, eventtype
```

The [renderer](../scripts/benchmarks/analytics_planning.py) joins the
branches with `UNION ALL`. It chooses customers across the range of event
volumes, including both extremes, and requires activity in every class.
The classes are file, HTTP, network and process activity.

</details>

## Reading the SQL templates

| Placeholder | How the local runner fills it |
|---|---|
| `{table}`, `{inventory}`, `{history}`, `{enrichment}`, `{versions}`, `{aligned}`, `{domains}` | A table name and its pinned snapshot. Q32 uses the aligned event table as its left input. |
| `{customer}`, `{start}`, `{end}` | The customer of the busiest machine and the first ten minutes of the hour. |
| `{id}`, `{cid}`, `{kind}`, `{sid}` | One Q17 target per volume tier. Keep all four values fixed within that tier. |
| `{file_pattern}`, `{file_min}` | The Q22 suffix and minimum frequency from `filename-selection.json`. |
| `{region}` | The region with the most events on critical machines, shared by Q24, Q31 and Q33. |
| `{wide_fields}`, `{projection}`, `{attribute_payload}` | All fields, a chosen prefix of the field list, or the expression that consumes and hashes the payload. |
| `{late_predicate}`, `{zero_match_predicate}` | An observed activity/severity pair or an absent ID verified on the pinned data. |
| `{domain}`, `{agent}`, `{url}`, `{categories}`, `{headers}` | A layout-specific column, path or JSON extraction for the same HTTP value. |
| `{domain_list}` | The quoted domain literals for one Q55 size. Each layout uses the same lists. See [watchlist calibration](local-analytics.md#early-stopping-and-domain-watchlists). |
| `{policy_columns}` | Q62 conditional aggregates, one per score threshold. |
| `{customers}`, `{event_types}` | Q63 branch filters. The eight selected customers are saved as `union_customers` in `parameters.json`. |
| `{machine}` | The busiest machine by event count across all classes. [Q56](local-analytics.md#cte-reuse-and-materialization) excludes it from the filtered mean only. |
| `{page_cid}`, `{page_sid}`, `{page_sids}`, `{page_start}`, `{page_end}`, `{page_low}`, `{page_high}` | Customer, machine, machine list, time bounds and the equally selective ID interval from `page-index-selection.json`. |

For the remaining expressions and literals, check `parameters.json`, the
[SQL renderer](../scripts/benchmarks/analytics_queries.py) and the SQL files
in the same run directory. The SQL below each ID retains the original registry
placeholders. All four representations of Q35–Q44 share a template.

## Controlled comparisons

These 52 cases supplement the 129 standard cases. They are generated from
[reader variants](../scripts/benchmarks/analytics_diagnostics.py) and
[storage controls](../scripts/benchmarks/analytics_storage.py). All cases
use a checked reference. Each repetition executes the selected cases again.

| Suite | Query and case names | Additional cases | Comparison |
|---|---|---:|---|
| `selective-decoding` | Q08 `scalar-first`, `regex-first` | 2 | Same expressions in reversed SQL order |
| `selective-decoding` | Q09 `sweep-*-keys`, Q10 `sweep-*-map` and `sweep-*-wide` | 18 | Six event-ID intervals × three projection widths |
| `selective-decoding` | Q09 `per-page-*-keys` and Q10 `per-page-*-map` | 8 | Four densities × two projection widths |
| `selective-decoding` | Q19 `keys`, `wide` | 2 | Two additional widths for the same ordered winners |
| `selective-decoding` | Q52 `payload` | 1 | Same projection and number of hits as Q51 with scattered IDs |
| `nested` | Q35 `http`, `names`, `headers` | 12 | Three additional projections × four layouts |
| `storage` | Q16 `metadata` | 1 | Live data-file record counts versus Q16 base |
| `storage` | Q17 `eventid-hit`, `eventid-miss`, `eventtype-hit`, `eventtype-miss` | 8 | Two probes per field × two fields × two physical copies per probe |

**Selectivity sweep.** The suffixes `0bp`, `1bp`, `10bp`, `100bp`, `1000bp`
and `10000bp` mean 0%, 0.01%, 0.1%, 1%, 10% and 100%. The empty interval
uses adjacent IDs with open bounds. Other intervals use inclusive bounds.
The two widths that include a MAP consume its complete digest.

**Fixed page coverage.** The suffixes `1`, `10`, `50` and `100` specify
matches per complete 100-row page. The launcher verifies key and value
page boundaries and uses physical row positions to exclude incomplete tails.
Compare `matchingMapPages` with `localMapValuePagesTouched` when tracing.
The first describes the layout and the second describes stream reads.

**Storage controls.** Separate run-local Parquet copies hold the same ID,
event type and severity rows. The runner verifies encoding, Bloom membership,
row-group bounds and logical equality before probing. Compare plain with
Bloom for event ID and plain with dictionary for event type. These use the
direct Parquet reader. The pinned Iceberg tables remain unchanged.

## Run the queries

From the repository root, choose a fresh directory under `build/`. The
first command creates the local fixture. The second reuses its snapshots.

```bash
python3 scripts/benchmarks/local-analytics.py --output build/analytics/catalog \
  --suite core --suite page-index --trino-page-index --repetitions 2

python3 scripts/benchmarks/local-analytics.py --output build/analytics/catalog \
  --phase queries --suite full --suite selective-decoding --suite nested --suite storage
```

The second command runs all 181 Spark cases once. Add `--trace-reads` for a
separate diagnostic run. A single ID such as `--query-ids Q35` selects its
standard cases only. Each invocation writes a fresh `run-*/` directory.
See [local setup](local-analytics.md#run-locally) and the
[reader measurement notes](reader-diagnostics.md#read-the-evidence).

[Back to the index](#find-a-query)

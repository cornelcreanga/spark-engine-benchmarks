# Lake analytics query catalog

**55 query IDs · 97 standard cases · 52 additional diagnostic cases**

Use this guide to choose a workload, understand its result and decide what
evidence would support an optimization claim. Each entry includes three
questions to investigate, a measured example and the SQL template. Query IDs stay fixed when the filter, projection or storage layout changes.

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
| [Limits and watchlists](#limits-and-watchlists) | [Q54](#q54-any-100-events-for-a-customer) · [Q55](#q55-large-domain-watchlists) |

## Choose a comparison

| Question | Run together | What to hold constant |
|---|---|---|
| Can the reader stop after finding enough rows? | [Q54](#q54-any-100-events-for-a-customer) and [Q19](#q19-latest-events-for-a-customer) | Use their four-field cases with the same customer and limit. Only Q19 requires the latest events. |
| How much does a long literal list cost? | [Q55](#q55-large-domain-watchlists) at three list sizes | Keep the ten matching domains fixed. Compare sizes within each layout before comparing layouts. |
| Does the reader avoid fetching rejected payloads? | [Q09](#q09-selective-count-without-a-payload) and [Q10](#q10-payloads-for-the-selective-count), then [Q15](#q15-absent-event-with-a-wide-payload) | First use the same predicate. Treat the absent ID as a separate test. |
| How expensive is a wider row? | [Q07](#q07-wide-customer-read), [Q18](#q18-projection-width) and [Q19](#q19-latest-events-for-a-customer) | Compare widths inside each fixed row set. Use identical ordered winners for Top N. |
| Do aligned buckets save a shuffle? | [Q25](#q25-event-enrichment-by-id) and [Q32](#q32-join-with-aligned-event-id-buckets) | Match the result and count event-ID exchanges separately from final aggregation. |
| Does a semi join change the work? | [Q24](#q24-events-on-critical-machines) and [Q33](#q33-critical-machines-through-a-semi-join) | Use the same region and the same unique inventory. |
| Does reading fewer nested fields help? | [Q35](#q35-http-leaf-and-nested-field-pruning), [Q36](#q36-http-domain-filter) and [Q42](#q42-selective-http-payload-retrieval) | Compare the same logical case across layouts. Compare count and payload for the same domain. |
| Can the engine reduce an array without expanding it? | [Q39](#q39-expand-and-group-http-headers) and [Q40](#q40-reduce-headers-inside-each-event) | Compare character totals across all groups, then inspect generated rows and shuffle. |
| Does the page index save I/O? | [Q49](#q49-file-activity-for-one-busy-machine) through [Q53](#q53-disjoint-machine-ids) | Compare off and on within each query. Then compare [Q51](#q51-full-map-for-the-time-interval) with the [Q52](#q52-equal-selectivity-on-unsorted-ids) payload control. |

## How to read an entry

Each query has three questions to guide a review.
Check the returned values first. Then use the plan to see which strategy the
engine chose and the counters to measure how much work it did.

**Where the examples come from.** The examples describe the 14 December 2026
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

- **Suites.** Every ID belongs to `full`. Each entry lists the other [named suites](local-analytics.md#choose-a-suite) that select it. `core` contains 25 IDs and 44 standard cases. Adding `page-index` gives 30 IDs and 49 cases. Only the corresponding diagnostic suite activates its extra variants.
- **SQL.** Expand a query to see its Spark template from [Q01–Q15](../sql/select/queries.json) or [Q16–Q55](../sql/select/analytics-v1.json). Braces mark substitutions. The launcher supplies pinned table references, fields, expressions and quoted literals. Use the rendered `Qxx-layout-case.sql` files for a particular run.
- **Input.** The [ten tables](../sql/schema/analytics-v1.sql) cover one hour of synthetic OCSF events. Event tables use customer buckets and sort by `eventtype, cid, sid, eventtime`. The local fixture has two buckets. The larger profiles use 50. The default customer owns the busiest machine. The common time window covers the first ten minutes, excluding the end.
- **Correctness.** Start with `status.json` and `query-validation.json`. Compare fingerprints only when the projected values are identical. Ordered queries have an additional order check. Q29 uses explicit error tolerances. Q54 checks each returned row because different subsets can be valid. An aggregate can emit one output row even when zero input rows matched.
- **Performance.** Use `diagnostics.csv` for per-execution metrics, `diagnostics.json` for read schemas and `*.plan.txt` for physical operators. Timings include consuming and hashing all results. Task input, local stream bytes and engine-specific counters have different scopes. Optional `--trace-reads` records byte ranges. Page contact cannot establish which individual values were decoded.

[Controlled comparisons](#controlled-comparisons) · [Run the queries](#run-the-queries) · [Measurement guide](reader-diagnostics.md)

## Event analytics

A customer is identified by `cid`, a machine by `sid` and an event by `eventid`. Process IDs can recur. Include both customer and machine when correlating processes.

### Q01 Event counts by minute

`smoke` · `core` · 1 standard case

Count events for each customer, event type and observed minute.

**Purpose** — Establish the cost of scanning a few scalar columns and reducing rows before a shuffle.

**What are we looking for?**

- **How much can each task combine locally?** Look for a partial count before the final aggregation. Repeated keys within a task give it more opportunities to combine rows.
- **Does grouping by customer keep the work local?** Check the exchange keys and shuffle bytes. Compare [Q30](#q30-minute-rollups-with-grouping-sets), which also needs totals across customers.
- **Do the minute counts add up to the number of input events?** A mismatch suggests lost or duplicated rows.

**Local example** — Spark grouped 10,000 events into 3,338 rows and wrote zero shuffle bytes. [Q30](#q30-minute-rollups-with-grouping-sets) read the same columns and wrote 29,866 shuffle bytes.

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

**What are we looking for?**

- **Does the engine remove repeated machine IDs before shuffling them?** Inspect the grouping keys on both sides of each exchange.
- **Are a few popular destinations driving memory and spill?** Look at the largest groups and distinct-state size where available. [Q20](#q20-two-exact-distinct-counts) adds a second independent distinct set.
- **Does every destination have at most as many machines as events?** The event counts should sum to all network activity.

**Local example** — The 1,800 network events formed 635 destination groups. One group had 10 events from 8 machines, illustrating why both counters matter.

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

**What are we looking for?**

- **Does each side filter and aggregate before joining?** Joining raw events could multiply contacts by the number of launches for a reused process ID.
- **Are customer, machine and process all present in the join key?** Omitting one can silently connect unrelated events.
- **What happens when the first contact precedes the first launch?** That identity is excluded even if a later contact qualifies. Returned counts cover the entire network group.

**Local example** — The plan used one broadcast hash join and returned 480 identities. Compare [Q14](#q14-launch-dns-and-network-correlation) to see the additional work of requiring a DNS match.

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

`distributed` · 1 standard case

Count events per customer, machine and minute, then subtract the previous observed count with `lag`.

**Purpose** — Measure the repartitioning and ordering needed to evaluate a window after aggregation.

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

**What are we looking for?**

- **Is the filter as selective as intended?** Read the count value and divide it by the input row count. The aggregate itself always emits one row.
- **Can the scan answer the count using only activity and severity?** Inspect `readSchema` and confirm that the trace avoids MAP value pages.
- **Does [Q10](#q10-payloads-for-the-selective-count) return exactly that many IDs?** For the diagnostic sweeps, compare the ID-only output to the same selection with the payload included.

**Local example** — The pair selected 47 of 10,000 rows, or 0.47%. Spark read 166,537 bytes for the count and touched zero MAP value pages.

**Variants** — The `selective-decoding` cases return IDs instead of a count. The six `sweep-*-keys` cases vary selectivity. The four `per-page-*-keys` cases control how many rows match per page. Pair each with the corresponding [Q10](#q10-payloads-for-the-selective-count) variant.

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

**What are we looking for?**

- **Can the engine reject unrelated event types and executables before evaluating the long regex?** Inspect pushed filters and residual expressions.
- **How many rows were eligible to reach the regex?** Use `powershell-hunt-selection.json` to distinguish a rare expression from a dataset with no candidates.
- **Does the matcher handle known positives and near misses?** Inspect the separate fixtures even if the table query returns no rows.

**Local example** — There were 38 eligible launches and zero matches. This exercises the negative path. The positive fixture checks that the pattern can match.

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

For each process identity, return the earliest launch, DNS lookup and network contact with DNS and network counts. Both earliest observations must fall in the five minutes starting at launch.

**Purpose** — Stress three scans, pre-aggregation and a three-way self-join while bounding output multiplicity.

**What are we looking for?**

- **Do the three branches shrink before the joins?** Each should have at most one row per customer, machine and process ID. Raw joins could multiply DNS and network events.
- **Does the extra DNS branch change the join order, build sides or bytes read?** Compare the plan with [Q04](#q04-process-launches-with-network-activity) before interpreting time differences.
- **Are both earliest observations inside the five-minute interval?** Either can happen first. The reported counts include all events in each group.

**Local example** — Both [Q04](#q04-process-launches-with-network-activity) and Q14 returned 480 identities here. Q14 used two broadcast hash joins and read 444,809 bytes, compared with one join and 297,311 bytes for [Q04](#q04-process-launches-with-network-activity).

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
  AND n.contacted < l.launched + INTERVAL 5 MINUTES;
```

</details>

### Q15 Absent event with a wide payload

`core` · `selective-decoding` · 1 standard case

Request an event ID and its attribute digest for a verified-absent ID that survives the conservative file-bound check.

**Purpose** — Find out how much payload work remains when the scalar predicate accepts no rows.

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

`core` · `selective-decoding` · `storage` · 4 standard cases + 8 diagnostics

Fetch one existing event and its payload digest. Start with the ID, then add the customer, event type and machine cumulatively.

**Purpose** — Separate the effect of knowing the partition key from extra predicates on sorted columns.

**What are we looking for?**

- **Which extra predicate first reduces the number of files or pages?** Compare `base`, `tenant`, `kind` and `machine` in order. Only the customer can prune buckets directly.
- **How much does one hit cost?** Require the same single record in all four cases, then compare the one page containing the match with the pages touched.
- **Do absence checks save more than successful lookups?** Compare hit and miss probes separately on identical direct Parquet copies. A filter may add overhead on hits.

**Local example** — All four Iceberg variants opened one file and touched 27 MAP value pages for a hit on one page. The additional keys gave no further page reduction on this lookup. The separate Parquet probes below show the largest savings on misses.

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

**What are we looking for?**

- **Can the engine choose the latest 100 using a bounded Top N operator?** Check whether each task keeps a bounded candidate list before the final merge. Compare the files read with [Q54](#q54-any-100-events-for-a-customer), which can stop after any 100 matches.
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

`core` · `distributed` · 1 standard case

For each customer and machine, return the maximum count of events with severity from 4 through 6 in any trailing 100-event window.

**Purpose** — Test a bounded row window followed by a second aggregation.

**What are we looking for?**

- **Can the engine maintain the rolling sum as rows enter and leave the frame?** Inspect the window and compare CPU on long machine histories.
- **How much sorting is needed?** Check exchanges, sorts and spill before the window, especially for the busiest machines.
- **Does the frame use the current event and 99 predecessors?** Early windows are shorter, ties use event ID and the maximum cannot exceed 100. Only severities 4 through 6 count.

**Local example** — The 10,000 events produced 84 machine peaks. The plan contained a sort and a window, with zero shuffle bytes recorded.

<details>
<summary>SQL template</summary>

```sql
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
```

</details>

### Q22 Recurring filenames

`full` only · 1 standard case

Filter file events by a calibrated path suffix, group by lowercase filename, retain groups with at least two events and return the most frequent 100.

**Purpose** — Exercise suffix matching, string normalization, a post-aggregation filter and ordered limiting together.

**What are we looking for?**

- **Can the scan eliminate work for the suffix pattern?** Check pushed and residual conditions. A leading wildcard can leave many paths to inspect.
- **Is the right field normalized?** Apply the suffix to the path, group by lowercase filename and keep groups of at least two before ranking.
- **How much work precedes the limit?** Inspect the aggregate and Top N operators. Verify descending counts and alphabetical ties even when fewer than 100 names qualify.

**Local example** — Only four names survived for the sampled `%.new` suffix. The leading name occurred 258 times. A small final list still required scanning paths and grouping names.

<details>
<summary>SQL template</summary>

```sql
SELECT lower(file__name) filename, count(*) n
FROM {table}
WHERE eventtype = 'file_activity'
  AND file__path LIKE {file_pattern}
GROUP BY lower(file__name)
HAVING count(*) >= 2
ORDER BY n DESC, filename
LIMIT 100;
```

</details>

## Joins and aggregations

The [join tables](local-analytics.md#4-add-independent-join-inputs) include the complete fleet, department history, event enrichment and version history. Check the executed plan for each hint. A broadcast or merge hint expresses the requested strategy.

### Q23 Events by inventory department

`smoke` · `core` · `distributed` · 1 standard case

Join every event to the machine inventory by customer and machine, then count events by department and type.

**Purpose** — Test a fact-to-dimension join with an explicit request to broadcast the inventory.

**What are we looking for?**

- **Did Spark broadcast the inventory?** Check for `BroadcastHashJoin` and confirm that the build side contains machine records. A SQL hint alone cannot confirm the strategy.
- **What still moves across the cluster?** Look for an exchange after the join for the department and event-type totals. Separate that shuffle from the cost of broadcasting the inventory.
- **Does each event find exactly one machine?** The sum of the output counts should recover every event. Missing keys reduce that sum and duplicate inventory rows inflate it.

**Local example** — Spark broadcast the 128-row inventory and returned 163 department/type groups. It still wrote 4,347 shuffle bytes for aggregation.

<details>
<summary>SQL template</summary>

```sql
SELECT /*+ BROADCAST(m) */ m.department, e.eventtype, count(*) n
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

**What are we looking for?**

- **Can the small inventory side tell the event reader which customers to skip?** Inspect the scan for a runtime filter on `cid`.
- **Did that filter actually avoid files?** Count the event files in the read trace separately from inventory files. Several customers share a bucket, so a selective machine list can still reach every bucket.
- **Does the join preserve event counts?** Compare the complete result with [Q33](#q33-critical-machines-through-a-semi-join) using the same region and critical-machine flag.

**Local example** — The plan contained a customer pruning expression, but the trace still touched all four event files. Both Q24 and [Q33](#q33-critical-machines-through-a-semi-join) returned the same 14 event-type groups.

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

`smoke` · `core` · `distributed` · 1 standard case

Join events to the independently stored enrichment rows by event ID. Return counts and summed risk by customer and classification.

**Purpose** — Establish the cost of a large join when the event table is organized by customer and the enrichment table by event ID.

**What are we looking for?**

- **How much work is needed to bring matching event IDs together?** Look for exchanges on both sides of the join, then inspect the sorts and any spill.
- **Which shuffle belongs to the join?** Separate event-ID exchanges from the final exchange by customer and classification. Use [Q32](#q32-join-with-aligned-event-id-buckets) as the aligned control.
- **Are risk sums and group counts preserved?** Only enriched events should contribute. With one enrichment row per ID, the total matched count should equal the enrichment population.

**Local example** — Spark used a sort-merge join, with two event-ID exchanges and one final aggregation exchange. Q25 and [Q32](#q32-join-with-aligned-event-id-buckets) returned identical results for 665 groups.

<details>
<summary>SQL template</summary>

```sql
SELECT /*+ MERGE(e,x) */ e.cid, x.classification, count(*) n, sum(x.risk_score) risk
FROM {table} e
JOIN {enrichment} x
  ON e.eventid = x.eventid
GROUP BY e.cid, x.classification;
```

</details>

### Q26 Skewed classification join

`core` · `distributed` · 1 standard case

Compute the maximum risk per classification, join it back to every enrichment row and sum each row's distance from that maximum.

**Purpose** — Test the effect of a very common key on a many-to-one join and the following aggregation.

**What are we looking for?**

- **How concentrated is the most common key?** Compare its event count with the total before looking at execution time.
- **Does the join send most records to a single task?** Check partition sizes, the slowest task and spill where those metrics are available. Aggregate elapsed time can hide imbalance.
- **Is there one peak row per class?** Counts should sum to all enrichment rows. Each risk gap must be nonnegative and equal zero for a row at its class maximum.

**Local example** — The common classification accounted for 6,442 of 8,010 enrichment rows, about 80%. Spark repartitioned both inputs by classification and reported zero disk spill. This run cannot establish the slowest partition's cost.

<details>
<summary>SQL template</summary>

```sql
WITH peaks AS (
  SELECT classification, max(risk_score) peak
  FROM {enrichment}
  GROUP BY classification
)
SELECT /*+ MERGE(x,p) */ x.classification, count(*) n, sum(p.peak-x.risk_score) gap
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

`distributed` · 1 standard case

Rank versions for each enriched event by descending version number and retain the first row.

**Purpose** — Measure per-key ordering and deduplication of versioned data.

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

**What are we looking for?**

- **Can one scan produce all four levels?** Compare the scan schema and input bytes with [Q01](#q01-event-counts-by-minute), then look for row expansion before aggregation.
- **How much work do the subtotals add?** Check shuffle volume and peak memory. A grand total needs contributions from every customer.
- **Do the levels reconcile?** Expect IDs 0, 1, 3 and 7. Detail rows should reproduce [Q01](#q01-event-counts-by-minute) after removing the level ID. Each level must sum to the event count. Summing all four levels together quadruples it.

**Local example** — [Q01](#q01-event-counts-by-minute) and Q30 each read 264,748 bytes. Q30 produced 3,559 rows including 221 additional subtotal and total rows, and wrote 29,866 shuffle bytes.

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

Filter to HTTP events, join machine inventory and event enrichment, then report counts and risk by department and classification.

**Purpose** — Test join ordering when a selective fact filter and two different join keys compete.

**What are we looking for?**

- **Does the HTTP filter reduce the event side before either join?** Inspect where the event-type condition sits in the physical plan.
- **Which relationship is resolved first?** Joining inventory uses customer and machine. Joining enrichment uses event ID. Check whether switching keys requires an extra exchange.
- **Are only enriched HTTP events counted once?** A duplicate inventory or enrichment key would inflate both counts and risk sums. Compare build strategies with [Q23](#q23-events-by-inventory-department) and [Q25](#q25-event-enrichment-by-id) as inputs grow.

**Local example** — The local plan joined inventory first, then enrichment. Spark broadcast both right sides and produced 173 department/classification groups. At larger sizes either build side may become too large to broadcast.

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
GROUP BY m.department, x.classification;
```

</details>

### Q32 Join with aligned event-ID buckets

`core` · `distributed` · 1 standard case

Repeat [Q25](#q25-event-enrichment-by-id) using the flat event table whose event-ID buckets align with the enrichment table.

**Purpose** — Test whether the engine can use compatible storage partitioning to avoid repartitioning for the join.

**What are we looking for?**

- **Does the engine recognize compatible event-ID buckets?** Compare `eventIdExchanges` with [Q25](#q25-event-enrichment-by-id). A sort can remain even when both join inputs are already colocated.
- **Does less shuffling reduce total work?** Check read bytes as well as shuffle bytes. The flat table changes physical width and file organization, so timing alone cannot isolate bucket alignment.
- **Are all matched rows preserved?** Compare the complete [Q25](#q25-event-enrichment-by-id) and Q32 fingerprints, including risk sums. A join that loses rows could also appear cheaper.

**Local example** — Both plans used sort-merge joins. Q32 eliminated the two event-ID exchanges, while the exchange for final aggregation remained. The aligned plan wrote fewer shuffle bytes but read more Parquet bytes.

| Measure | [Q25](#q25-event-enrichment-by-id) customer buckets | Q32 aligned buckets |
|---|---:|---:|
| Result groups | 665 | 665 |
| Event-ID exchanges | 2 | 0 |
| Shuffle bytes written | 419,818 | 12,841 |
| Local stream bytes | 593,241 | 1,817,651 |

<details>
<summary>SQL template</summary>

```sql
SELECT /*+ MERGE(e,x) */ e.cid, x.classification, count(*) n, sum(x.risk_score) risk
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

**What are we looking for?**

- **How large does the intermediate result become?** Compare the number of header entries with the request count and the much smaller set of final names.
- **Can the engine aggregate near the expansion before shuffling?** Look for partial aggregation after `Generate` and measure shuffle bytes. Repeated names should increase counts.
- **Do lengths reconcile?** Missing and empty arrays add no header rows. Sum character totals across all names and compare with [Q40](#q40-reduce-headers-inside-each-event) across all customers.

**Local example** — The 1,200 requests contained 6,449 header entries and produced 128 name groups. The header values contained 47,734 characters in total.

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

Return event time, ID, customer and machine for every event, ordered by time and then ID.

**Purpose** — Model a chronological export across all customers. The input is sorted by event type, customer and machine before time. This forces the engine to establish a new global order. Use this stress test to study range partitioning, shuffle and spill. For interactive previews use [Q54](#q54-any-100-events-for-a-customer) or [Q19](#q19-latest-events-for-a-customer).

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

**What are we looking for?**

- **How many positions remain after partition, file and row-group pruning?** Use the index-off scan as the baseline for this exact customer, machine and event type.
- **Does the index skip additional rows within those groups?** Compare the drop in physical input positions with `ParquetColumnIndexRowsFiltered`. Both settings must agree on count and severity sum.
- **Is skipping profitable for a narrow result?** Check physical input bytes and CPU as well as positions. Reading index metadata can outweigh small data-page savings.

**Local example** — Trino returned 267 matches in both modes. Physical input fell from 5,046 positions to 770, yet bytes rose from 378,566 to 396,657. Use [Q50](#q50-narrow-time-interval-on-the-same-machine) to test the last sort key.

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

### Q54 Any 100 events for a customer

`core` · 1 standard case

Show a preview of one customer's events. Any 100 qualifying events are valid, in any order.

**Purpose** — Find out whether the engine stops reading once it has enough matches. [Q19](#q19-latest-events-for-a-customer) has the same predicate, projection and limit but requires the latest events.

**What are we looking for?**

- **How much input did the limit save?** Look for `CollectLimit` and compare the files and stream bytes with Q19. A limit can cap the result even when every file was read.
- **Can tasks finish early?** Check whether enough matches occur in the first files opened. Prefetching, parallel scans and sparse matches can reduce the savings. A low row count by itself says little about I/O.
- **Is this a valid preview?** Check exactly `min(100, eligible rows)` distinct event IDs and all four values against the customer's rows in the pinned snapshot. Use the rows from the timed action. Another run may legally choose a different subset.

**Local example** — Of 2,524 qualifying events, Spark returned 100 after touching one file. Q19 used `TakeOrderedAndProject` and touched three. Both runs of each query produced the same read totals.

| Customer preview | Returned rows | Files touched | Local stream bytes |
|---|---:|---:|---:|
| Q54 any matches | 100 | 1 | 115,999 |
| Q19 latest matches | 100 | 3 | 361,693 |

<details>
<summary>SQL template</summary>

```sql
SELECT eventtime, eventid, eventtype, severity_id
FROM {table}
WHERE cid = {customer}
LIMIT 100;
```

</details>

### Q55 Large domain watchlists

`full` · 6 standard cases

Find HTTP event IDs whose domain appears in a literal `IN` list. Run 10, 1,000 and 10,000 distinct domains against both MAP and the typed NESTED domain.

**Purpose** — Isolate the cost of a growing watchlist from changes in the number of matches. The same ten observed domains appear in every list. The extra entries are absent from this snapshot's HTTP traffic.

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

## Reading the SQL templates

| Placeholder | How the local runner fills it |
|---|---|
| `{table}`, `{inventory}`, `{history}`, `{enrichment}`, `{versions}`, `{aligned}`, `{domains}` | A table name and its pinned snapshot. Q32 uses the aligned event table as its left input. |
| `{customer}`, `{start}`, `{end}` | The customer of the busiest machine and the first ten minutes of the hour. Q17 instead uses the keys of a single sampled event. |
| `{wide_fields}`, `{projection}`, `{attribute_payload}` | All fields, a chosen prefix of the field list, or the expression that consumes and hashes the payload. |
| `{late_predicate}`, `{zero_match_predicate}` | An observed activity/severity pair or an absent ID verified on the pinned data. |
| `{domain}`, `{agent}`, `{url}`, `{categories}`, `{headers}` | A layout-specific column, path or JSON extraction for the same HTTP value. |
| `{domain_list}` | The quoted domain literals for one Q55 size. Each layout uses the same lists. See [watchlist calibration](local-analytics.md#early-stopping-and-domain-watchlists). |
| `{page_cid}`, `{page_sid}`, `{page_sids}`, `{page_start}`, `{page_end}`, `{page_low}`, `{page_high}` | Customer, machine, machine list, time bounds and the equally selective ID interval from `page-index-selection.json`. |

For the remaining expressions and literals, check `parameters.json`, the
[SQL renderer](../scripts/benchmarks/analytics_queries.py) and the SQL files
in the same run directory. The SQL below each ID retains the original registry
placeholders. All four representations of Q35–Q44 share a template.

## Controlled comparisons

These 52 cases supplement the 97 standard cases. They are generated from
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

The second command runs all 149 Spark cases once. Add `--trace-reads` for a
separate diagnostic run. A single ID such as `--query-ids Q35` selects its
standard cases only. Each invocation writes a fresh `run-*/` directory.
See [local setup](local-analytics.md#run-locally) and the
[reader measurement notes](reader-diagnostics.md#read-the-evidence).

[Back to the index](#find-a-query)

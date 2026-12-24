# SELECT benchmark proposals

For the standard suite and 25 opt-in queries, see the [query catalog](query-catalog.md).
The original Q01–Q15 registry below is still used by [Minikube](minikube.md)
on MAP and VARIANT and by [GKE Spark and Comet](gke.md) and [Trino](trino.md)
on MAP. Its [SQL templates](../sql/select/queries.json) are shared with
analytics, which adds a timing predicate to Q14 and uses a different fixture.

Jump to the [Q64–Q82 examples](#proposed-analytics-queries),
[additional TPC-DS comparisons](#additional-tpc-ds-comparisons) or
[controlled regex experiments](#regex-heavy-threat-hunting).
The [roadmap](benchmark-roadmap.md) connects queries, compaction and CDC.

## Original 15-query suite

| ID | Workload | Main feature |
|---|---|---|
| Q01 | Count events per customer, event type and minute. | Narrow column scan and grouped aggregation. |
| Q02 | Return the 100 most frequent process executables. | Aggregation followed by an ordered top-N limit. |
| Q03 | Count distinct machines contacting each destination IP and port. | Exact distinct aggregation and its shuffle/state cost. |
| Q04 | Correlate process launches with subsequent network activity. | Join two filtered/aggregated event streams on customer, machine and process identity. |
| Q05 | Compute the change in each machine’s event count between observed minutes. | Partitioned ordered window evaluation using LAG. |
| Q06 | Count matches for two real attribute keys in one scan. | MAP lookup versus typed VARIANT extraction; includes shredded and residual keys in paired tests. |
| Q07 | Read all event fields for one customer and time interval. | Wide projection, payload decoding and result materialization after customer/time filtering. |
| Q08 | Evaluate 25 independent command-line detection patterns. | Regex evaluation on long strings; each rule contributes its own count. |
| Q09 | Count rows matching a selective predicate on activity_id and severity_id. | Row-level filtering of narrow scalar columns without decoding attribute payloads; a late-filter/count workload. |
| Q10 | Return event IDs and complete attribute payloads for exactly the Q09 matches. | Late materialization of MAP payloads (or the matching VARIANT payload); rejected rows need no output payload. |
| Q11 | Find rare PowerShell process launches with a long encoded-command argument. | Selective executable filtering followed by a portable regex hunt, returning matching activity details. |
| Q12 | Find process launches with no matching network activity in the next five minutes. | Correlated NOT EXISTS / anti-join with ordinary NULL-key equality and a bounded time predicate. |
| Q13 | Expand attribute entries and count two observed keys within their selected event scopes. | Lateral EXPLODE of MAP entries, or VARIANT_EXPLODE of object fields, followed by key filtering and aggregation. |
| Q14 | Correlate each process identity with its first observed DNS and network activity within five minutes of launch. | Three-way join of separately aggregated streams; one row per customer/machine/PID prevents raw-event Cartesian multiplication. |
| Q15 | Project event IDs and complete attribute payloads for a verified-absent event ID. | Zero-result payload deferral using a pushable scalar equality that survives conservative file bounds; separates filter/metadata reads from unnecessary MAP or VARIANT payload work. |

Use actual generated values for query parameters. Include frequent and uncommon
customers, machines and executable names, and record selectivity. The current
dataset covers one hour; time predicates must fall inside that hour.

Q04 must use customer and machine identity along with process identity. Process
launch rows identify the launched process, while related DNS/network rows identify
it through `actor.process`; joining the same field name on both sides would be
incorrect. Bound the time interval and account for process-ID reuse. Aggregate or
deduplicate where necessary to avoid an accidental many-to-many explosion.

Resolve field names against the generated schema before implementing SQL. Column
promotion depends on the selected field list. A field can be promoted or remain
in `attributes`. The table has synthetic, flattened OCSF-derived fields rather
than nested native OCSF documents. See [the dataset contract](dataset.md).

## Regex-heavy threat hunting

Q08 scans command lines for suspicious patterns. Detection strings are inert data;
the benchmark never executes commands. The rules represent benchmark workloads,
not a production detection system.

Proposed rule families:

- Encoded PowerShell: executable name, encoding switch and a long Base64-like token.
- Download and execute: `curl` or `wget` followed by a pipe into a shell.
- Suspicious script launch: interpreter name, argument structure and script extension.
- Suspicious paths: temporary-directory execution with selected filename patterns.

Keep a versioned rule catalogue with rule ID, pattern, flags and expected matches
for fixture strings. Define the pattern independently of SQL string escaping;
render or bind it consistently for each engine. Initially use a shared subset of
regex features: avoid backreferences, lookbehind and nested ambiguous quantifiers.
Pattern semantics and native support must be tested rather than assumed identical.

The initial prototype uses existing synthetic command lines and a 25-rule bank.
It does not inject attacks or claim that physically shredded fields are projected
efficiently by the reader; the Minikube guide records observed reader limits.

### Workload variants

| Variant | Proposal | Purpose |
|---|---|---|
| R1: single rule | Evaluate one moderately complex regex on every non-null command line | Baseline regex throughput |
| R2: rule bank | Evaluate 10, 25 and 50 independent rules, returning a count for each | Scale regex work per row |
| R3: near-matches | Use long benign strings that resemble malicious commands but fail late | Exercise matching beyond obvious positives |
| R4: map comparison | Evaluate identical rules on identical strings stored in a scalar column and a map entry | Isolate map-access overhead |
| R5: filtered hunt | Restrict customer/time/process events before evaluating the rules | Measure a realistic investigation query |

For R2, use independent conditional aggregates so the requested work evaluates
every rule; one large OR expression can short-circuit and perform much less work.
Avoid selecting a regex result and then only calling `count()` on the projection:
the optimizer may remove the regex evaluation. Return matched counts that depend
on each predicate. Confirm the actual executed plan.

R4 requires a dedicated input variant duplicating the same command-line text in a
promoted scalar column and a benchmark-specific map key. Do not compare unrelated
fields or silently add synthetic keys to the normal OCSF attribute contract. Treat
this as a separate dataset with its own fingerprint and table.

### Proposed generator controls

These are proposed properties, not currently supported configuration:

| Property | Suggested initial value | Meaning |
|---|---|---|
| `dataset.threats.enabled` | `false` | Explicitly opt into injected strings |
| `dataset.threats.matchRate` | `0.001` | Fraction of eligible command lines carrying a positive fixture |
| `dataset.threats.nearMatchRate` | `0.05` | Fraction carrying a benign near-match |
| `dataset.threats.ruleSet` | Versioned fixture file | Patterns, positive cases and negative cases |
| `dataset.threats.maxCommandLength` | `4096` | Bound generated command length in characters |

Preserve the normal calibrated length distribution as the baseline. Introduce
separate long-string stress profiles instead of making every command unusually
long. Use the existing deterministic seed, and include injection settings and
fixture content in the input fingerprint. Record eligible rows, non-null rows,
string-length distribution, injected cases and observed matches per rule. Observed
matches can exceed injected positives when a normal synthetic command also matches.

Existing input can run Q08,
but may contain few or no positives. Controlled positive/near-match studies need a
new table; existing input must not be overwritten.

## Fair measurement

1. Pin Spark/Iceberg versions, engine versions, hardware, memory, concurrency,
   compression and FileIO settings. Use the same snapshot for all engines.
2. Keep original small-file, bin-packed and sorted layouts as separate experiments.
   Record file count, bytes and sort order; layout can dominate selective reads.
3. Use one untimed warm-up followed by at least two measured executions per query.
   This is a warm-cache measurement protocol, not a guarantee that all data fits
   in memory. Record query/engine order and rotate it between comparison rounds.
4. Exclude application startup, setup, explain output and result verification from
   query timing. Report end-to-end query completion, including Iceberg planning,
   task execution and the defined result-consumption step.
5. Use small aggregate outputs where practical. For large timeline/wide results,
   consume every selected value with a common bounded-memory sink; include that
   cost and report it. Do not use `show()`, a driver-sized `collect()`, or a write
   benchmark as the result sink. Verify the plan still decodes selected columns.
6. Run correctness checks separately: aggregate result equality or deterministic
   fingerprints as appropriate. Establish SQL null, case and regex semantics with
   small fixtures first. Performance runs can skip these checks explicitly.
7. Collect lightweight counters only. Do not silently enable wall/thread sampling
   or detailed profiling. Inspect native coverage outside measured executions.

For the paired map/scalar test, keep rows, strings, rules, selectivity and output
identical. Run both variants against the same dedicated table. A time difference
then includes map decoding/lookup and any plan/fallback differences; inspect those
before attributing it entirely to the map data structure.

## Metrics to retain

- Query ID, parameters, rule-set version, snapshot ID and input/layout fingerprint.
- Each execution's wall time, plus median and range; label warm-up separately.
- Matching/output rows and per-rule counts.
- Scan bytes/records, files read/pruned where exposed, and non-null string volume.
- Executor CPU time, run time, GC, peak execution memory and spill.
- Shuffle read/write bytes, fetch wait, task duration distribution and failed/retried tasks.
- Basic pod/node CPU and memory observations using the existing collectors.
- Executed physical plans and evidence of native operators or JVM fallback.

Do not equate executor CPU utilization with regex efficiency. A rule can fall back
to JVM execution, input may be storage-bound, and regex libraries may differ.
Report mixed/native/JVM coverage alongside timings. Only report bytes-per-second
for a clearly defined denominator, such as physical scan bytes or processed string
bytes; these are different metrics.

## Further experiments

1. Controlled near-match / long-string regex inputs, with an explicit dataset fingerprint.
2. Dedicated scalar/MAP copies of identical strings to isolate lookup overhead.
3. Reader-supported late filtering/materialization on/off comparisons for Q09/Q10,
   recording actual pushed predicates, pruning and decoded payload metrics.
4. Layout comparisons against immutable small-file, bin-packed and sorted snapshots.

Start with a smoke dataset to check semantics and engine coverage before a full
comparison. This document does not authorize infrastructure creation or a run.

## Implemented join and expansion workloads

The former coverage-gap proposals are now executable **Q12–Q14**:

- **Q12: NOT EXISTS anti-join** finds launches without matching network activity
  in the next five minutes. It tests unmatched rows, NULL-key equality and
  correlated-subquery planning in addition to the inner join in Q04.
- **Q13: attribute expansion** uses `EXPLODE` for MAP and `VARIANT_EXPLODE` for
  VARIANT objects, counting the same selected literal keys. It tests row expansion
  and post-expansion filtering without comparing incompatible raw value types.
- **Q14: three-way correlation** joins per-identity launch, DNS and network
  aggregates, avoiding Cartesian multiplication of raw events. Record the actual
  physical join strategy; three SQL inputs do not guarantee two shuffle joins.

The [query guide](../sql/select/README.md#anti-join-attribute-expansion-and-multiway-join)
records exact time/count semantics and limitations. Local Spark fixture execution
is available through `:jobs-spark40:verifySelectProposals`; performance/native
coverage still requires a separately authorized benchmark run.

See [Spark join types](https://spark.apache.org/docs/4.0.2/sql-ref-syntax-qry-select-join.html)
and [lateral table-valued functions](https://spark.apache.org/docs/4.0.0/sql-ref-syntax-qry-select-tvf.html).

## Proposed analytics queries

**Q64–Q82 are available with `--suite extended`.** See the
[executable templates](../sql/select/analytics-extended.json) and
[case guide](query-catalog.md#opt-in-query-cases). The examples below
show the SQL patterns. The surrounding notes also describe further
experiments, including alternate data distributions and statistics.
Numbers prefixed with DS refer to the [external SQL](tpcds-coverage.md).

| Question | Query examples |
|---|---|
| Can the engine reduce work early? | [Q64–Q67](#ranking-and-runtime-filters) |
| What happens as groups or joins grow? | [Q68–Q71](#aggregation-and-joins) |
| Which operators create large intermediate results? | [Q72–Q76](#windows-lookups-and-aggregate-state) |
| How do complex expressions and wide rows behave? | [Q77–Q81](#nested-data-and-multi-stage-analytics) |
| Can independent scalar subqueries share work? | [Q82](#q82-conditional-scalar-aggregates) |
| What other TPC-DS patterns merit a test? | [Additional comparisons](#additional-tpc-ds-comparisons) |

These Spark SQL examples use short view names for the pinned
[analytics tables](../sql/schema/analytics-v1.sql). Bind `events_map` to the
prepared MAP snapshot for the selected size. Q77 also needs `events_nested`.
Bind each join input to its own recorded snapshot. Braced parameters stand
for calibrated, typed SQL literals or lists of literals. Save their values
and observed selectivity before timing. Intervals and thresholds shown as
constants are starting points for the one-hour input.

Run each comparison on identical logical rows. Check results on a small
fixture first, then verify the scaled result outside the timer. Consume
all projected columns. Capture actual plans, native coverage, rows per
stage, input bytes, shuffle, peak memory, spill and task times using the
[measurement contract](../benchmark-requirements.md). A plan that stays
the same across two SQL forms is a useful result.

### Ranking and runtime filters

#### Q64 Latest ten events per machine

```sql
WITH ranked AS (
  SELECT cid, sid, eventid, eventtime,
         row_number() OVER (
           PARTITION BY cid, sid ORDER BY eventtime DESC, eventid
         ) AS rn
  FROM events_map
)
SELECT cid, sid, eventid, eventtime, rn FROM ranked WHERE rn <= 10
```

Compare with a full ranking on the same keys. Verify exactly
`min(10, group size)` winners, including equal timestamps and small groups.
Check rows reaching the exchange and final sort. A full ranking emits more
rows, so report its output cost separately.

#### Q65 Top destinations including ties

```sql
WITH hits AS (
  SELECT cid, dst_endpoint__ip AS ip, count(*) AS n
  FROM events_map
  WHERE eventtype = 'network_activity' AND dst_endpoint__ip IS NOT NULL
  GROUP BY cid, dst_endpoint__ip
), ranked AS (
  SELECT *, rank() OVER (PARTITION BY cid ORDER BY n DESC) AS rnk
  FROM hits
)
SELECT cid, ip, n, rnk FROM ranked WHERE rnk <= 10
```

Include ties across tenth place. For each winner, the expected rank is one
plus the number of destinations with more hits. Keep IP out of the window
ordering so ties survive. Compare the cutoff with ranking every destination.

#### Q66 Dynamic partition pruning

```sql
WITH cohort AS (
  SELECT DISTINCT cid FROM machine_inventory
  WHERE sid IN ({machine_ids})
)
SELECT e.eventtype, count(*) AS n
FROM events_map e JOIN cohort c ON e.cid = c.cid
GROUP BY e.eventtype
```

Hostnames repeat across customers. Choose inventory machine IDs that cover 1, 5, 25 and 50 of the 50
customer buckets. Record the actual sets and bucket occupancy. On smoke use
the available one or two buckets. Compare pruning off, pruning on and an
equivalent literal customer predicate. Require identical counts. Measure
buckets and files opened to distinguish scan pruning from later filtering.

#### Q67 Runtime Bloom filter on event IDs

```sql
SELECT e.eventtype, count(*) AS n, sum(x.risk_score) AS risk
FROM events_map e JOIN event_enrichment x ON e.eventid = x.eventid
WHERE x.risk_score >= {risk_floor}
GROUP BY e.eventtype
```

Compare the exact join with runtime filtering enabled and disabled.
Vary the build size through the threshold. For an independent hit-rate
sweep, prepare a separate build input with equal-sized sets of unique IDs
and replace a controlled fraction with verified misses. Verify each pair
against its own exact join. Inspect filter construction, probe rows and
shuffle. Q17's persisted Parquet Bloom filters test a different mechanism.

### Aggregation and joins

#### Q68 High-cardinality composite groups

```sql
SELECT cid, sid, file__path, count(*) AS n
FROM events_map
WHERE eventtype = 'file_activity'
GROUP BY cid, sid, file__path
```

Compare grouping by machine with grouping by machine and path. Measure
the actual group count and partial reduction before calling this a
million-key test. Verify every group on the fixture and reconcile the sum
of counts with all file events, including null paths.

#### Q69 Raw DNS and network interval join

```sql
SELECT d.eventid AS lookup_id, n.eventid AS contact_id
FROM events_map d JOIN events_map n
  ON d.cid = n.cid AND d.sid = n.sid
 AND n.eventtime >= d.eventtime
 AND n.eventtime < d.eventtime + INTERVAL 5 SECONDS
WHERE d.eventtype = 'dns_activity' AND n.eventtype = 'network_activity'
```

Return every time-adjacent pair. Proximity alone does not establish that a
lookup caused a contact. Test zero, one and several matches. A contact at
the lookup time qualifies and one exactly five seconds later does not.
Compare the same-key candidate count with the emitted pairs. Q14 reduces
each identity before the join, so it has a different expected result.

#### Q70 Nullable exclusion keys

```sql
WITH probe(k) AS (VALUES (1), (2), (NULL)),
     blocked(k) AS (VALUES (2), (2), (NULL))
SELECT 'not_in' AS form, k FROM probe WHERE k NOT IN (SELECT k FROM blocked)
UNION ALL
SELECT 'not_exists', p.k FROM probe p
WHERE NOT EXISTS (SELECT 1 FROM blocked b WHERE b.k = p.k)
UNION ALL
SELECT 'anti', p.k FROM probe p LEFT ANTI JOIN blocked b ON b.k = p.k
```

This fixture returns no `not_in` rows. The other forms each return 1 and
null. Remove the build null and `not_in` returns only 1. An empty build
returns all three probe rows for every form. Time the arms separately on
a nullable event key such as `dst_endpoint__port`. Check duplicate probe
rows and inspect the null-aware plan.

#### Q71 Join order under reversed selectivity

```sql
SELECT m.department, x.classification, count(*) AS n, sum(x.risk_score) AS risk
FROM events_map e
JOIN machine_inventory m ON e.cid = m.cid AND e.sid = m.sid
JOIN event_enrichment x ON e.eventid = x.eventid
WHERE e.eventtype = 'http_activity'
  AND m.risk_score >= {inventory_floor}
  AND x.risk_score >= {enrichment_floor}
GROUP BY m.department, x.classification
```

Calibrate one pair of cutoffs that makes inventory more selective and a
second that reverses the order. Within each pair, compare the unhinted
plan with both join orders under absent, accurate and stale statistics.
Keep adaptive execution fixed per comparison. Verify identical aggregates
and capture estimated versus observed rows after the first join. Retain
this as a Q31 variant if the plans expose no distinct decision.

### Windows, lookups and aggregate state

#### Q72 Session boundaries and cumulative numbering

```sql
WITH previous AS (
  SELECT cid, sid, eventid, eventtime,
         lag(eventtime) OVER (
           PARTITION BY cid, sid ORDER BY eventtime, eventid
         ) AS prev_time
  FROM events_map
)
SELECT cid, sid, eventid,
       sum(CASE WHEN prev_time IS NULL
                     OR eventtime > prev_time + INTERVAL 30 SECONDS
                THEN 1 ELSE 0 END) OVER (
         PARTITION BY cid, sid ORDER BY eventtime, eventid
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS session_no
FROM previous
```

Session numbers start at one. A gap of exactly 30 seconds stays in the
current session. Check tied timestamps and longer gaps against a sequential
walk of each machine's rows. Inspect whether both windows share sorting.

#### Q73 Large self-join with duplicate keys

```sql
WITH contacts AS (
  SELECT cid, sid, date_trunc('minute', eventtime) AS minute_ts, eventid
  FROM events_map WHERE eventtype = 'network_activity'
)
SELECT a.cid, a.sid, a.minute_ts, count(*) AS pairs
FROM contacts a JOIN contacts b
  ON a.cid = b.cid AND a.sid = b.sid AND a.minute_ts = b.minute_ts
 AND a.eventid < b.eventid
GROUP BY a.cid, a.sid, a.minute_ts
```

For a group of `n` distinct events, expect `n * (n - 1) / 2` unordered
pairs. The grouped-count control should omit groups smaller than two.
Use it to estimate pair volume before widening the interval. Vary skew
and inspect the slowest task. Q69 instead joins different event streams.

#### Q74 Several exact distinct expressions

```sql
SELECT cid, count(DISTINCT eventid) AS events,
       count(DISTINCT file__path) AS paths,
       count(DISTINCT sid, file__path) AS machine_paths
FROM events_map
WHERE eventtype = 'file_activity'
GROUP BY cid
```

Run each aggregate separately and compare its output with the matching
column. Record distinct cardinalities, expanded rows and spill. A null
path contributes to neither path count. Compare against Q20's two-key
workload only after accounting for the different event population.

#### Q75 Batch event lookup

```sql
SELECT eventid, cid, sid, eventtime
FROM events_map WHERE eventid IN ({event_ids})
```

Generate lists of 10,000, 50,000 and 100,000 distinct IDs with a fixed set
of hits and increasing verified misses. Separately vary hit rate at fixed
size. Compare with a semi join against the same keys. Validate exactly the
known hits. Track SQL size, planning, file reads and execution separately.

#### Q76 Per-customer collection state

```sql
SELECT cid, collect_set(file__path) AS paths
FROM events_map WHERE eventtype = 'file_activity'
GROUP BY cid
```

Compare with `collect_list` to measure the cost of retaining duplicates.
Exclude null paths from both reference collections. Compare sets and
multisets outside timing because element order can vary. Check the largest
group and serialized result size before increasing scale. Drain the arrays
on workers so the driver never has to hold every collection.

### Nested data and multi-stage analytics

#### Q77 Chained expansion of nested collections

```sql
SELECT category, h.name AS header_name, count(*) AS n
FROM events_nested e
LATERAL VIEW explode(e.http.categories) c AS category
LATERAL VIEW explode(e.http.headers) a AS h
WHERE e.eventtype = 'http_activity'
GROUP BY category, h.name
```

Each event contributes the product of its category and header counts.
Null or empty arrays yield zero rows. Compare with expanding just one
array, then inspect row counts after each expansion. Verify both the total
and each category and header group. Schedule this case while NESTED is
available on rotating profiles.

#### Q78 JSON extraction and string processing

```sql
WITH requests AS (
  SELECT element_at(attributes, 'http_request.http_headers') AS headers
  FROM events_map WHERE eventtype = 'http_activity'
)
SELECT lower(trim(get_json_object(headers, '$[0].name'))) AS header_name,
       count(*) AS n,
       sum(length(get_json_object(headers, '$[0].value'))) AS value_chars
FROM requests
GROUP BY lower(trim(get_json_object(headers, '$[0].name')))
```

Compare repeated JSON extraction with one typed `from_json` projection
and a safe first-element lookup. Verify missing and empty arrays, null
values and the first header's value length. Keep malformed JSON in a
separate fixture with a declared error policy. Inspect repeated parsing
and native fallback. The generated first header is normally `Host`, so
this measures parsing more than grouping.

#### Q79 Exact and approximate percentiles

```sql
SELECT percentile(http_response__latency, array(0.5D, 0.95D)) AS latency
FROM events_map WHERE eventtype = 'http_activity'
```

Compare with `percentile_approx` at the same probabilities and fixed
accuracy on exactly the same non-null rows. Check the exact values against
a sorted reference, including an even-sized sample. Evaluate the approximate
result by rank error with ties. Report memory, spill and distinct values.

#### Q80 Wide-row deduplication

```sql
WITH ranked AS (
  SELECT e.*, v.version, v.risk_score AS version_risk,
         row_number() OVER (
           PARTITION BY e.eventid ORDER BY v.version DESC
         ) AS rn
  FROM events_map e JOIN enrichment_history v ON e.eventid = v.eventid
)
SELECT * FROM ranked WHERE rn = 1
```

Compare with ranking only the version rows, keeping the latest version
and then joining the winners to the same event snapshot. Return the same
columns and order in both projections, including `rn`. Verify every output
payload and one winner per matched event. Measure shuffle bytes and when
the engine fetches wide columns. Q28 supplies the narrow ranking control.

#### Q81 Multi-stage security detection

```sql
WITH minutes AS (
  SELECT e.cid, e.sid, date_trunc('minute', e.eventtime) AS minute_ts,
         count(*) AS hits
  FROM events_map e
  JOIN machine_inventory m ON e.cid = m.cid AND e.sid = m.sid
  JOIN event_enrichment x ON e.eventid = x.eventid
  WHERE e.eventtype = 'network_activity' AND m.is_critical
    AND x.risk_score >= {risk_floor}
  GROUP BY e.cid, e.sid, date_trunc('minute', e.eventtime)
), bursts AS (
  SELECT *, sum(hits) OVER (
    PARTITION BY cid, sid ORDER BY minute_ts
    RANGE BETWEEN INTERVAL 4 MINUTES PRECEDING AND CURRENT ROW
  ) AS five_minute_hits
  FROM minutes
)
SELECT cid, sid, minute_ts, five_minute_hits
FROM bursts WHERE five_minute_hits >= {burst_floor}
```

Calibrate the thresholds to retain both positive and negative examples.
For each observed minute, count matching contacts from the start of the
fourth preceding minute up to the end of the current minute. Check gaps
and exact boundaries. Compare the combined plan with independent counts
at each stage. Treat the result as a synthetic detection workload.

### Q82 Conditional scalar aggregates

Adapt [TPC-DS 9](tpcds-coverage.md#ds1-to-ds25) to inbound and outbound traffic.
Pick four increasing byte boundaries `b1` through `b4` and five integer row
thresholds `t1` through `t5`. Freeze them for both forms. The five bands
partition the non-null traffic totals. For each band, average inbound bytes
if its count exceeds the threshold and outbound bytes otherwise.

**Scalar form.** Five decisions each contain one count and two average
subqueries. These 15 references do not imply 15 physical scans.

```sql
WITH traffic AS (
  SELECT traffic__bytes AS b, traffic__bytes_in AS rx, traffic__bytes_out AS tx
  FROM events_map WHERE eventtype = 'network_activity'
)
SELECT
  CASE WHEN (SELECT count(*) FROM traffic WHERE b < {b1}) > {t1}
       THEN (SELECT avg(rx) FROM traffic WHERE b < {b1})
       ELSE (SELECT avg(tx) FROM traffic WHERE b < {b1}) END AS band1,
  CASE WHEN (SELECT count(*) FROM traffic WHERE b >= {b1} AND b < {b2}) > {t2}
       THEN (SELECT avg(rx) FROM traffic WHERE b >= {b1} AND b < {b2})
       ELSE (SELECT avg(tx) FROM traffic WHERE b >= {b1} AND b < {b2}) END AS band2,
  CASE WHEN (SELECT count(*) FROM traffic WHERE b >= {b2} AND b < {b3}) > {t3}
       THEN (SELECT avg(rx) FROM traffic WHERE b >= {b2} AND b < {b3})
       ELSE (SELECT avg(tx) FROM traffic WHERE b >= {b2} AND b < {b3}) END AS band3,
  CASE WHEN (SELECT count(*) FROM traffic WHERE b >= {b3} AND b < {b4}) > {t4}
       THEN (SELECT avg(rx) FROM traffic WHERE b >= {b3} AND b < {b4})
       ELSE (SELECT avg(tx) FROM traffic WHERE b >= {b3} AND b < {b4}) END AS band4,
  CASE WHEN (SELECT count(*) FROM traffic WHERE b >= {b4}) > {t5}
       THEN (SELECT avg(rx) FROM traffic WHERE b >= {b4})
       ELSE (SELECT avg(tx) FROM traffic WHERE b >= {b4}) END AS band5
```

**Conditional aggregate control.** Express the same five outputs over one
input. Check the physical plan for the number of scans in each form.

```sql
WITH traffic AS (
  SELECT traffic__bytes AS b, traffic__bytes_in AS rx, traffic__bytes_out AS tx
  FROM events_map WHERE eventtype = 'network_activity'
)
SELECT
  CASE WHEN count(CASE WHEN b < {b1} THEN 1 END) > {t1}
       THEN avg(CASE WHEN b < {b1} THEN rx END)
       ELSE avg(CASE WHEN b < {b1} THEN tx END) END AS band1,
  CASE WHEN count(CASE WHEN b >= {b1} AND b < {b2} THEN 1 END) > {t2}
       THEN avg(CASE WHEN b >= {b1} AND b < {b2} THEN rx END)
       ELSE avg(CASE WHEN b >= {b1} AND b < {b2} THEN tx END) END AS band2,
  CASE WHEN count(CASE WHEN b >= {b2} AND b < {b3} THEN 1 END) > {t3}
       THEN avg(CASE WHEN b >= {b2} AND b < {b3} THEN rx END)
       ELSE avg(CASE WHEN b >= {b2} AND b < {b3} THEN tx END) END AS band3,
  CASE WHEN count(CASE WHEN b >= {b3} AND b < {b4} THEN 1 END) > {t4}
       THEN avg(CASE WHEN b >= {b3} AND b < {b4} THEN rx END)
       ELSE avg(CASE WHEN b >= {b3} AND b < {b4} THEN tx END) END AS band4,
  CASE WHEN count(CASE WHEN b >= {b4} THEN 1 END) > {t5}
       THEN avg(CASE WHEN b >= {b4} THEN rx END)
       ELSE avg(CASE WHEN b >= {b4} THEN tx END) END AS band5
FROM traffic
```

Require one row with five matching averages within the declared numeric
tolerance. Include bands on both sides of their thresholds, equality
(which selects outbound), distinct inbound and outbound averages, and an
empty band (null). Test events exactly on each boundary. Repeat with
10 and 20 bands, giving 30 and 60 scalar subqueries. Compare planning,
subquery stages, reuse, bytes read and execution time. Add a duplicated
subquery to distinguish identical-expression reuse from merging different
aggregates. Time the six one-row aggregates from DS28 and eight joined
counts from DS88 as separate variants, each with its own control.

For a small correctness check, set the four boundaries to 100, 200, 300
and 400 bytes and the thresholds to 1, 2, 3, 4 and 5 rows. Use network
events with inbound and outbound byte pairs `(3, 7)`, `(5, 94)`, `(33, 67)`,
`(40, 159)`, `(30, 170)` and `(100, 300)`. Set each total to the sum of
its pair. Both queries should return `(4, 113, 170, NULL, 300)`. The second
band has exactly two events, so the strict comparison selects outbound.

## Additional TPC-DS comparisons

Run these five examples as **Q83–Q87** with `--suite ds-patterns`. They complement Q82
and the [first experiments in the coverage review](tpcds-coverage.md#first-experiments).
Use an existing ID with a variant when only the SQL formulation changes.

### Correlated alternatives and exclusions

**Q83**

DS10 and DS35 combine a required match with two alternatives.

```sql
SELECT m.cid, m.sid
FROM machine_inventory m
WHERE EXISTS (
  SELECT 1 FROM events_map p WHERE p.cid = m.cid AND p.sid = m.sid
    AND p.eventtype = 'process_activity' AND p.activity_id = 1
) AND (
  EXISTS (SELECT 1 FROM events_map d WHERE d.cid = m.cid AND d.sid = m.sid
          AND d.eventtype = 'dns_activity')
  OR EXISTS (SELECT 1 FROM events_map n WHERE n.cid = m.cid AND n.sid = m.sid
             AND n.eventtype = 'network_activity')
)
```

Compare with a single existence check over a union of the two branches.
Include machines with both matches, one or neither. Duplicate matches must
never multiply a machine. In the DS69 variant, require absence of both.
For DS16 and DS94, require another contact on a different port for the
same machine and exclude machines with a DNS event. Check membership and
multiplicities separately.

### Ranking rollup levels

**Q84**

DS36, DS67, DS70 and DS86 combine aggregation and ranking.

```sql
WITH levels AS (
  SELECT cid, sid, dst_endpoint__port AS port,
         grouping_id(cid, sid, dst_endpoint__port) AS level_id,
         sum(traffic__bytes) AS bytes_total
  FROM events_map WHERE eventtype = 'network_activity'
  GROUP BY ROLLUP (cid, sid, dst_endpoint__port)
), ranked AS (
  SELECT *, rank() OVER (
    PARTITION BY level_id,
      CASE WHEN level_id IN (0, 1) THEN cid END,
      CASE WHEN level_id = 0 THEN sid END
    ORDER BY bytes_total DESC
  ) AS rnk FROM levels
)
SELECT * FROM ranked WHERE rnk <= 10
```

Compare against four separately grouped levels combined with `UNION ALL`
before ranking. Verify detail, machine, customer and grand totals before the
cutoff. Preserve ties. Grouping bits distinguish real nulls from subtotals.

### Cumulative windows over sparse streams

**Q85**

DS51 aligns two time series after computing independent running totals.

```sql
WITH dns AS (
  SELECT cid, sid, date_trunc('minute', eventtime) AS minute_ts,
         sum(count(*)) OVER (
           PARTITION BY cid, sid ORDER BY date_trunc('minute', eventtime)
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
         ) AS lookups
  FROM events_map WHERE eventtype = 'dns_activity'
  GROUP BY cid, sid, date_trunc('minute', eventtime)
), net AS (
  SELECT cid, sid, date_trunc('minute', eventtime) AS minute_ts,
         sum(count(*)) OVER (
           PARTITION BY cid, sid ORDER BY date_trunc('minute', eventtime)
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
         ) AS contacts
  FROM events_map WHERE eventtype = 'network_activity'
  GROUP BY cid, sid, date_trunc('minute', eventtime)
)
SELECT cid, sid, minute_ts, max(lookups) OVER w AS dns_total,
       max(contacts) OVER w AS network_total
FROM dns FULL OUTER JOIN net USING (cid, sid, minute_ts)
WINDOW w AS (PARTITION BY cid, sid ORDER BY minute_ts
             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
```

Compare with a tagged union grouped once per machine and minute followed
by two running sums. Use null contributions for an absent side until its
first observation. Check one-sided minutes, gaps and final counts.
The running maximum works because these counters cannot decrease.

### Six inputs with mixed joins

**Q86**

DS64, DS72 and DS85 motivate a wider join than Q31 or Q71.

```sql
SELECT m.region, h.department, d.domain, count(*) AS joined_rows,
       count(DISTINCT e.eventid) AS events, sum(v.risk_score) AS version_risk
FROM events_map e
JOIN machine_inventory m ON m.cid = e.cid AND m.sid = e.sid
JOIN machine_inventory_history h ON h.cid = e.cid AND h.sid = e.sid
  AND e.eventtime >= h.valid_from AND e.eventtime < h.valid_until
JOIN http_domains d ON d.domain = element_at(e.attributes, 'http_request.url.domain')
LEFT JOIN event_enrichment x ON x.eventid = e.eventid AND x.risk_score >= {risk_floor}
LEFT JOIN enrichment_history v ON v.eventid = x.eventid
WHERE e.eventtype = 'http_activity' AND m.is_critical
  AND d.domain IN ({domains})
GROUP BY m.region, h.department, d.domain
```

Vary join order while preserving outer join dependencies. Check half-open
history boundaries, unmatched events and multiple versions. For an eligible
event with `n` matching versions expect `max(1, n)` joined rows. Measure the
largest intermediate result and compare it with the final group count.

### Decimal ratios and sample deviation

**Q87** uses a ten-place decimal ratio and rounds sample deviation to three
places before ranking to keep the comparison stable across input orders.

DS17, DS18, DS39 and DS49 motivate explicit numerical checks and two
different ranking orders.

```sql
WITH metrics AS (
  SELECT cid, sid,
         cast(sum(traffic__bytes_out) AS DECIMAL(28, 4))
           / nullif(cast(sum(traffic__bytes) AS DECIMAL(28, 4)), 0) AS out_share,
         stddev_samp(traffic__bytes) AS variability
  FROM events_map WHERE eventtype = 'network_activity'
  GROUP BY cid, sid
), ranked AS (
  SELECT *,
         rank() OVER (ORDER BY out_share DESC NULLS LAST) AS share_rank,
         rank() OVER (ORDER BY variability DESC NULLS LAST) AS variability_rank
  FROM metrics
)
SELECT * FROM ranked WHERE share_rank <= 10 OR variability_rank <= 10
```

Verify the declared decimal scale and rounding against a high-precision
reference. Test zero denominators and singleton groups. Check floating-point
tolerances and ties before comparing winner sets. Compare single and dual
rankings to identify additional sorts. For DS39, compare variability divided
by a nonzero mean across the two half-hours.

### Q88 Large skewed join

Q26's small table of classification peaks can be broadcast. Q88 keeps the
lookup side large and changes the distribution of the probe keys without
changing the answers. Select it with `--suite skew-join`. See the [experiment
guide](local-comparison.md#q88-large-skewed-join) and [both SQL templates](../sql/select/analytics-extended.json).
The wide payload exposes shuffle and sorting costs that a count-only join
could avoid by pruning columns.

### Variants of existing queries

These additional experiments remain proposals.

The [additional TPC-DS review](tpcds-coverage.md#further-tests) maps these
experiments to the source SQL. Keep the controls separate when null or
duplicate semantics change.

| Starting point | Proposed SQL change | Check |
|---|---|---|
| Q56 · DS4, DS31, DS47, DS57 | Reference grouped traffic four or six times with different filters. Compare a pivot and a neighbor self-join with equivalent window expressions. | Count scans, reused exchanges and missing neighbors. |
| Q57 · DS13, DS48, DS85 | Put a join equality inside both arms of `OR` and compare with extracting the common equality. | Check join strategy, null keys and overlapping arms. |
| Q61 and Q63 · DS14, DS23, DS33, DS83 | Reuse a three-stream intersection across union branches. Apply a shared scalar threshold in `HAVING`. | Verify key uniqueness and branch totals. Inspect repeated work. |
| Q27 · DS40, DS78, DS93 | Compare a left join with a null-rejecting right-side `WHERE` filter against the matching inner join. Move the filter to `ON` for a separate preserving case. | Verify the expected change in unmatched rows. |
| Q23 · DS34, DS46, DS73 | Group before and after the inventory join. | Prove key uniqueness and compare sums and shuffle. |
| Q45 · DS66 | Expand the conditional sums across time bands and metrics. | Reconcile totals and measure aggregate state, code generation and spill. |
| Q56 · DS12, DS53, DS89 | Compute share of total and deviation from the mean with windows over grouped sums. | Check denominator scope, missing periods and zero totals. |
| Q33 · DS37, DS82 | Compare a join grouped on retained-side keys against a semi join followed by the same grouping. | Increase right-side duplicates while keeping qualifying keys fixed. |

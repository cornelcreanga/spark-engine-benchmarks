# Lake Analytics

The [query catalog](query-catalog.md) explains what each query returns, why
it is included, which queries to compare and what to inspect in the results.

For a performance-only comparison including Gluten/Velox, Trino and Quanton, use the
[Minikube runner](local-comparison.md). It shares one set of
parameters and reads only retained table layouts.

The default runs **63 queries in 129 cases** over one hour of synthetic OCSF events.
[Two more suites](#opt-in-queries) add 24 queries. The runner
checks the data model, joins and SQL results on local Spark 4.1.4 and Iceberg
1.12.0. It uses a fresh Hadoop catalog inside a local Docker volume mount.
The existing [Minikube prototype](minikube.md) and its 15-query registry remain
available independently.

Use **`--suite core`** for the 25-query selection. For a breakdown of the
selectivity, Top N, nested-field and storage experiments, see
[Reader diagnostics](reader-diagnostics.md).

Open [analytics-v1.sql](../sql/schema/analytics-v1.sql) for the complete
`CREATE TABLE` statements for all ten tables, including the 50-bucket transforms
and sort orders. Use a fresh Iceberg catalog for this standalone schema.
The benchmark launcher creates and populates its own tables. Its per-run
`prepared.json` lives under the ignored `build/` directory.

**Regenerate for revision 2.** See the [S observations and redesigned queries](analytics-observations.md).
The generator version now includes `analytics-v1-r2`, which changes the input
fingerprint. The schema remains `analytics-v1`. Use a new output directory or fresh catalog
namespace. The launcher rejects older inputs. Preserve those snapshots for
reproducing earlier measurements with the corresponding code.

## Run locally

Use Linux with Docker, the repository's [build prerequisites](../CONTRIBUTING.md)
and an initialized Gradle dependency cache. The launcher builds the Spark 4 JAR
offline. Docker can fetch the pinned Spark image on first use. If no cached
Iceberg runtime exists, the launcher downloads it from Maven Central and checks
its SHA-512. The Spark container runs with networking disabled, five local
threads, a five-CPU limit, 12 GiB of memory and an 8 GiB JVM heap. No cloud
account, Kubernetes cluster or additional services are required.

```bash
python3 scripts/benchmarks/local-analytics.py --output build/analytics/example --repetitions 2
```

The output path must be new and under `build/`. To prepare once and reuse the
same tagged inputs, use a different path for the first command below.

```bash
python3 scripts/benchmarks/local-analytics.py --phase prepare --output build/analytics/reuse
python3 scripts/benchmarks/local-analytics.py --phase queries --output build/analytics/reuse --query-ids Q25,Q32,Q42
```

### Choose a suite

| Suite | Query IDs | Cases per repetition | Purpose |
|---|---:|---:|---|
| `smoke` | 10 | 17 | Check representative SQL, joins, layout compatibility and page metadata |
| `core` | 25 | 53 | Routine comparison of scans, late materialization, analytical SQL, joins and complex data |
| `page-index` | 5 | 5 | Q49–Q53 with optional Trino off/on verification |
| `selective-decoding` | 8 | 50 | Vary selectivity, density within the same pages, locality, Top N width and predicate order |
| `nested` | 10 | 52 | Compare four representations, including one leaf vs the full HTTP object and header names vs full headers |
| `storage` | 3 | 27 | Metadata, point lookups, projection width, Bloom and dictionary controls |
| `windows` | 6 | 14 | Q05, Q21, Q28, Q56, Q58 and Q59, including the comparison cases without windows |
| `planning` | 3 | 11 | Compare Q55 literal lists, Q62 risk rules and Q63 union branches |
| `distributed` | 25 | 39 | Inspect joins, windows, set operations, exchanges, shuffle and spill using the local Spark runner |
| `full` | 63 | 129 | All standard cases. Default when no selection is given |
| `extended` | 19 | 67 on smoke, 73 on S/M | Q64–Q82, including the conditional scalar subqueries inspired by TPC-DS 9 |
| `ds-patterns` | 5 | 7 | Q83–Q87, covering existence tests, rollups, sparse windows, mixed joins and numeric ranks |
| `skew-join` | 1 | 2 | [Q88](local-comparison.md#q88-large-skewed-join) compares one hot join key with a uniform distribution on the same wide rows |

Q54 replaces Q46 in `core` so the routine selection stays at 25 IDs. Use
`distributed` or `full` for Q46's complete ordering across partitions. Its
shuffle, spill and full output consumption can dominate a large run. Q55
adds six cases to `full` and can also run by ID. Compare saved selections
before comparing timings with an earlier version of `core`.

Repeat `--suite` to combine selections. Each existing case runs once per
repetition, even when two suites share an ID. Only named diagnostic suites add
their extra variants. Use `--query-ids` separately to run original cases by ID.
See the [exact selections](../scripts/benchmarks/analytics_suites.py).

```bash
# Reuse the warehouse prepared above. These two suites give 30 IDs and 58 Spark cases.
python3 scripts/benchmarks/local-analytics.py --output build/analytics/reuse --phase queries \
  --suite core --suite page-index --trino-page-index --repetitions 2

# All 63 IDs and 52 additional diagnostic cases, for 181 Spark cases per repetition.
python3 scripts/benchmarks/local-analytics.py --output build/analytics/reuse --phase queries \
  --suite full --suite selective-decoding --suite nested --suite storage --trace-reads
```

Each invocation saves a separate `run-*/` directory. A failed preparation may
leave a partial warehouse. Use a fresh directory to retry. Queries check the
generator fingerprint, schemas, current snapshots and `benchmark_input` tags.
The four event representations also require a `select_sorted` tag. Queries
read those explicit sorted snapshot IDs and the tagged join inputs. The
customer-only layout requires a fresh warehouse. Older warehouses are preserved.

## Opt-in queries

Run the optional suites on the prepared small fixture, or isolate one query on
the [M profile](#run-the-m-profile). The default `full` suite stays at Q01–Q63.

```bash
python3 scripts/benchmarks/local-analytics.py --output build/analytics/reuse --phase queries \
  --suite extended --suite ds-patterns --suite skew-join --vectorized
python3 scripts/benchmarks/local-analytics.py --output build/analytics/m --size m --phase queries \
  --query-ids Q82 --vectorized --repetitions 1 --short-query-seconds 0
```

See the [case guide](query-catalog.md#opt-in-query-cases), [SQL templates](../sql/select/analytics-extended.json)
and [design notes](select-benchmark-proposals.md#proposed-analytics-queries).
The small fixture uses independent Python calculations. Scaled runs compare
against Spark controls on the original MAP snapshot and pinned join tables.
Some controls rerun the same SQL on the original file layout. Save
`parameters.json`, rendered SQL, case evidence and plans with the results.

- Q66 selects whole customer cohorts by machine ID. The two smoke buckets
  give two cohort sizes. With 50 occupied buckets the runner uses 1, 5, 25
  and 50. Q66 and Q67 change a Spark optimizer setting per case and restore
  it even on failure. `dynamicPruningInPlan` and `runtimeBloomFilterInPlan`
  flag matching expressions in Spark's plan text. Check scan metrics for
  actual pruning. Native plans may use different operator names.
- Q75 uses ten known hits in 10,000, 50,000 and 100,000 IDs and 100 hits in
  a separate 10,000-ID case. Calibration checks that short misses cannot
  match real event IDs. Q76 sorts and hashes each path collection on the
  worker for stable verification. The timing-only runner drains raw arrays.
- Q77 runs on MAP and NESTED. On S and M it builds the temporary NESTED
  layout, which requires space for another event table. Q80 ranks wide
  event rows. Check free disk and spill before scaling either case.
- Q79 compares interpolated values with a latency histogram and checks the
  approximate values against tie-aware ranks at accuracy 10,000.
- Q82 runs 5, 10 and 20 bands, each as scalar subqueries, as conditional
  aggregates and with an extra copy of the last count. The first band is
  empty. The others alternate between a count above the threshold and
  equality. Averages use relative and absolute tolerances of `1e-9`.
  The number of subqueries alone cannot establish the number of scans.

## Run the S profile

[Size S](../config/workloads/ocsf-analytics-s.properties) targets **50 GiB of
committed MAP Parquet files** before sorting, with 5% tolerance. It uses the
same hour, 256 customers, 64 machines per customer, 14 event classes and 50
customer buckets as the 200 GiB profile. All derived tables share those
events. The size target applies once, to the source. Save the exact session
count and event count from `generated.json` when comparing runs.

Start with a fresh directory. Run these commands separately to inspect disk
usage between phases. The default `--phase all` also works in a fresh directory.

```bash
python3 scripts/benchmarks/local-analytics.py --size s --phase generate --output build/analytics/s
python3 scripts/benchmarks/local-analytics.py --size s --phase prepare --output build/analytics/s
python3 scripts/benchmarks/local-analytics.py --size s --phase queries --output build/analytics/s \
  --suite full --vectorized --repetitions 2
```

Local S requests eight CPUs and an 18 GiB container limit. OSS uses a 14 GiB
JVM heap. See [Comet memory settings](#compare-apache-datafusion-comet-locally).
Separate generation and preparation jobs use two CPU slots per task. Separate
query jobs use one. The example requests vectorized Iceberg reads, zero
warm-ups and two initial measurements per case. With the default short-query
policy the 129 standard cases produce 258 to 645 measurements.
Inspect each scan's columnar flag to verify actual plan coverage. The local warehouse retains the original and sorted MAP
snapshots and six join tables. Budget space for both MAP snapshots, the join
tables, one additional full layout and Spark shuffle and spill. Check actual
usage before running on a shared disk.

For S, the runner processes all MAP cases first. It writes each required
NESTED, VARIANT or MIXED layout from sorted MAP into a unique temporary
Iceberg table, checks physical order and the full logical fingerprint, pins
the snapshot for its cases and drops only that temporary table afterward.
`layout-*.json` records its statistics. Reruns rebuild those temporary
layouts. The first seven tables remain pinned in `prepared.json`. To test
this workflow on the 10,000-event fixture, use `--rotate-layouts` in every
phase. The extra reader diagnostics, stream tracing and paired Trino check
require the default smoke workflow with all layouts retained.

Wide sorts can exhaust memory with eight concurrent writers in a 14 GiB
heap. When a rotating query job prepares a layout, the launcher restarts
the local Spark context in the same JVM with at least two CPU slots per
writer. It restores the original task allocation and verifies the SQL
settings before measuring. Preparation stays outside query timings.

To retry one derived layout, use the same prepared directory, vectorization
setting and sampling policy. The following command runs only the ten MIXED
cases in a new run directory. The previous run remains intact. Match source
snapshot IDs, query parameters, control fingerprints and measurement
settings before reporting the results of separate attempts together.

```bash
python3 scripts/benchmarks/local-analytics.py --size s --phase queries --output build/analytics/s \
  --only-layout mixed --vectorized --repetitions 2
```

The scale checks compare distributed fingerprints to controls over the
pre-sort MAP and pinned join inputs. Equivalent cases share a control.
Q14, Q17, Q22, Q60, Q61 and Q63 also check output cardinalities. Q31 compares
the sum of group counts with the independently measured HTTP overlap.
Q29 checks exact machine rates and percentile rank. Q54 verifies the actual
returned subset against the sparse event ID filter and pre-sort rows. Q46 checks partition
ordering and boundaries outside timing. This differential check shares
Spark SQL semantics with the measured run. Keep the independent small
Python reference as a separate correctness check. Warm-ups are recorded
separately and excluded from the measured summary. Local timings describe
one machine. See [GKE](gke.md#analytics-s-pilot) for a distributed deployment.

## Run the M profile

[Size M](../config/workloads/ocsf-analytics-m.properties) targets **100 GiB of
compressed MAP input** before sorting in a separate `analytics_m_v1` namespace.
It uses the same fleet, CPU and memory settings, layout rotation and sampling
as [size S](#run-the-s-profile). Allow extra disk space for both MAP snapshots,
the six join tables, shuffle files and any temporary layouts.

```bash
python3 scripts/benchmarks/local-analytics.py --size m --phase generate --output build/analytics/m
python3 scripts/benchmarks/local-analytics.py --size m --phase prepare --output build/analytics/m \
  --skip-sort-fingerprint
python3 scripts/benchmarks/local-analytics.py --size m --phase queries --output build/analytics/m \
  --query-ids Q25,Q32 --vectorized
```

After generation, reuse the directory containing `generated.json`. Preparation
calls Iceberg's `rewrite_data_files` with the sort strategy. The optional
`--skip-sort-fingerprint` saves two full-row scans by omitting the comparison
of row hashes before and after the sort. It retains row-count, physical
order, population and snapshot checks. The runner records this choice as
`"sortFingerprint": "skipped"` in `prepared.json`. A later query job that needs
a temporary layout computes one reference fingerprint from sorted MAP for
that job and checks each conversion against it.

The option applies to rotating `--phase prepare` runs (S, M or smoke with
`--rotate-layouts`). Use `--skip-verification` separately only for a timing-only
export. It omits further checks that the local `queries` phase requires.

## Adaptive repetitions and timing

The S and M pilots start with two measured runs for each query, table and case.
If their median wall time is **below five seconds**, it adds three runs.
The reported median includes all five. At exactly five seconds the case
stops at two. Each layout and parameter choice gets its own decision, so
Q55 with 10 domains can run more times than Q55 with 10,000.

To warm each case once and use this policy on an existing S dataset, run

```bash
python3 scripts/benchmarks/local-analytics.py --size s --phase queries --output build/analytics/s \
  --suite full --vectorized --warmups 1 --repetitions 2 --short-query-seconds 5 --short-repetitions 5
```

- `--repetitions` sets the initial count. Local smoke defaults to one fixed
  run. Set a positive `--short-query-seconds` to enable extra runs on smoke.
- `--short-repetitions` sets the **total** for fast cases. An explicit total
  must exceed the initial count and can be at most ten. The default adds
  runs up to five only when the initial count is smaller.
- `--short-query-seconds 0` keeps the count fixed. For a published comparison,
  use the same fixed count and warm-up policy across engines. Adaptive pilots
  can give a faster engine more chances to benefit from warm caches.
- Warm-ups are validated and excluded from both the decision and the median.
  The local default is zero. Use `--warmups 1` when first-use overhead
  could push a short case over the threshold.

Start with `case-medians.csv` or `summary.json` → `caseMedians`. Each row
has the actual count, initial median, **`medianSeconds`** for the full
sample, range and component medians. Compare cases with equal weight unless
you have an explicit workload mix. Pooling repetitions overweights fast cases.

Each measured row in `diagnostics.csv` and `diagnostics.json` breaks down
end-to-end `wallSeconds`, from SQL submission through result consumption and
hashing. Validation and plan capture happen outside this interval.

| Field | What it measures |
|---|---|
| `planningSeconds` | Time Spark records for parsing, analysis, optimization and physical planning. Overlapping tracker intervals count once. Time inside the task span goes to that span. |
| `taskSpanSeconds` | Elapsed time from first task launch to last task completion on the driver, including gaps between stages. Parallel tasks overlap. Use `executorCpuNs` separately to assess CPU work. |
| `otherSeconds` | Remaining wall time, which can include driver setup, scheduling before the first task, untracked planning, JVM/Python calls and result transfer. |

Spark timestamps have millisecond resolution. These three fields add up per
execution when available. Their independent medians can come from different
runs. Missing evidence leaves the affected fields blank. `sqlCreationSeconds`
times the call that creates the DataFrame and overlaps planning. Keep it
separate from the sum. Adaptive sampling leaves Spark SQL adaptive query
execution (AQE) unchanged.

## Compare Apache DataFusion Comet locally

Use the prepared directory from the OSS run. This experimental SELECT profile
uses Comet 1.2.0 for Spark 4.1.4 and Iceberg 1.12.0. It is separate from the
[compaction profile](engines.md). First run the selected queries against the
small fixture to check compatibility. The launcher checks the Comet JAR against
a pinned SHA-512 digest.

```bash
python3 scripts/benchmarks/local-analytics.py --size s --phase queries --output build/analytics/s \
  --engine comet --suite full --vectorized --repetitions 2
```

Both S jobs have eight local CPU slots and an 18 GiB container limit. Comet
uses a 6 GiB JVM heap and 8 GiB of Spark off-heap memory. OSS uses a 14 GiB
heap. Both leave 4 GiB for other memory use. The [earlier S run](analytics-observations.md)
used an 8 GiB heap and 6 GiB off-heap for Comet. Check `plan.json` before
comparing runs. The Comet run uses its shuffle manager and ZSTD for shuffle and native
spill. Calibration, reference queries and temporary layout writes run in a
separate Spark SQL session with Comet disabled. The two sessions share a
Spark context. Spark still handles unsupported operators in measured queries.

Compare case medians and check the sample counts. Check snapshot IDs, literal selections,
logical fingerprints, physical layout sizes and validation outcomes. Rotated
layouts are rebuilt from the same sorted MAP and have new snapshot IDs.
Q29 allows approximate values and Q54 allows any valid subset. Retain the
per-case checks for these two queries when comparing fingerprints.

In `diagnostics.json`, `scans[].nativeScanExecuted` requires a positive Comet
Iceberg output-row, byte or split counter. Check each scan of a join.
`plan.cometOperators` lists the operators and their available runtime metrics.
The runner reads the Spark 4.1 RDD execution used for hashing after timing,
or the collect execution for Q19 and Q54. A native scan does not establish
native execution of every expression. Stream tracing and paired Trino runs
use the OSS launcher.

Check the names of the Q28 and Q34 inputs when interpreting fallback.
Comet 1.2.0 checks for an Iceberg metadata table by name suffix, including
`history`. In a local S run this disabled native scans of the ordinary
`enrichment_history` and `machine_inventory_history` tables. A separate
read-only check of the same files and snapshots under names ending in
`_versions` produced native scans for both. Keep alternate-name measurements
separate from results for the standard schema.

## Five implementation phases

### 1. Generate a dense hour

The [200 GiB profile](../config/workloads/ocsf-analytics-v1.properties) and
[1 TiB profile](../config/workloads/ocsf-analytics-1t.properties) use the same
256 customers and 64 machines per customer. Both use a single Iceberg partition
transform, **`bucket(50, cid)`**. Within each bucket, sort by
**`eventtype, cid, sid, eventtime`** ascending. The hour is a generation
window. Time and class filters can benefit from file statistics. Only the
customer transform contributes partition pruning. The tenant weights span
10× within each bucket, in addition to bucket skew and calibrated machine activity.

The local launcher uses the [smoke overlay](../config/workloads/ocsf-analytics-smoke.properties).
It fixes 640 sessions, 16 customers, 8 machines per customer and two customer
buckets. This produces 10,000 rows in two partitions. Fixed sessions take
precedence over the byte target. Both large profiles are generator inputs for
later scale testing.

Each block of 64 sessions yields 1,000 rows. The last partial block of a
byte-targeted generation may have a different mix.

| Class | Rows per block | Class | Rows per block |
|---|---:|---|---:|
| File | 250 | Authentication | 40 |
| Network | 180 | Windows registry value | 30 |
| Module | 150 | Script | 15 |
| HTTP | 120 | Email | 10 |
| Process | 80 | Detection finding | 8 |
| DNS | 60 | Scheduled job | 5 |
| API | 50 | Vulnerability finding | 2 |

The class weights and correlations are synthetic. The inherited public profile
supplies process details and the 5% PowerShell stress setting. There are 64
launches and 16 exits per block. Forty sessions contain a linked DNS, network
and HTTP sequence. Eight connect without a lookup, eight look up a name without
connecting and eight do neither. Linked events are spaced 1–2,000 ms apart.
An explicit process exit is 59,999 ms after launch. This keeps both fast and
delayed contacts in the data. Findings reference the originating launch. Repeated domains, varying
ports and heavy-tailed sizes exercise groupings and filters. HTTP headers include
absent values, empty arrays and arrays up to 128 elements.

Machines with a `sid` beginning with `0` report only before minute 30. Those
beginning with `1` report only from minute 30. Other machines can report
throughout the hour. The generator reserves the final minute of each reporting
interval for the rest of the session. This keeps both unmatched populations
for Q60 and Q61 as activity grows.

Q11 uses inert synthetic command text. Starting at session zero, every 65,536th
launch gets a matching 120-character argument. Starting at session one, every
4,096th gets a 119-character near miss. These override the usual executable
selection and propagate to the associated events. No command is executed.

### 2. Freeze promoted fields

The [schema list](../dataset-generator/src/main/resources/ocsf/analytics-v1.fields)
selects an ordered set of 200 scalar paths from the pinned OCSF catalog. Five
identity and time columns precede them. Class, PID, command, file, endpoint,
traffic and latency fields are available as scalars. The HTTP domain, URL,
client, categories and headers stay in the source attribute MAP so every
representation can read the same values. Changing the schema or generator
contract invalidates reuse. The original calibrated workload keeps its own
ranking and event distribution.

### 3. Materialize four representations

Generate MAP once, then derive three tables from that snapshot. Keep the
small-file `benchmark_input` for each. Preparation rewrites every event table
using Iceberg's sort strategy and checks adjacent rows within each file by
physical position. It compares all four sorted all-column fingerprints,
including reconstructed payloads, to the original MAP before tagging the sorted
snapshots. At larger scales a bucket can span several independent rewrite
groups, so file ranges may overlap.

| Layout | HTTP fields and remaining payload | Iceberg format |
|---|---|---|
| MAP | Dotted string keys, JSON text for arrays and objects | v2 |
| NESTED | Typed HTTP struct with scalar leaves, categories and an array of header structs, plus residual MAP | v2 |
| VARIANT | Typed VARIANT object with literal dotted keys, no explicit shredding | v3 |
| MIXED | Typed domain, categories and headers, MAP client, VARIANT URL and metadata extensions | v3 |

### 4. Add independent join inputs

| Table | Grain and use |
|---|---|
| `machine_inventory` | One row per customer and machine, including idle machines. Department, criticality and region drive joins and filters. |
| `machine_inventory_history` | Two half-hour validity intervals per machine. The upper endpoint is exclusive. |
| `event_enrichment` | One risk score and classification for about 80% of event IDs. A common classification creates a hot key. |
| `enrichment_history` | One or two ordered versions per enriched event for latest-row selection. |
| `events_flat` | The 205 scalar columns bucketed by event ID like enrichment. Compare Q32 with Q25. |
| `http_domains` | Distinct domains for a join after expanding HTTP headers. |

### 5. Exercise the query suite

The launcher combines [Q01–Q15](../sql/select/queries.json) with
[Q16–Q63](../sql/select/analytics-v1.json) and loads
[Q64–Q88](../sql/select/analytics-extended.json) on request. The original queries run on MAP.
Q06 and Q13 use two observed HTTP keys. The inherited template names
`shredded` and `residual` have no physical significance here.

| IDs | Coverage |
|---|---|
| Q01–Q15 | Minute rollups, top N, exact distinct, process correlations, lag, attribute lookup and expansion, regex, selective reads and an absent ID |
| Q16–Q18 | Count and numeric scan, four point-lookup predicates, projections of 2, 20, 200 and all columns |
| Q19–Q22 | Ordered latest events, multiple distinct counts, rolling 100-row and five-minute windows, and filename suffix filtering |
| Q23–Q28 | Full inventory, selective inventory, event ID join, hot classification, unmatched machines and latest enrichment version |
| Q29–Q34 | Approximate cardinality and percentile, grouping sets, three-way join, aligned buckets, semi-join and temporal join |
| Q35–Q44 | All four layouts for leaf reads, predicates, array membership, higher-order functions, explosion, mixed fields, dictionary join and URL ranking |
| Q45–Q48 | Conditional byte sums, complete ordered output, overlapping union with deduplication and a correlated scalar subquery |
| Q49–Q53 | Parquet page skipping for sorted filters, MAP reads, an unsorted control and disjoint machine IDs |
| Q54 | Sparse event ID suffixes across customers and unordered `LIMIT 100` |
| Q55 | Literal HTTP domain lists of 10, 1,000 and 10,000 entries on MAP and NESTED |
| Q56 | Reuse of a common table expression (CTE), branch-specific filtering, repeated subqueries and a partition-wide window |
| Q57 | Equivalent Boolean predicates with overlapping and null inputs |
| Q58–Q59 | Window ordering, ranking ties, repartitioning and cumulative sums under skew |
| Q60–Q61 | Full outer reconciliation and distinct or duplicate-preserving intersection and difference |
| Q62 | A machine risk report with 28 thresholds written as a score or 224 explicit Boolean combinations |
| Q63 | The same 32 customer and event class groups from one query or 8 and 32 disjoint branches |

## Checking selectivity after generation

Use the following evidence before comparing runtimes on a new profile.
Generation checks are in `prepared.json` under `distribution`. Calibration and
footer inspection run outside query timing.

| Query | Evidence and selection rule |
|---|---|
| Q11 | `powershell-hunt-selection.json` records eligible launches and expected and actual hits. Require one hit per started block of 65,536 sessions. The cap is 0.1% of eligible launches with a minimum allowance of one row for the tiny fixture. |
| Q14 | `correlation` counts Q04 identities, those with DNS, those ordered within the five-minute launch window, rapid contacts and DNS-only identities. The analytics runner adds a first-contact delay of 0–1,000 ms after the first lookup. The standalone 15-query registry retains its original five-minute test. |
| Q17 | Order active customers by event count then `cid`. Take zero-based positions floor(N/4), floor(N/2) and floor(3N/4). For each, take the smallest UUID at or above the prefix `4`, `8` or `b`, respectively, and below `d`. Reuse it for all four stages. `point-selection.json` reports the targets, ranks and eligible files and row groups using customer partitions and Parquet bounds. Missing statistics leave candidates eligible. Compare with observed reads separately. |
| Q22 | Group by alphanumeric path extension and lowercase filename. Consider observed thresholds of at least two hits that reject some names. Prefer thresholds keeping at least 1,000 names, then the suffix with the most names before filtering, then the threshold closest to keeping 60%. Break ties by suffix and threshold. `filename-selection.json` records the counts. Inputs above 50,000 rows must meet the 1,000-name floor. |
| Q31 | `httpJoins` reports HTTP rows for each join independently and together. Inventory must be more selective. Q24, Q31 and Q33 share the region with the most events on critical machines, breaking ties by region name. |
| Q60 and Q61 | `halfHour` records the three machine populations and both duplicate-preserving cardinalities. Preparation requires all three populations and extra copies for both `ALL` cases. |

## Early stopping and domain watchlists

Use the prepared local fixture to compare the two limit plans and both
watchlist representations.

```bash
python3 scripts/benchmarks/local-analytics.py --output build/analytics/reuse --phase queries \
  --query-ids Q19,Q54,Q55 --trace-reads --repetitions 2
```

Q19 requires the latest 100 events for one customer. Q54 can finish after
finding any 100 events with IDs ending in `0000` or `0001` across all customers.
Inspect the physical plans, `localFiles` and `localBytes`. A limit on output
alone does not establish that the reader stopped early. All Q19 and Q54 cases
use a terminal Spark collect and hash the bounded result in Python inside
the timer. The reference checks those exact rows outside the timer. Q54
requires exactly `min(100, eligible rows)` distinct qualifying events. Its fingerprint may differ across executions.

Q55 selects ten observed HTTP domains in a deterministic hash order and
adds distinct domains verified absent from the pinned HTTP input. It interleaves
hits and misses and uses the same literal list in both layouts. The six cases
must produce the same event IDs. `domain-list-selection.json` records the
matching domains and row counts. Use `diagnostics.csv` to compare `listSize`,
`sqlBytes`, `sqlCreationSeconds`, executor CPU and stream bytes. The creation
interval covers the call to `spark.sql`, including Python-to-JVM overhead.
It is part of wall time and can exclude deferred planning. Look for `IN` or
`INSET` in the filter and inspect the scan separately for pushed predicates.

## CTE reuse and materialization

[Q56](query-catalog.md#q56-cte-reuse-and-materialization) finds machines
whose network bytes exceed their customer's mean per network-active machine.
Run all four forms on the same prepared snapshot with the following command.

```bash
python3 scripts/benchmarks/local-analytics.py --output build/analytics/reuse --phase queries \
  --query-ids Q56 --trace-reads --repetitions 2
```

| Case | What to compare |
|---|---|
| `base` | Read the machine totals CTE twice, once for the candidates and once to calculate each customer mean. Look for duplicate scans and aggregations. |
| `filtered` | Restrict candidates to one customer. Exclude its busiest machine only from the mean. Inspect which predicates reach each scan. |
| `subqueries` | Repeat the machine aggregation as two derived tables. Compare results and work with `base`. |
| `window` | Compute the customer sum and count over all machine totals in a single partition-wide window. Check whether eliminating the join saves a scan. |

The output includes each qualifying machine's bytes, the comparison group's
total and its machine count. SQL compares by cross multiplication and the
Python reference uses exact fractions. Ties are excluded. A customer with no
eligible peers has no comparison group. The base, repeated subqueries and
window must produce identical fingerprints. The filtered case has its own reference.

Use the two branches of each join plan in `*.plan.txt` to locate the shared work. In
`diagnostics.csv`, `totalScans` includes the `subqueryScans` inside runtime
filters. Compare `aggregateNodes`, `reusedExchanges`, `reusedSubqueries` and
`cacheScans` with the traced stream bytes, CPU, shuffle and spill. A broadcast
reused by a pruning filter and a join can coexist with two evaluations of the
machine aggregation. The runner leaves materialization to the optimizer and
does not measure temporary CTE storage bytes directly.

## Window functions

Use the existing pinned warehouse for the six IDs in the window suite.

```bash
python3 scripts/benchmarks/local-analytics.py --output build/analytics/reuse --phase queries \
  --suite windows --trace-reads --repetitions 2
```

Q05 compares observed minutes with `lag`. Q28 selects the latest version per
event with `row_number`. Q56 uses a customer window without `ORDER BY` and
includes the three join cases for comparison. The other cases isolate the
following decisions.

- **Q21** compares 100 rows ordered by time and event ID with a five-minute
  `RANGE` ordered by time alone. The time frame includes the lower boundary
  and every event at the current timestamp. Compare peaks independently.
- **Q58** uses `lag` and `lead` in the same order, then replaces `lead` with
  reverse-order `lag`. The two outputs must agree. Changing the second
  partition to destination IP tests redistribution. A separate ranking case
  keeps severity ties so `rank` and `dense_rank` can diverge.
- **Q59** computes a running sum of network bytes by port, then by IP and
  port. Inspect `windowPartitions` and `largestWindowRows` alongside shuffle
  bytes, spill and task memory. These are logical groups on the pinned input.
  A task may handle multiple groups.

Compare `windowNodes`, `sortNodes` and `shuffleExchanges` in `diagnostics.csv`
with the keys on the saved operators. Use the same input and projection when
attributing a difference to sort reuse.

## Boolean predicates and set operations

```bash
python3 scripts/benchmarks/local-analytics.py --output build/analytics/reuse --phase queries \
  --query-ids Q57,Q60,Q61 --trace-reads --repetitions 2
```

Q57 uses `OR`, a negated conjunction and disjoint `UNION ALL` branches.
All three must return the same event IDs with the same multiplicities.
The second branch uses `IS NOT TRUE` to preserve high-severity events with
a missing port and exclude matches already emitted by the first branch.

Q60 and Q61 split the hour at minute 30. A record exactly at the boundary
belongs to the second half. For each customer and machine, let A and B be
the number of events in the first and second halves. The reference checks
the full outer join and the set operators against those two counts.

| Operation | Expected output for a machine |
|---|---|
| `FULL OUTER JOIN` | One row if either count is positive, with SQL null for an absent side |
| `INTERSECT` | One row if A and B are both positive |
| `INTERSECT ALL` | The smaller of A and B copies |
| `EXCEPT` | One row if A is positive and B is zero |
| `EXCEPT ALL` | The positive excess of A over B, or zero copies |

## Large SQL and many-branch unions

Use a prepared fixture to run the five new MAP cases. Substitute your
prepared directory for `build/analytics/reuse`.

```bash
python3 scripts/benchmarks/local-analytics.py --phase queries --output build/analytics/reuse \
  --query-ids Q62,Q63 --vectorized --warmups 1 --repetitions 2
```

Use `--suite planning` in place of `--query-ids Q62,Q63` to include Q55's six
watchlist cases. All three share the [sampling and timing policy](#adaptive-repetitions-and-timing).
For S, add `--size s` and use the prepared S directory. Both new queries
work with existing revision 2 snapshots.

- [Q62](query-catalog.md#q62-expanded-risk-policies) compares a compact
  score with the same report written as a 50 KB expression tree. Check
  `policyThresholds`, `sqlBytes`, planning time, task span and the saved
  physical plans. The Python reference scores each active machine once.
- [Q63](query-catalog.md#q63-many-branch-union-all) compares 1, 8 and 32
  branches. The runner ranks customers with all four classes by combined
  event count, breaking ties by customer ID, then selects eight ranks
  spanning the range. Check `union_customers` in `parameters.json` before
  comparing runs. Compare `branchCount`, `unionNodes`, `totalScans`, input
  bytes and task counts. The Python reference groups the events once.

At scale, the two checks use the compact report and the single grouped scan
over the pre-sort MAP snapshot as controls. Q63 requires exactly 32 output
groups. Calibration, SQL generation and control queries run outside timing.

**Local Comet observation.** An initial Q62 prototype with 64 thresholds
exhausted the 5 GiB heap on the 10,000-event fixture. Spark reported a
540.4 MiB task binary. The standard case uses 28 thresholds, fully qualified
signal names and 224 explicit conditions. The 52,401-byte statement passed
two measured runs with the same Comet 1.2.0 settings. Spark still reported
a 272 MiB task binary. Check the driver log for large task warnings when
comparing engines or increasing concurrency.

## Parquet page indexes

Run the five [page queries](../sql/select/analytics-v1.json) in Spark and compare
Trino with Parquet column indexes disabled and enabled on the **same sorted MAP
snapshot**. Start with a new output directory. Earlier smoke files can have a
single page per column in each row group.

```bash
python3 scripts/benchmarks/local-analytics.py --output build/analytics/pages \
  --query-ids Q49,Q50,Q51,Q52,Q53 --trino-page-index --repetitions 2
```

Add `--phase queries` to reuse this prepared warehouse. Omit `--query-ids`
to run all 129 Spark cases before the five Trino comparisons. The standard
Spark run includes the five queries and file checks. The extra Trino step
requires `--trino-page-index`.

| Query | Filter and output | What to compare |
|---|---|---|
| Q49 | File activity for the busiest eligible customer and machine pair, count and severity sum | Pages skipped within row groups surviving file and partition pruning |
| Q50 | Q49 plus a half-open interval covering the middle 5% of distinct machine timestamps | Extra pruning from the last sort key, if any |
| Q51 | Q50 predicate, emitting event ID and the full MAP as canonical JSON | Bytes read for a wide payload with identical selectivity |
| Q52 | Central range of unsorted event IDs matching Q50's row count, count and severity sum | Control for skipping. It scans a broader set of files, so compare on and off within Q52 |
| Q53 | File activity for the first and last active machine IDs in the same customer, using `IN` | Skipping between two disjoint keys |

The smoke overlay sets `write.parquet.page-row-limit=100` on the four sorted
event layouts. The 200 GiB and 1 TiB profiles retain their existing settings.
Before timing, Spark records the selected literals and match counts in
`page-index-selection.json`. It reads both Parquet column and offset indexes
for all five filter columns and records page counts by file and row group in
`page-index-pages.json`. The check requires a row group with multiple indexed
pages per filter column. The Python reference validates all five results,
including the actual MAP values for Q51.

The launcher starts the [pinned Trino image](../config/engines/trino.json)
with one node, three CPUs, 4 GiB memory and a 2 GiB heap. A read-only local
Iceberg REST endpoint serves the pinned table. Both containers share an isolated
loopback network and mount the warehouse read-only. Each pair uses identical SQL
and verifies `bench.parquet_use_column_index` via `SHOW SESSION`. The first
repetition runs off then on. The next reverses that order. Each query gets
one pair per measured Spark MAP repetition for that case.

Inspect `run-*/trino-page-index/status.json` and `summary.json` along with the
Spark status. Each pair includes the Spark fingerprint, Trino fingerprints,
execution time, wall time, CPU, physical input bytes and positions, and
`ParquetColumnIndexRowsFiltered`. A missing counter is recorded as `null`.
Q49, Q50, Q51 and Q53 require a positive counter equal to the drop in physical
input positions. Q52 requires unchanged positions and no reported skipping.
Both settings must match Spark. Hashing is timed and the local OS cache is
uncontrolled. Index metadata can increase input bytes even when fewer rows are
read. Use the results to verify pruning and correctness. Distributed throughput
requires a separate measurement.

## How to read the results

- `prepared.json` describes the retained tables, including schemas, snapshot
  IDs, sizes, logical fingerprints and distributions. Expect ten tables on
  the default smoke fixture and seven when rotating layouts. For the other
  three, inspect each run's `layout-*.json`. Check occupied partitions, customers, active machines, class
  counts, header lengths and linked findings before drawing conclusions.
- Under each run, inspect `status.json`, `summary.json`, `query-validation.json`,
  rendered SQL, plans, calibrated parameters, per-case output and
  `executions.jsonl`. Check the status as well as the number of validated cases.
  Two fixed repetitions of the full suite produce 258 Spark query executions.
  See [adaptive repetitions and timing](#adaptive-repetitions-and-timing)
  for case medians and the planning and task breakdown.
  `suite-selection.json` records the selection. `diagnostics.csv` gives one row
  per execution. `diagnostics.json` includes the scan schemas and task counters.
- On the smoke fixture a bounded Python calculation reads the pinned MAP and join inputs and checks
  the result counts and two sums of SHA-256 halves for deterministic cases.
  Q54 checks the size, IDs and values of the returned subset. The reference shares the canonical
  opaque attribute digest with Spark. These fingerprints are probabilistic.
  Ordered queries also compare complete ordered rows outside timing. Q29 allows
  10% count error (at least one machine) and a p95 rank within two percentage
  points including ties. Q11 must return the generated positive examples.
  Positive and negative regex fixtures run separately. Q15 must be empty.
- Timings cover SQL execution through full result consumption and hashing.
  Calibration, reference checks and plan capture run separately. The local
  launcher uses ZSTD, disables vectorized Iceberg reads by default and disables adaptive execution,
  and preserves Iceberg data grouping. Inspect join operators and event-ID
  exchanges in the validation report. Other exchanges may still occur.
- Use these results for correctness and plan diagnostics. The smoke sort target
  is 8 MiB. Cold-cache and multi-node comparisons require separate runs. The
  Python reference collects inputs on the driver and rejects fixtures over
  50,000 rows. The [S](#run-the-s-profile) and [M](#run-the-m-profile)
  profiles use distributed controls.
  See the [roadmap](benchmark-roadmap.md) for additional comparisons.

The dated results below use the original generator. See the [revision 2
checks](analytics-observations.md#what-changed-when-we-regenerated-the-fixture)
for the current input.

## Page index validation, 13 December 2026

Spark 4.1.4 with Iceberg 1.12.0 validated all 180 executions across two
repetitions. The original 170 fingerprints matched the previous run with
default page sizing. The 10,000-event smoke run produced four sorted MAP files
with one row group each. Each filter column had 24 or 27 indexed pages per
group. Trino 484
matched the Spark 4.1.4 reference in both orders of all five comparisons.
The physical input counts below were identical across the two repetitions.

| Query | Matching events | Input positions off → on | Rows skipped | Input bytes off → on |
|---|---:|---:|---:|---:|
| Q49 machine | 267 | 5,046 → 770 | 4,276 | 378,566 → 396,657 |
| Q50 time range | 13 | 5,046 → 770 | 4,276 | 402,078 → 415,464 |
| Q51 time range with MAP | 13 | 5,046 → 770 | 4,276 | 6,543,821 → 2,982,100 |
| Q52 unsorted control | 13 | 10,000 → 10,000 | 0 | 1,007,577 → 1,038,279 |
| Q53 two machines | 260 | 5,046 → 700 | 4,346 | 378,566 → 396,585 |

Q50 narrowed the result from 267 events to 13 without further reducing the
input positions compared with Q49. The wide Q51 read about 54% fewer bytes.
The four narrow queries read slightly more bytes with indexing enabled.
Q52's zero comes from unchanged input positions. Trino omitted the counter
for that query and for all index-off scans.

## Local validation record, 12 December 2026

Spark 4.1.4 with Iceberg 1.12.0 completed all **170 executions** on the
10,000-event smoke profile. The 85 case fingerprints agreed across two
repetitions. A second generation produced the same logical event fingerprints
across MAP, NESTED, VARIANT and MIXED.

| Check | Observed |
|---|---|
| Event distribution | 14 classes, 10,000 unique IDs, 16 customers, 84 active machines out of 128 |
| Two occupied MAP partitions | 2,327 and 7,673 rows |
| Sorted files | Four per event representation, zero out-of-order adjacent pairs across all 16 files |
| HTTP header arrays | 219 absent, 119 empty, maximum length 128 across 1,200 requests |
| Relations | All events resolved to inventory, all 100 findings linked to launches, 8,010 enrichment keys, 12,048 versions |
| Q11 and Q15 | Both empty, with the separate positive regex fixtures passing |
| Q23 | Broadcast hash join on inventory in this earlier hinted run |
| Q25 and Q32 | Identical 665 output groups. Both earlier hinted plans used sort-merge joins. Q25 had two event-ID exchanges, Q32 had zero. Both had an exchange for the final aggregation. |
| Q29 | 84 estimated and actual machines, estimated p95 of 394 events per active machine |

All 170 query fingerprints matched the previous smoke run using hour,
customer and class transforms. A separate local preparation used the 200 GiB
profile's fleet, 50 buckets and 512 MiB sort target, capped at 640 sessions.
It populated all 50 customer buckets with 198 active customers out of 256.
All four event tables passed the row-order check across 200 files. This small
probe checks physical layout only. Full-scale file sizes remain unverified.

## Choosing 50 customer buckets

The generator assigns five customers to each of 44 buckets and six to each
of the remaining six. Configured bucket weights increase linearly from 1 to 3.
Assuming similar compressed bytes per session, the lightest and busiest buckets
should be about half and 1.5 times the average. These are sizing estimates.

| Customer buckets | Customers per bucket | 200 GiB average (range) | 1 TiB average (range) |
|---:|---:|---:|---:|
| 16 | 16 | 12.5 GiB (6.25–18.75) | 64 GiB (32–96) |
| **50** | **5–6** | **4 GiB (2–6)** | **20.48 GiB (10.24–30.72)** |

With a 512 MiB compacted file target, even a light bucket at 200 GiB has room
for approximately four files. The expected 2–6 GiB per bucket fits within the
10 GiB rewrite group limit. At 1 TiB expect multiple groups per bucket. Check
actual bytes, group counts and file pruning at scale. The bucket count is
independent of Spark task count. Changing it also changes generated customer
UUIDs and their weights, so a controlled physical comparison should repartition
the same tagged rows.

### Why remove event-type buckets?

The class names matter as much as the bucket count. Applying Iceberg 1.12.0
`BucketUtil.hash` to the 14 stored event type strings and summing the fixed
class weights gives the following split. This calculation uses the positive
31 bits of the hash modulo the bucket count, as in the generator. It describes
**row shares** for a complete block.

| Event type buckets | Occupied | Smallest share | Largest share | Occupied partitions with 16 customer buckets in one hour |
|---:|---:|---:|---:|---:|
| 16 | 8 | 0.2% | 27.5% | 128 |
| 8 | 8 | 0.2% | 27.5% | 128 |
| 4 | 4 | 8.2% | 49.0% | 64 |

With 16 or 8 class buckets, `vulnerability_finding` occupies a bucket alone.
The lightest customer bucket has an expected share of 1/32 under the configured
weights. At 200 GiB, assuming equal compressed bytes per row and independent
customer and class weights, their intersection would contain about **13 MiB**.
Four class buckets would bring the smallest expected intersection to about
**525 MiB**, with the busiest partition holding about **9.2 GiB**. Actual
compressed row sizes vary by class.

Sorting by event type first keeps related records together while allowing
rare classes to share files with other classes in the same customer bucket.

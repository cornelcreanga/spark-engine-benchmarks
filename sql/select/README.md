# SELECT workloads

See the [Q01–Q63 catalog](../../docs/query-catalog.md) for SQL templates,
the purpose of each query, diagnostic variants and result checks.

[View all ten analytics CREATE TABLE statements](../schema/analytics-v1.sql).

The [local analytics suite](../../docs/local-analytics.md) combines the original
15 workloads below with [analytics-v1.json](analytics-v1.json) for Q16–Q63.
The new registry adds scans, point lookups, windows, independent joins, complex
types, a full sort, set operations, a correlated subquery,
[large SQL and many-branch unions](../../docs/local-analytics.md#large-sql-and-many-branch-unions),
[CTE reuse](../../docs/local-analytics.md#cte-reuse-and-materialization),
[window functions](../../docs/local-analytics.md#window-functions),
[Boolean predicates and set operations](../../docs/local-analytics.md#boolean-predicates-and-set-operations),
[unordered limits and large domain lists](../../docs/local-analytics.md#early-stopping-and-domain-watchlists) and
[Parquet page index comparisons](../../docs/local-analytics.md#parquet-page-indexes).
The Minikube and GKE MAP-only adapters still use the original registry.

The [local suite selector](../../docs/local-analytics.md#choose-a-suite)
keeps the query IDs stable. [Reader diagnostics](../../docs/reader-diagnostics.md)
add parameterized cases under those IDs. Each run saves its rendered SQL.

`queries.json` is the executable registry of **15 feature-focused workloads**.
Every entry records `description`, `feature` and `featureDescription`; runners save
this registry as `query-suite.json` and include descriptions in `summary.json`.
The runners render executable `Qxx-map.sql` / `Qxx-variant.sql` using real data.

| ID | Query | Primary feature |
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

Q06 checks two attribute keys with independent result counts in one scan. In MAP/VARIANT tests, the primary key must be physically
shredded in every relevant file, while the secondary key must remain residual.
In MAP-only tests, both are ordinary MAP lookups. Its timing covers both lookups
together, so it cannot isolate the cost of shredding. Literal dotted keys use
quoted paths such as `$['metadata.extensions']`.

Q09/Q10 use the same observed `(activity_id, severity_id)` pair, targeting roughly
0.5% selectivity without filtering on partition/sort keys. An untimed narrow-column
aggregation selects it and records actual selectivity in `late-filter-selection.json`.
File/page pruning may still occur; this SQL shape alone is not proof of late
filtering or late materialization. Q09 returns a count without attributes. Q10
consumes every surviving attribute payload; it is never replaced with `count()`.
MAP key-order canonicalization / MAP-VARIANT semantic normalization and the common
fingerprint sink are included in Q10 timing, as in Q07.

Comet documents `spark.comet.parquet.rowFilterPushdown.enabled=true` for native
Parquet decode-time filtering and late materialization; it is disabled by default.
The native Iceberg reader is a separate path. Do not assume that this Parquet flag
controls Iceberg scans or that a native scan marker proves deferred MAP decoding.
Inspect executed predicates, projected columns, row counts, pruning/scan metrics
and reader/version support. A controlled enabled/disabled experiment is needed to
attribute a speedup to the optimization. These query changes do not change engine
flags or start clusters.
See [Comet scan tuning](https://datafusion.apache.org/comet/user-guide/latest/tuning/scans.html)
and [Iceberg support](https://datafusion.apache.org/comet/user-guide/1.2/iceberg.html).

## Zero-match payload materialization

**Q15** projects the same complete payload as Q10 but searches for an event ID
verified absent from the retained input. Its equality predicate can be pushed
into the native Iceberg reader. It is not `WHERE false`, `LIMIT 0`, a contradictory
predicate, or a deliberately out-of-range value, which could eliminate the scan
before it exercises payload deferral.

Untimed calibration counts several deterministic UUID probes using only the
`eventid` column. It selects a zero-count probe for which at least one data file
survives conservative event-ID min/max bounds; missing bounds count as unknown
rather than proof of exclusion. It uses Iceberg's actual field ID and records the
probe, snapshot, candidate file count and unknown-bound count in
`zero-match-selection.json`. Calibration fails if it cannot find a suitable probe;
it never silently assumes an ID is absent. Reference engines reuse the exact SQL
and selection. Every execution must produce an empty fingerprint and no samples.

For example, after verifying the probe against a specific snapshot, the MAP SQL is:

```sql
SELECT eventid,
       to_json(map_from_entries(array_sort(map_entries(attributes)))) AS attributes
FROM bench.events.YOUR_TABLE VERSION AS OF YOUR_SNAPSHOT
WHERE eventid = '80000000-0000-4000-8000-000000000000';
```

A reader that applies the filter before materializing the payload should read
little or no MAP value data. It still needs filter-column data and metadata;
prefetch/coalescing can add reads. File-bound overlap does not prevent row-group,
page, Bloom-filter or dictionary pruning from finding no matches, so low bytes
alone do not prove late materialization. Record selected files, actual input
bytes, scan output rows and any available page/decode counters. A zero result
with a large MAP read remains a useful negative finding. Do not equate this
event-ID point-lookup workload with Q10's activity/severity predicate or subtract
Q09 bytes to derive Q15's payload bytes.

The event-log audit accepts observed native bytes/splits as execution evidence
when output rows are zero. If all runtime counters are absent/zero because the
scan was eliminated before execution, a native plan marker alone establishes
neither reader execution nor fallback.

The suite now has 15 queries. Prior 14-query references remain historical results
and are rejected for a new full comparison; create a fresh OSS reference against
the retained snapshot. Dataset regeneration is not required.

Q08 evaluates all 25 rules in `regex-rules.json` as independent conditional
aggregates. Positive/negative inert fixtures are checked outside timing. Rules
are benchmark workloads, not a production detection catalogue; commands are never
executed. The command expression prefers process command line, then actor process.

## Anti-join, attribute expansion and multiway join

- **Q12:** `NOT EXISTS` returns each process launch for which no network row has
  the same customer, machine and PID in `[launch, launch + 5 minutes)`. A network
  event before launch or exactly five minutes later does not match. NULL join keys
  use ordinary SQL equality and therefore remain unmatched; this means no matching
  correlation, not proof that the process made no connections.
- **Q13:** MAP uses lateral `explode(e.attributes)` and VARIANT uses lateral
  `variant_explode(e.attributes)`. Both count occurrences of the same two real keys
  in the selected event scopes. Dotted keys are literal names; NULL-valued entries
  still count as present. Empty/NULL containers produce no entries. Values and the
  VARIANT position column are not compared. Filtering keys after expansion bounds
  aggregate output, but expansion can still be expensive on large attribute maps.
- **Q14:** first aggregate launch, DNS and network streams to one row per
  `(cid, sid, pid)`, then join all three. Keep identities whose earliest DNS and
  network timestamps both fall in `[earliest launch, earliest launch + 5 minutes)`.
  The event counts cover each identity's whole input stream; they are not counts
  restricted to the five-minute window. This is a bounded-cardinality benchmark,
  not complete PID-lifetime attribution: PID reuse within the input hour is not
  resolved, and an earlier DNS/network event can exclude an identity with later
  matching events. Inspect actual broadcast/shuffle choices and native coverage.

The local Spark fixture task `./gradlew :jobs-spark40:verifySelectProposals`
checks these semantics, including no raw-event join multiplication. It is also
included in `scripts/verify --integration` and does not access a cloud/catalog.

## Rare PowerShell hunt and regex contract

Q11 filters **process launch rows** to the generated executable names
`powershell.exe`, `powershell`, `pwsh.exe` or `pwsh`. It then searches for an
`-enc` / `-EncodedCommand` argument containing at least 120 Base64 characters.
It returns matching event IDs, time, customer, machine, executable and command line.
It does not count unrelated processes that merely mention PowerShell, or duplicate
actor commands on network events.

`powershell-hunt-selection.json` records eligible rows and observed hits. More than
0.1% of eligible PowerShell launches matching is treated as an unsuitable non-rare
workload. Zero matches are allowed and explicitly recorded: existing retained
inventory scripts are benign, and this change does not inject suspicious records
or rewrite the dataset. Positive/negative **inert string fixtures** test matching
separately. A rare hit is a benchmark signal, not proof of malicious activity.

All 25 bank rules and the hunt use a restricted RE2/J-compatible ASCII syntax:
explicit case-insensitive letter classes, simple groups/classes/quantifiers, and
no lookaround, backreferences, atomic groups, possessive quantifiers or inline
flags. `[ -~]` intentionally covers printable ASCII, not arbitrary Unicode or
newlines. `verifyRegexRules` compiles every pattern with **RE2/J 1.8** and checks
positive, uppercase-positive and negative fixtures with RE2/J and Java regex.
It runs as part of `scripts/verify`; RE2/J is a test-only dependency.

The benchmark still uses SQL `RLIKE`: OSS Spark uses Java's regex engine, and
Comet may use Rust regex or its JVM compatibility dispatcher. **Compatible syntax
does not switch engines or guarantee non-backtracking execution in Spark.**
Use actual plans/reader-version evidence before claiming native regex execution.
See [RE2/J](https://github.com/google/re2j) and
[Comet regex compatibility](https://datafusion.apache.org/comet/user-guide/latest/compatibility/regex.html).

The IDs are consecutive, Q01–Q15. A reference must include the exact current
`query-suite.json`, regex catalogues and selection records; mismatches are rejected
before timing. Previous SELECT results were discarded at the user's request.

See the [Minikube guide](../../docs/minikube.md), [GKE guide](../../docs/gke.md)
and [additional experiment proposals](../../docs/select-benchmark-proposals.md).

# SELECT benchmark proposals

The feature-focused SELECT suite is implemented for Minikube MAP/VARIANT smoke
checks and GKE MAP-only OSS/Comet comparisons. Executable SQL, brief workload
and feature descriptions live in [the registry](../sql/select/README.md).
The additional stress experiments below remain proposals.

The [distributed data lake benchmark roadmap](benchmark-roadmap.md) tracks
query coverage gaps, dataset changes and experiments connecting reads to
compaction and CDC. The [local analytics suite](local-analytics.md) extends
the 15 queries below through Q55 on a new one-hour fixture.

## Current query suite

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
promotion depends on the calibration profile; a field can be promoted or remain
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

# SELECT benchmark proposals

An initial OSS-only MAP/VARIANT SELECT suite is implemented in the
[Minikube prototype](minikube.md), with executable templates in
`sql/select/queries.json`. Multi-engine execution, threat-fixture generation and
the broader stress variants below remain proposals. The goal is to compare read
and analytics workloads using the same immutable Iceberg input.

## Proposed query suite

| ID | Workload / question | Main operations |
|---|---|---|
| Q01 | Event counts per customer, event type and minute | Narrow scan, timestamp expressions, aggregation |
| Q02 | Selected event fields for one customer within a ten-minute interval | Partition pruning, predicate pushdown, projection |
| Q03 | Most frequent executable names among process launches per customer | String decoding, aggregation, top-N sort |
| Q04 | Most queried DNS domains and number of distinct machines querying each | String aggregation, exact distinct counts |
| Q05 | Destination IP/port pairs contacted by the most machines | High-cardinality aggregation, shuffle |
| Q06 | A single machine's event timeline | Selective filtering, ordering |
| Q07 | Launched processes that subsequently produced network events | Filtered self-join, process correlation |
| Q08 | Machines with the largest increases in event counts between minutes | Aggregation, window functions |
| Q09 | Search a physically shredded attribute key and its MAP equivalent | Map lookup versus Variant extraction |
| Q10 | Search a residual attribute key and its MAP equivalent | Map lookup versus residual Variant extraction |
| Q11 | All event fields for a customer and time interval | Wide decoding, map materialization |
| Q12 | Command-line threat hunting using one regular expression | String scan, regex evaluation |
| Q13 | Command-line threat hunting using independent regex rules | Multiple regex evaluations per row |

Use actual generated values for query parameters. Include frequent and uncommon
customers, machines and executable names, and record selectivity. The current
dataset covers one hour; time predicates must fall inside that hour.

Q07 must use customer and machine identity along with process identity. Process
launch rows identify the launched process, while related DNS/network rows identify
it through `actor.process`; joining the same field name on both sides would be
incorrect. Bound the time interval and account for process-ID reuse. Aggregate or
deduplicate where necessary to avoid an accidental many-to-many explosion.

Resolve field names against the generated schema before implementing SQL. Column
promotion depends on the calibration profile; a field can be promoted or remain
in `attributes`. The table has synthetic, flattened OCSF-derived fields rather
than nested native OCSF documents. See [the dataset contract](dataset.md).

## Regex-heavy threat hunting

Q12/Q13 scan command lines for suspicious patterns. Detection strings are inert data;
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

Existing input can run the baseline regex queries immediately after implementation,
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

## Suggested implementation order

1. Add a SELECT runner with query parameters, warm-up/repetition controls, bounded
   result consumption and the existing result/metrics format.
2. Implement Q01, Q02, Q03 and Q05 against existing input.
3. Add Q07 and validate process correlation on a small deterministic fixture.
4. Add R1/R2 against existing command lines, then deterministic threat fixtures for
   R3 and the dedicated map/scalar dataset for R4.
5. Extend to window queries, wide reads and layout comparisons after the initial
   suite produces reproducible results.

Start with one smoke dataset to check query semantics and engine coverage before
scheduling a full comparison. This proposal does not authorize infrastructure
creation or a benchmark run.

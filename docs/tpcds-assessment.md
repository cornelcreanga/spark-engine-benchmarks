# Lake analytics and TPC-DS

*Engineering assessment, 20 December 2026*

**For a team choosing how to store and query security events on Iceberg, this
suite can answer more relevant questions than TPC-DS. For a general comparison
of analytical database systems, TPC-DS is the stronger benchmark.**

The most useful decision this suite can inform is whether to change the data
layout, change the engine, or change the SQL. A team can try each option on
the same logical events and see which one reduces the work. The evidence so
far comes mainly from local runs. It cannot establish a general engine ranking.

[50 GiB findings](#what-the-first-50-gib-run-showed) ·
[Scorecard](#subjective-scorecard) · [Priorities](#recommended-next-steps) ·
[Query status](#which-recommended-queries-are-runnable)

## What each benchmark covers

| Area | TPC-DS | Lake analytics |
|---|---|---|
| Data model | Retail facts and dimensions | Security events with MAP, STRUCT, ARRAY and VARIANT payloads |
| Projection width | Primarily relational columns | Narrow scalars through wide event payloads |
| Selective decoding and late materialization | May affect execution | Paired count and payload queries, including an absent match |
| Parquet page indexes | Up to the implementation | Dedicated probes and optional reader diagnostics |
| Native fallback | Outside the standard score | Per-scan evidence where available, with operator coverage still incomplete |
| Physical layout | Implementation choice | Explicit sorting, bucketing and compaction experiments |
| SQL optimizer | Deep subqueries and wide join graphs | Controlled SQL rewrites, fewer complex join graphs |
| Concurrency | Defined throughput tests | Single-query timing today |
| External comparisons | Standard qualification and reporting rules | Project-specific procedures awaiting independent reproduction |

## What the first 50 GiB run showed

The clearest example is the [original Q35–Q44 comparison](analytics-observations.md#comparisons-worth-preserving).
These ten queries read HTTP fields in different representations. Each cell
below sums the per-query medians from two measured executions.

| Engine | MAP | NESTED | MAP time divided by NESTED time |
|---|---:|---:|---:|
| Spark 4.1.4 | 237.54 s | 12.11 s | 19.6× |
| Spark 4.1.4 with Comet 1.2.0 | 95.80 s | 12.22 s | 7.8× |

On MAP, switching from Spark to Comet reduced the total time by a factor
of **2.48**. Keeping Spark and changing the representation reduced it by a
factor of **19.6**. On NESTED the two engines finished within 0.11 seconds
of each other across the ten queries. For this workload, testing a different
schema would be a sensible first step before buying more compute.

The comparison has limits. The [original run](analytics-observations.md#spark-and-comet-on-the-original-s-input)
used one machine, two samples per case, uncontrolled cache state and the
earlier 116-case suite. The temporary layouts could have different file
boundaries. Preparation costs were outside the timer. A decision to migrate
would also need to account for conversion, ingestion and ongoing storage costs.

## Five advantages for lakehouse engineering

| Question | What the suite adds | What the evidence can establish |
|---|---|---|
| Would another layout help more than another engine? | Compare MAP, NESTED, VARIANT and MIXED representations of the same logical events. Q09/Q10 also hold the predicate fixed while changing payload retrieval. | Compare execution time and bytes read. Output handling contributes to elapsed time. |
| Which work actually ran natively? | The [reader diagnostics](reader-diagnostics.md) combine physical plans, scan counters, requested columns, shuffle and spill. | In the original 116 cases, 94 showed native counters on every reported Iceberg scan in both repetitions, 8 had mixed coverage, 13 used only Spark scans and one needed no data scan. Joins and aggregates need their own evidence. |
| Can the optimizer avoid repeated work? | Q56 compares CTE reuse, repeated subqueries and a window. Q62 compares two ways of expressing the same policies. Q63 varies the number of union branches. | Equivalent results let us compare planning time, scans and exchanges. A scan node alone does not tell us how many bytes the engine read. |
| Will the engine handle telemetry searches well? | The [event schema](../sql/schema/analytics-v1.sql) includes a 205-column scalar projection alongside complex payloads. The [catalog](query-catalog.md) includes regex searches, rare and absent events, arrays, nested fields and point lookups. | Q49–Q53 can investigate page skipping. A page read does not prove that the engine decoded every value on it. Production distributions still need validation. |
| When does Iceberg maintenance pay for itself? | The project has compaction and read workloads. The [roadmap](benchmark-roadmap.md#the-first-publishable-comparison) proposes measuring identical rows before compaction, after bin-packing and after sorting. | This is an open experiment. Divide the extra sorting cost by the mean saving per read for a fixed workload mix. If that saving is zero or negative, sorting never breaks even for that mix. Repeat after deletes. |

## Where TPC-DS is stronger

The [TPC-DS specification](https://tpc.org/TPC_Documents_Current_Versions/pdf/TPC-DS_v4.0.0.pdf)
defines data generation, result validation, single-stream and concurrent
query tests, maintenance phases and reporting. Running its SQL files alone
covers only part of that protocol. These are the largest gaps in this project.

| Priority | Gap | What would improve confidence |
|---|---|---|
| Critical | Workload representativeness | Compare field sparsity, key cardinality, skew, correlations, filter selectivity and query frequency with anonymized production summaries. A plausible schema alone is weak evidence. |
| Critical | Cross-engine correctness | The [small Spark and Comet run](analytics-observations.md#large-statements-on-the-revised-fixture) validated 129 cases. The [Minikube timing runner](local-comparison.md) skips verification. Check each engine's results on pinned inputs outside the timer. |
| Critical | Distributed execution and concurrency | Measure remote reads, shuffle, throughput, queueing and tail latency across multiple workers and clients. The original local run showed zero remote shuffle reads and zero Spark task disk spill during queries. |
| High | SQL complexity | Our Q31 joins three inputs. [TPC-DS 64](https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q64.sql) has an 18-input block and reuses its result. Add mixed joins, correlated predicates and ranking over subtotals. |
| High | Scale and memory pressure | The current hour has a bounded fleet. Increasing bytes mostly adds activity per machine. Vary time span, fleet size, distinct keys and memory independently. |
| High | Reproducibility | Publish the input fingerprint, pinned snapshots, SQL, expected answers, engine builds, resource budgets and raw samples. Have a second team reproduce a result. |
| Medium | Numerical coverage | Add fixed-scale decimal arithmetic, sample deviation, guarded ratios and explicit precision checks. |

### Why the overall speedup can mislead

The [original 50 GiB comparison](analytics-observations.md#spark-and-comet-on-the-original-s-input)
reported **1.79×** from total elapsed times and a **1.31×** median per-case
speedup. Q08 and Q15 alone contributed **43.1%** of the time saved. Removing
those two reduced the aggregate speedup to **1.45×**. All three summaries can
be accurate and lead to different purchasing decisions.

Publish results by query family, show the individual cases and disclose how
they are weighted. For an operational decision, weight by observed query
frequency and include failures, setup costs and native fallback.

## Subjective scorecard

These are engineering judgments on a ten-point scale. They express how useful
each benchmark is for the stated purpose, without measuring engine performance.
The ratings for credibility and maturity reflect the evidence available for
this project today. They should be revisited after independent reproduction.

| Dimension | TPC-DS | Lake analytics |
|---|---:|---:|
| Traditional SQL complexity | 9 | 6 |
| Relevance to Iceberg telemetry analytics | 5 | 9 |
| Storage reader evaluation | 4 | 9 |
| Accelerator diagnostics | 3 | 8 |
| Workload diversity | 9 | 7 |
| Methodological maturity | 10 | 5 |
| External credibility | 10 | 2 |

## Recommended next steps

1. Validate synthetic distributions and the query mix against production telemetry.
2. Verify results independently for every engine on the same snapshots.
3. Measure the most informative [TPC-DS-inspired comparisons](tpcds-coverage.md#first-experiments).
4. Reduce memory at fixed concurrency and measure spill, retries and slow tasks.
5. Add multi-day data and a growing fleet as independently controlled profiles.
6. Measure concurrent readers, then add a scheduled writer.
7. Measure the cost of sorting, compaction, updates and deletes against read savings.
8. Publish category results, repeatable inputs and the [measurement contract](../benchmark-requirements.md).

## Which recommended queries are runnable?

The [standard suite](../scripts/benchmarks/analytics_suites.py) retains the
original 63 IDs and 129 cases. The [extended registry](../sql/select/analytics-extended.json)
adds Q64–Q82 with `--suite extended` and Q83–Q87 with `--suite ds-patterns`.
Use `--query-ids` to select individual queries. See the
[run guide](local-analytics.md#opt-in-queries) and [SQL examples and controls](select-benchmark-proposals.md#proposed-analytics-queries).
The [TPC-DS coverage review](tpcds-coverage.md) uses **DS** for external query numbers.

| Local ID | Test | Main question |
|---|---|---|
| Q64 | [Latest ten events per machine](select-benchmark-proposals.md#q64-latest-ten-events-per-machine) | Can the engine reduce each group before the final sort? |
| Q65 | [Top ten destinations per customer with ties](select-benchmark-proposals.md#q65-top-destinations-including-ties) | Are all tied winners retained at the cutoff? |
| Q66 | [Dynamic partition pruning](select-benchmark-proposals.md#q66-dynamic-partition-pruning) | How many customer buckets and files does a selective join skip? |
| Q67 | [Runtime Bloom filter](select-benchmark-proposals.md#q67-runtime-bloom-filter-on-event-ids) | How much probe and shuffle work does the filter avoid? |
| Q68 | [High-cardinality composite grouping](select-benchmark-proposals.md#q68-high-cardinality-composite-groups) | When does exact aggregation spill? |
| Q69 | [DNS-to-network interval join](select-benchmark-proposals.md#q69-raw-dns-and-network-interval-join) | How many candidate pairs are processed for every qualifying pair? |
| Q70 | [Nullable exclusion keys](select-benchmark-proposals.md#q70-nullable-exclusion-keys) | How do nulls and an empty build side affect different exclusion forms? |
| Q71 | [Three-way join with reversed selectivity](select-benchmark-proposals.md#q71-join-order-under-reversed-selectivity) | Does join order adapt to accurate, missing or stale statistics? |
| Q72 | [Sessionization with lag and cumulative sum](select-benchmark-proposals.md#q72-session-boundaries-and-cumulative-numbering) | How many sorts and exchanges do dependent windows require? |
| Q73 | [Large self-join](select-benchmark-proposals.md#q73-large-self-join-with-duplicate-keys) | How do duplicates and skew affect memory and intermediate rows? |
| Q74 | [Several high-cardinality distinct expressions](select-benchmark-proposals.md#q74-several-exact-distinct-expressions) | How does aggregation state grow beyond Q20's event and machine counts? |
| Q75 | [Batch lookup of 10,000–100,000 event IDs](select-benchmark-proposals.md#q75-batch-event-lookup) | How do list size and hit rate affect planning and reads? |
| Q76 | [Per-customer collection aggregation](select-benchmark-proposals.md#q76-per-customer-collection-state) | How does variable-size state behave for the busiest customers? |
| Q77 | [Chained expansion of nested collections](select-benchmark-proposals.md#q77-chained-expansion-of-nested-collections) | How does row multiplication affect native coverage and memory? |
| Q78 | [String processing and JSON extraction](select-benchmark-proposals.md#q78-json-extraction-and-string-processing) | Which operations cause fallback or repeated parsing? |
| Q79 | [Global percentile and exact median](select-benchmark-proposals.md#q79-exact-and-approximate-percentiles) | How much does exact computation cost compared with approximation at the same percentile on the same input? |
| Q80 | [Wide-row deduplication](select-benchmark-proposals.md#q80-wide-row-deduplication) | How much payload passes through the shuffle and sort? |
| Q81 | [Multi-stage security detection](select-benchmark-proposals.md#q81-multi-stage-security-detection) | Where do joins, windows and aggregation interact most expensively? |
| Q82 | [Conditional scalar aggregates inspired by TPC-DS 9](select-benchmark-proposals.md#q82-conditional-scalar-aggregates) | Can the engine share work across 5, 10 or 20 buckets compared with a single conditional aggregate query? |

The five [additional comparisons](select-benchmark-proposals.md#additional-tpc-ds-comparisons)
cover correlated existence (Q83), rollup rankings (Q84), sparse running
totals (Q85), six-way joins (Q86) and decimal ratios with dual ranks (Q87).
The [remaining variants](select-benchmark-proposals.md#variants-of-existing-queries)
are open experiments. The strongest reason to add a case is that it changes
an engineering decision or detects a correctness failure the suite misses.

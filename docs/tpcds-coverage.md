# Which TPC-DS patterns would extend lake analytics?

**Start with conditional scalar subqueries, combined existence tests and ranking
over subtotals.** All three fit the current event tables and have a simple
alternative that should return the same answer. For the next memory experiment,
measure how many rows a mixed join produces and how many groups the rollup
creates before the ranking step.

This review compares SQL structure. It contains no engine measurements. **DS** labels refer to the linked Spark TPC-DS SQL.
**Q** labels refer to our [lake analytics catalog](query-catalog.md).
For example, DS9 and Q09 ask different questions. The table records the original comparison
against Q01–Q63. The [new cases](query-catalog.md#opt-in-query-cases) include Q82 for DS9
and Q83–Q87 for the five additional comparisons. Other suggested variants
remain open experiments.

[First experiments](#first-experiments) · [Further tests](#further-tests) ·
[Method](#method-and-scope) · [DS1–25](#ds1-to-ds25) · [DS26–50](#ds26-to-ds50) ·
[DS51–75](#ds51-to-ds75) · [DS76–99](#ds76-to-ds99)

## First experiments

| Priority | Engine question | What we already cover | Paired test on OCSF events |
|---|---|---|---|
| 1 | Can the engine share work across independent scalar subqueries? [DS9][ds9], [DS28][ds28], [DS88][ds88] | Q48 has a correlated average. Q56 reuses a grouped result. Q63 repeats scans in union branches. | Compare five conditional buckets with one conditional aggregate query. Add independent one-row aggregate branches with and without a dimension join to separate the cost of the SQL forms. |
| 2 | How does the optimizer handle `EXISTS` inside `OR`? [DS10][ds10], [DS35][ds35], [DS69][ds69] | Q12 tests one absence check. Q33 uses a semi join. | Find inventory machines with a launch and either DNS or network activity. Compare two correlated existence checks under `OR` with one over `UNION ALL`. Then test absence of both with its own control. |
| 3 | Can the engine rank subtotals correctly and efficiently? [DS36][ds36], [DS67][ds67], [DS70][ds70], [DS86][ds86] | Q30 has grouping sets and Q58 has ranks. Proposed Q65 filters tied ranks on one level. | Roll up bytes by customer, machine and destination port. Rank siblings at each level, comparing grouping sets with a union of separately grouped levels. Measure the effect of a rank cutoff. |
| 4 | How does memory scale when two event streams have gaps? [DS51][ds51] | Q05 groups before a window. Q59 runs a cumulative sum. Q60 reconciles two grouped inputs. | Aggregate DNS and network counts per machine and minute, compute running totals on each side, full-join observed minutes and carry each total forward. Compare with a tagged union and one aggregation before the windows. |
| 5 | Where does a multi-table join create excess rows? [DS64][ds64], [DS72][ds72], [DS85][ds85] | Q31 joins three inputs. Proposed Q71 changes selectivity and statistics for that shape. | Join HTTP events to inventory, time-valid history, enrichment, enrichment versions and domains. Compare different join orders with the same filters. Add a separate case with optional enrichment and check preservation of unmatched rows. |
| 6 | Which numerical aggregates stay native and return matching answers? [DS17][ds17], [DS18][ds18], [DS39a][ds39a], [DS49][ds49] | Q45 sums integers. Q29 checks estimates. Q58 ranks by one expression per ordering. | Compute per-machine traffic ratios with fixed-scale decimals and latency variability with `STDDEV_SAMP`. Separately rank two metrics with different sort orders, keeping winners of either ranking. Check all cutoff ties. |

### How to make the comparisons diagnostic

- **Repeated work.** For DS9 use five disjoint bands of total traffic bytes, each with a count
  and a choice of average bytes in or out. Fix bounds and thresholds before
  timing so both branches win somewhere. Check empty bands separately. Compare
  the 15 scalar subqueries against a single query with conditional aggregates.
  Add an exact duplicate expression as a reuse control. DS28 combines six
  aggregate results including distinct counts. DS88 combines eight counts over
  joins. Keep these controls separate. Count executed scans, input bytes,
  subquery stages and reused exchanges. SQL references alone cannot tell us
  how many reads ran or whether an unused branch executed.
- **Existence.** Use `(cid, sid)` throughout. Include machines matching both
  branches, one, or neither and several matching events per machine. Shorten
  the interval if every machine qualifies. Check each resulting key exactly
  once. Also try the [DS16][ds16] and [DS94][ds94] pattern of a same-key match
  with a different value plus an exclusion. Check intermediate row counts
  and whether plans use semi, anti or existence joins.
- **Hierarchy.** Partition ranks by grouping level and the applicable parent
  keys. Use the grouping bits to distinguish real null ports from subtotal
  nulls. Compare every subtotal, rank and tied winner. Track rows after
  expansion, shuffle, sorts, spill and the number of rows before the cutoff.
- **Sparse streams.** Start with the union of observed machine-minute pairs.
  In the union control, leave the missing side null until its first event.
  A cumulative maximum carries forward a nondecreasing count. It would be
  wrong for a signed balance. Verify one-sided minutes, gaps and final totals.
  The [DS51a alternative][v51a] uses inequality self-joins. Try that form on
  a bounded fixture first because candidate pairs can grow quadratically.
- **Join order.** The [prepared tables](../sql/schema/analytics-v1.sql) support
  the six-input experiment above. Count versions intentionally and compare
  distinct events separately. Check match counts before timing. A domain
  lookup containing every domain needs a selective predicate to test pruning.
  Inspect planned and observed row counts, actual build sides and exchange
  sizes. Check whether alternative SQL orders really change the plan. Keep
  outer join predicates in the same logical place across equivalent controls.
- **Numerics.** Specify the input precision, rounding and result scale.
  Use an independent high-precision reference, exact checks for the agreed
  decimal result and documented tolerances for floating point. Include a zero
  denominator, a singleton, nulls and close ties. Compare one ranking with
  two independent rankings to see which sorts and conversions are added.

## Further tests

| Pattern | Good next comparison |
|---|---|
| Reuse under branch-specific filters · [DS4][ds4], [DS31][ds31], [DS47][ds47], [DS57][ds57] | Extend Q56 to four or six references to one grouped stream. Compare a self-join across event types and half-hours with a conditional pivot. For adjacent minutes, compare a self-join on unique sequence numbers with `LAG` and `LEAD`. |
| Join keys inside disjunctions · [DS13][ds13], [DS48][ds48], [DS85][ds85] | Extend Q57 with predicates spanning two relations. Compare repeated equality keys inside disjuncts against factored keys. Include overlapping ranges and nulls. Inspect join strategy and row counts. |
| Shared set expressions · [DS14a][ds14a], [DS23a][ds23a], [DS33][ds33], [DS83][ds83] | Extend Q61 and Q63 with a three-stream intersection reused by several branches and a threshold from another aggregate in `HAVING`. Measure repeated work and duplicate elimination. |
| Null rejection · [DS40][ds40], [DS78][ds78], [DS93][ds93] | Test optional enrichment with a right-side filter in `WHERE` and an equivalent inner join. Move the filter to `ON` as a deliberately different result. Check null-extended rows and plan simplification. |
| Aggregation before a dimension join · [DS34][ds34], [DS46][ds46], [DS73][ds73] | Compare grouping before and after the unique inventory join. Prove uniqueness first. A dimension with several versions per key can multiply rows. |
| Wide aggregate state · [DS66][ds66] | Extend Q45 with many time bands and several sums per band. Compare with Q62's predicate-heavy workload. Measure planning, generated code, native coverage, peak state and spill. |
| Wide grouped windows · [DS12][ds12], [DS53][ds53], [DS89][ds89] | Extend Q56's window variant with share of total and deviation from the mean at different grouping widths. Check denominators and missing periods. |
| Existence hidden in duplicate elimination · [DS37][ds37], [DS82][ds82] | Compare a join followed by grouping on only the retained side with a semi join plus the same grouping. Increase right-side duplicates independently of qualifying keys. |

**What to reuse.** Q30 already expresses a rollup through grouping sets.
Q56 includes an equivalent window form, Q58 includes rank and dense rank,
Q60 covers a grouped full join and Q61 covers distinct and multiplicity-preserving
set operations. Add variants for literal, layout and setting changes. Reserve
new IDs for distinct questions. The [roadmap](benchmark-roadmap.md#proposed-queries)
describes related tests for ranking, pruning, runtime filters, aggregation,
time-range joins, nullable exclusion and join order.

**For the 100 GiB profile.** Run each new pair on a small correctness fixture
first, then on the same prepared MAP snapshot. For memory pressure, start with
the rollup and mixed join. Check intermediate cardinalities before assuming a
large source produces a large working set. The one-hour profile keeps the
fleet bounded, so per-machine minute aggregation can reduce the data sharply.
Record peak memory, spill, shuffle and slowest tasks with fixed concurrency.
For each engine also capture planning time, actual execution plans, native
operators and fallback. Validate answers outside the timer. The [Minikube
timing runner](local-comparison.md) skips verification, so use a separate
correctness check. Follow the [benchmark requirements](../benchmark-requirements.md).

## Method and scope

I checked the 99 identifiers in [TPC-DS 4.0.0, Appendix B](https://tpc.org/TPC_Documents_Current_Versions/pdf/TPC-DS_v4.0.0.pdf#page=107)
against [Spark 4.1.4's query list](https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/scala/org/apache/spark/sql/TPCDSBase.scala).
The analysis uses Spark's concrete SQL. The [base set](https://github.com/apache/spark/tree/v4.1.4/sql/core/src/test/resources/tpcds)
is based on v1.4. DS14, DS23, DS24 and DS39 each have two statements, giving
**103 base files**. I included all six base files that Spark's ordinary test
selection skips. I also reviewed the [32 v2.7 files](https://github.com/apache/spark/tree/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0)
including the 14 variant numbers listed in [Appendix C](https://tpc.org/TPC_Documents_Current_Versions/pdf/TPC-DS_v4.0.0.pdf#page=134).
The counts below use only the base files. Spark's separate vendor modifications
are excluded. Versions can change joins, ordering and results. The table maps
SQL features, without claiming conformance to the current TPC benchmark.

I parsed Spark's SQL files with SQLGlot 30.41.0 in Spark mode and compared their structure
with [Q01–Q15](../sql/select/queries.json), [Q16–Q63 and variants](../sql/select/analytics-v1.json)
and the [generated planning cases](../scripts/benchmarks/analytics_planning.py).
The local column points to the nearest existing tests. It does not claim
equivalent SQL, results or physical plans.

| Structural observation | Base files out of 103 |
|---|---:|
| At least five inputs in a single SELECT block, including derived inputs and aliases | 33 |
| At least eight inputs in one block | 7 |
| Scalar subquery in a projection, expression or predicate | 17 |
| Window and grouped aggregation somewhere in the same statement | 15 |
| Explicit ROLLUP | 11 |
| ROLLUP and RANK in the same statement | 4 |
| UNION and grouped aggregation in the same statement | 20 |

Count each file once per row of this table. For join width, take the largest
number of direct inputs to any one SELECT in the file. Count each alias,
derived table and one-row aggregate as one input. For example, DS88 joins
eight one-row results, while DS72 combines eleven inputs that can multiply
fact rows. For scalar subqueries, exclude derived tables, CTE definitions,
membership and existence predicates. The counts overlap and describe SQL
structure. Physical scans, join strategies and memory use need runtime evidence.

### What changes in the alternatives?

- [DS10a][v10a] and [DS35a][v35a] combine branches inside one existence test.
- [DS51a][v51a] uses row numbers and self-joins for running calculations.
- [DS5a][v5a], [DS14a][v14a], [DS18a][v18a], [DS22a][v22a], [DS27a][v27a],
  [DS36a][v36a], [DS67a][v67a], [DS70a][v70a], [DS77a][v77a], [DS80a][v80a]
  and [DS86a][v86a] construct subtotal levels with union branches.
  In particular, Spark's base DS14a and the v2.7 file named DS14a are
  different. Check the actual SQL before pairing versions.
- The other 18 v2.7 files revisit existing numbers. For example, [DS22][v22]
  omits the warehouse equality from the base form, [DS24][v24] changes
  predicates and [DS49][v49] wraps the union before ordering. Calibrate
  equivalent OCSF controls explicitly instead of assuming paired files
  return identical results.

The first link in each row opens the base SQL. The v2.7 column lists files
for that query number, including any alternatives to split statements.

## DS1 to DS25

| Base | v2.7 | Pattern | Closest local queries | What to test or reuse |
|---|---|---|---|---|
| [DS1][ds1] | — | Correlated average over a grouped CTE | [Q48][q48], [Q56][q56] | Compare decorrelation with an explicit second grouping over the same CTE. |
| [DS2][ds2] | — | Union of two streams, weekday sums and a period self-join | [Q45][q45], [Q56][q56], [Q63][q63] | Pivot by minute band and join two periods. Check null bands and ratios. |
| [DS3][ds3] | — | Filtered three-input star with sorted totals | [Q31][q31], [Q02][q02] | Reuse the star join with an ordered limit. |
| [DS4][ds4] | — | Six references to one three-branch aggregate | [Q56][q56], [Q63][q63] | Measure repeated scans and filter pushdown through a shared union. |
| [DS5][ds5] | [5a][v5a] | Multiple facts, decimal placeholders and rollup | [Q30][q30], [Q63][q63] | Test type coercion and totals across differently shaped branches. |
| [DS6][ds6] | [6][v6] | Scalar lookup and correlated average in a star | [Q48][q48], [Q31][q31] | Combine both subqueries and a post-aggregation count filter. |
| [DS7][ds7] | — | Five-input star and several averages | [Q31][q31], [Q48][q48] | Vary dimension selectivity with several aggregate buffers. |
| [DS8][ds8] | — | Intersection of a literal list and grouped keys, then prefix join | [Q55][q55], [Q61][q61] | Use the intersection as input and measure duplicate prefix matches. |
| [DS9][ds9] | — | Five conditional expressions with 15 uncorrelated scalar aggregates | [Q48][q48], [Q56][q56], [Q63][q63] | Compare executed reads against conditional aggregation and exact duplicate reuse. |
| [DS10][ds10] | [10a][v10a] | One required match plus either of two correlated matches | [Q12][q12], [Q33][q33] | Compare disjunctive existence with one existence test over a union. |
| [DS11][ds11] | [11][v11] | Four aliases of a two-stream aggregate | [Q56][q56], [Q63][q63] | Compare four references with the six in DS4. |
| [DS12][ds12] | [12][v12] | Share of total via a window on grouped sums | [Q56][q56], [Q45][q45] | Extend the window control with a guarded ratio and ordering. |
| [DS13][ds13] | — | Join equalities repeated inside disjunctions | [Q57][q57], [Q31][q31] | Check whether common equality keys are extracted. |
| [DS14a][ds14a] | [14][v14], [14a][v14a] | Intersection reused in three branches with scalar HAVING and rollup | [Q61][q61], [Q63][q63], [Q30][q30] | Trace reuse of both the key set and the common threshold. |
| [DS14b][ds14b] | See above | Period join reusing set and scalar filters | [Q61][q61], [Q56][q56] | Compare repeated aggregate thresholds and date lookups across periods. |
| [DS15][ds15] | — | Disjunction spanning fact and dimension columns | [Q57][q57], [Q55][q55], [Q31][q31] | Check partial pushdown of a string prefix, list and numeric filter. |
| [DS16][ds16] | — | Correlated inequality match plus exclusion and distinct count | [Q12][q12], [Q33][q33], [Q20][q20] | Verify one match per qualifying outer row despite multiple witnesses. |
| [DS17][ds17] | — | Three facts, three date aliases and sample standard deviations | [Q31][q31], [Q29][q29] | Validate merged statistical states after a join that multiplies rows. |
| [DS18][ds18] | [18a][v18a] | Decimal averages at several subtotal levels | [Q30][q30], [Q45][q45] | Check scale, rounding and null handling at every level. |
| [DS19][ds19] | — | Six inputs and a cross-table string inequality | [Q31][q31], [Q57][q57] | Track residual comparisons after equality joins. |
| [DS20][ds20] | [20][v20] | Per-class share of grouped revenue on another channel | [Q56][q56], [Q45][q45] | Reuse the DS12 control with a second population. |
| [DS21][ds21] | — | Conditional before-and-after totals with a guarded ratio | [Q45][q45], [Q60][q60] | Compare pivot and period join with explicit missing and zero cases. |
| [DS22][ds22] | [22][v22], [22a][v22a] | Four-key inventory rollup | [Q30][q30] | Vary hierarchy depth and compare against explicit subtotal branches. |
| [DS23a][ds23a] | — | Dependent CTEs with scalar maximum and repeated membership tests | [Q56][q56], [Q33][q33], [Q63][q63] | Reuse two dynamic key sets across two branches producing one total. |
| [DS23b][ds23b] | — | Same dependencies with per-customer groups in each branch | [Q56][q56], [Q33][q33], [Q63][q63] | Measure the effect of grouping before the final ordering. |
| [DS24a][ds24a] | [24][v24] | Regrouped CTE tested against its own global average in HAVING | [Q22][q22], [Q48][q48], [Q56][q56] | Use a global threshold derived before the outer filter. |
| [DS24b][ds24b] | See above | Second filter on the same regrouped CTE | [Q22][q22], [Q48][q48], [Q56][q56] | Use a parameter variant with a different survivor count. |
| [DS25][ds25] | — | Three fact inputs joined through several dimensions | [Q14][q14], [Q31][q31] | Isolate many-to-many expansion and partial reduction before the join. |

## DS26 to DS50

| Base | v2.7 | Pattern | Closest local queries | What to test or reuse |
|---|---|---|---|---|
| [DS26][ds26] | — | Five-way star with multiple averages on a second channel | [Q31][q31], [Q48][q48] | Reuse the DS7 design with a second distribution. |
| [DS27][ds27] | [27a][v27a] | Grouping flags and averages across rollup levels | [Q30][q30] | Verify null-valued detail keys separately from subtotal nulls. |
| [DS28][ds28] | — | Six one-row aggregates combining average, count and distinct count | [Q20][q20], [Q56][q56] | Compare joined singleton results against filtered aggregates with distinct state. |
| [DS29][ds29] | — | Three related facts with different date ranges | [Q14][q14], [Q31][q31] | Vary interval overlap and measure intermediate multiplicities. |
| [DS30][ds30] | — | Correlated threshold on a grouped CTE with wide dimension output | [Q48][q48], [Q56][q56], [Q18][q18] | Compare narrow and wide results after applying the threshold. |
| [DS31][ds31] | — | Three references to each of two grouped streams | [Q56][q56], [Q60][q60] | Compare six aliases against a pivot with guarded growth ratios. |
| [DS32][ds32] | — | Correlated average over a joined and time-filtered fact | [Q48][q48], [Q31][q31] | Test whether the filtered join is shared with the outer aggregate. |
| [DS33][ds33] | — | Repeated dimension membership in three union branches | [Q33][q33], [Q63][q63] | Compare one shared key set with independently computed filters. |
| [DS34][ds34] | [34][v34] | Count filter on grouped tickets before a dimension join | [Q22][q22], [Q23][q23] | Compare early and late grouping under a unique dimension key. |
| [DS35][ds35] | [35][v35], [35a][v35a] | Correlated OR of existence predicates and many aggregates | [Q12][q12], [Q33][q33], [Q62][q62] | Extend DS10 with several aggregate states per group. |
| [DS36][ds36] | [36a][v36a] | Rank of aggregate ratios within a rollup hierarchy | [Q30][q30], [Q58][q58] | Use grouping bits to select parent keys and rank siblings. |
| [DS37][ds37] | — | Fact and inventory joins deduplicated by grouping | [Q33][q33], [Q47][q47] | Check whether a semi join can avoid duplicate expansion. |
| [DS38][ds38] | — | Three-way intersection after joins and deduplication | [Q61][q61], [Q47][q47] | Compare two and three streams with redundant distinct operations. |
| [DS39a][ds39a] | — | Sample deviation divided by mean, then a period self-join | [Q29][q29], [Q56][q56] | Check singular groups, zero means and threshold stability. |
| [DS39b][ds39b] | — | Stricter variability filter on one alias | [Q29][q29], [Q56][q56] | Vary one branch threshold and inspect reuse. |
| [DS40][ds40] | — | Optional returns and conditional net amounts | [Q27][q27], [Q45][q45] | Check null-preserving joins and missing-value arithmetic. |
| [DS41][ds41] | — | Correlated count above zero with a long disjunction | [Q48][q48], [Q62][q62] | Compare with EXISTS and inspect simplification of repeated predicates. |
| [DS42][ds42] | — | Three-input filtered grouping and ordered limit | [Q31][q31], [Q02][q02] | Reuse the star and ordering controls. |
| [DS43][ds43] | — | Seven conditional sums on a joined fact | [Q45][q45], [Q62][q62] | Vary aggregate width independently of predicate complexity. |
| [DS44][ds44] | — | Opposite ranks joined by rank after scalar HAVING | [Q58][q58], [Q48][q48] | Force ties on both sides and verify multiplicity after the rank join. |
| [DS45][ds45] | — | Membership subquery under OR with a prefix filter | [Q55][q55], [Q57][q57], [Q33][q33] | Replace literal-only membership with a dynamic key set inside the disjunction. |
| [DS46][ds46] | — | Group before looking up current and historical locations | [Q34][q34], [Q23][q23] | Compare two roles for the same dimension after aggregation. |
| [DS47][ds47] | [47][v47] | Grouped window and rank followed by a three-alias neighbor join | [Q05][q05], [Q56][q56], [Q58][q58] | Compare adjacent ranked rows with lag and lead under unique ordering. |
| [DS48][ds48] | — | Cross-table disjunctions with repeated equalities and ranges | [Q57][q57], [Q31][q31] | Vary range overlap and check for retained join keys. |
| [DS49][ds49] | [49][v49] | Independent global ranks on two decimal ratios per branch | [Q58][q58], [Q63][q63] | Filter on either rank and validate ties across the union. |
| [DS50][ds50] | — | Conditional delay histogram after matching two facts | [Q14][q14], [Q45][q45] | Exercise wide grouping keys and all interval boundaries. |

## DS51 to DS75

| Base | v2.7 | Pattern | Closest local queries | What to test or reuse |
|---|---|---|---|---|
| [DS51][ds51] | [51a][v51a] | Two cumulative windows, full join and running maxima | [Q05][q05], [Q59][q59], [Q60][q60] | Check alignment of sparse series against a union-based control. |
| [DS52][ds52] | — | Ordered brand totals with two filtered dimensions | [Q31][q31], [Q02][q02] | Reuse the star test with a different grouping key. |
| [DS53][ds53] | — | Grouped quarterly totals and windowed average | [Q56][q56], [Q57][q57] | Filter on relative deviation and vary the number of periods. |
| [DS54][ds54] | — | Union of customer keys, scalar date bounds and grouped histogram | [Q47][q47], [Q48][q48], [Q22][q22] | Measure distinct reduction and grouping on a computed bucket. |
| [DS55][ds55] | — | Short star query with sorted brand totals | [Q31][q31], [Q02][q02] | Reuse the star test and vary selectivity. |
| [DS56][ds56] | — | Three filtered aggregates combined and regrouped | [Q33][q33], [Q63][q63] | Check membership reuse and reduction on each side of the union. |
| [DS57][ds57] | [57][v57] | Neighbor self-join following windows on grouped data | [Q05][q05], [Q56][q56], [Q58][q58] | Repeat DS47 with different grouping and skew. |
| [DS58][ds58] | — | Three aggregates joined on item with repeated calendar lookups | [Q14][q14], [Q48][q48], [Q56][q56] | Check repeated scalar reuse and cross-stream ratio predicates. |
| [DS59][ds59] | — | Conditional weekday totals reused in a period join | [Q45][q45], [Q56][q56] | Compare one grouped pivot with two filtered aliases. |
| [DS60][ds60] | — | Repeated item membership in three channels | [Q33][q33], [Q63][q63] | Vary the shared membership set in the DS56 design. |
| [DS61][ds61] | — | Two one-row sums over overlapping join graphs | [Q31][q31], [Q56][q56] | Compare shared and filtered totals with a conditional sum on equivalent rows. |
| [DS62][ds62] | — | Several delay bands after dimension joins | [Q45][q45], [Q31][q31] | Test interval boundaries and grouping by derived string expressions. |
| [DS63][ds63] | — | Average of grouped monthly sums and deviation filtering | [Q56][q56] | Repeat the DS53 test with finer time groups. |
| [DS64][ds64] | [64][v64] | An 18-input block reused in a period self-join | [Q31][q31], [Q34][q34], [Q56][q56] | Scale join width, repeated aliases and duplicate matches independently. |
| [DS65][ds65] | — | Repeated grouped subquery joined to an average of its results | [Q56][q56] | Reuse the existing repeated-subquery and window pair. |
| [DS66][ds66] | — | Wide conditional sums in two branches followed by regrouping | [Q45][q45], [Q62][q62], [Q63][q63] | Measure aggregate buffer width and generated code as metrics increase. |
| [DS67][ds67] | [67a][v67a] | Eight-key rollup followed by ranked filtering | [Q30][q30], [Q58][q58] | Track expansion, sort volume and survivors at a tied cutoff. |
| [DS68][ds68] | — | Group first and compare historical and current dimension attributes | [Q34][q34], [Q23][q23] | Reuse the DS46 design with different aggregates. |
| [DS69][ds69] | — | One existence check and two exclusions | [Q12][q12], [Q33][q33] | Compare chained anti joins with absence from the combined set. |
| [DS70][ds70] | [70a][v70a] | Ranked membership followed by rollup and parent rank | [Q30][q30], [Q58][q58], [Q33][q33] | Check filter selectivity. Ranking within the grouping key can retain all keys. |
| [DS71][ds71] | — | Shared dimensions joined after a three-stream union | [Q31][q31], [Q63][q63] | Compare pushing the same dimension joins into each branch. |
| [DS72][ds72] | [72][v72] | Eleven inputs with mixed join types and inequalities | [Q31][q31], [Q34][q34], [Q27][q27] | Measure fan-out before residual filtering and preserve unmatched rows. |
| [DS73][ds73] | — | Small count range before final dimension lookup | [Q22][q22], [Q23][q23] | Repeat DS34 with a different survivor rate. |
| [DS74][ds74] | [74][v74] | Four references to a unioned period aggregate | [Q56][q56], [Q63][q63] | Reuse DS11 with a different projection and predicates. |
| [DS75][ds75] | [75][v75] | Three optional fact joins, regrouping and period self-join | [Q27][q27], [Q56][q56], [Q63][q63] | Verify conditional arithmetic on missing matches and repeat use of the union. |

## DS76 to DS99

| Base | v2.7 | Pattern | Closest local queries | What to test or reuse |
|---|---|---|---|---|
| [DS76][ds76] | — | Different null tests per branch and a final grouping | [Q57][q57], [Q63][q63] | Check null pushdown without losing the source identifier. |
| [DS77][ds77] | [77a][v77a] | Several grouped facts with optional matches and final rollup | [Q30][q30], [Q60][q60], [Q63][q63] | Test joining after partial reduction and preserving channel totals. |
| [DS78][ds78] | [78][v78] | Three unmatched sets followed by null-rejecting filters on left joins | [Q27][q27], [Q60][q60] | Check which joins simplify and which must retain missing keys. |
| [DS79][ds79] | — | Post-aggregation dimension lookup and ordering on a prefix | [Q23][q23], [Q22][q22] | Track late projection and sorting on a computed string. |
| [DS80][ds80] | [80a][v80a] | Union of optional joins followed by hierarchy totals | [Q27][q27], [Q30][q30], [Q63][q63] | Compare subtotal computation after joining each stream. |
| [DS81][ds81] | — | Correlated threshold over grouped returns with wide output | [Q48][q48], [Q56][q56], [Q18][q18] | Reuse the DS30 comparison with a different source. |
| [DS82][ds82] | — | Duplicate-producing joins grouped down to surviving item keys | [Q33][q33], [Q47][q47] | Repeat DS37 with a different fan-out. |
| [DS83][ds83] | — | Nested membership filters in three joined aggregates | [Q33][q33], [Q14][q14] | Inspect chained semi joins and reuse of the innermost key set. |
| [DS84][ds84] | — | Six-way dimension lookup with a narrow result | [Q31][q31], [Q17][q17] | Check planning overhead for small outputs and repeated keys. |
| [DS85][ds85] | — | Eight inputs with repeated dimension roles and disjunctive predicates | [Q31][q31], [Q57][q57] | Compare factored predicates with mixed residuals on a wider graph. |
| [DS86][ds86] | [86a][v86a] | Ranking rolled-up sums within each parent | [Q30][q30], [Q58][q58] | Use a simple sum to isolate hierarchy ranking from DS36's ratio. |
| [DS87][ds87] | — | Chained set difference across distinct joined inputs | [Q61][q61], [Q47][q47] | Verify left-to-right exclusion and duplicate elimination. |
| [DS88][ds88] | — | Eight independent counts over similar four-way joins | [Q31][q31], [Q56][q56], [Q63][q63] | Compare joined singleton aggregates against one joined input with conditional counts. |
| [DS89][ds89] | — | Window average on wide grouped keys with a deviation test | [Q56][q56], [Q58][q58] | Vary grouping and partition widths independently. |
| [DS90][ds90] | — | Ratio of independent one-row counts with decimal casts | [Q45][q45], [Q56][q56] | Compare a conditional count pair and define empty-denominator behavior. |
| [DS91][ds91] | — | Several dimensions with a prefix filter and disjunction | [Q31][q31], [Q57][q57] | Combine selectivity changes with a nontrivial dimension predicate. |
| [DS92][ds92] | — | Correlated threshold over joined facts and a shared date range | [Q48][q48], [Q31][q31] | Reuse DS32 under different selectivity. |
| [DS93][ds93] | — | Left join followed by a null-rejecting dimension match | [Q27][q27], [Q31][q31] | Verify inner join simplification and compare with a preserving filter placement. |
| [DS94][ds94] | — | Same-order existence with inequality plus absence of returns | [Q12][q12], [Q33][q33], [Q20][q20] | Repeat DS16 with a different duplicate distribution. |
| [DS95][ds95] | — | Inequality self-join reused in two membership subqueries | [Q56][q56], [Q33][q33] | Measure candidate pair growth. This uses positive membership for returns, unlike DS94. |
| [DS96][ds96] | — | Filtered count over four inputs | [Q09][q09], [Q31][q31] | Use a narrow joined count as a baseline for DS88. |
| [DS97][ds97] | — | Grouped full join with counts for left-only, right-only and shared keys | [Q60][q60], [Q45][q45] | Add conditional totals to the existing reconciliation control. |
| [DS98][ds98] | [98][v98] | Share of grouped sales across a window partition | [Q56][q56], [Q45][q45] | Use the DS12 control without an output limit. |
| [DS99][ds99] | — | Conditional delay histogram on another joined fact | [Q45][q45], [Q31][q31] | Reuse the DS62 controls for boundary rows and grouping width. |

[v5a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q5a.sql
[v6]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q6.sql
[v10a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q10a.sql
[v11]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q11.sql
[v12]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q12.sql
[v14]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q14.sql
[v14a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q14a.sql
[v18a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q18a.sql
[v20]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q20.sql
[v22]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q22.sql
[v22a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q22a.sql
[v24]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q24.sql
[v27a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q27a.sql
[v34]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q34.sql
[v35]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q35.sql
[v35a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q35a.sql
[v36a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q36a.sql
[v47]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q47.sql
[v49]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q49.sql
[v51a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q51a.sql
[v57]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q57.sql
[v64]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q64.sql
[v67a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q67a.sql
[v70a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q70a.sql
[v72]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q72.sql
[v74]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q74.sql
[v75]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q75.sql
[v77a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q77a.sql
[v78]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q78.sql
[v80a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q80a.sql
[v86a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q86a.sql
[v98]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds-v2.7.0/q98.sql
[ds1]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q1.sql
[ds2]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q2.sql
[ds3]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q3.sql
[ds4]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q4.sql
[ds5]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q5.sql
[ds6]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q6.sql
[ds7]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q7.sql
[ds8]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q8.sql
[ds9]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q9.sql
[ds10]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q10.sql
[ds11]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q11.sql
[ds12]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q12.sql
[ds13]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q13.sql
[ds14a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q14a.sql
[ds14b]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q14b.sql
[ds15]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q15.sql
[ds16]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q16.sql
[ds17]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q17.sql
[ds18]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q18.sql
[ds19]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q19.sql
[ds20]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q20.sql
[ds21]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q21.sql
[ds22]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q22.sql
[ds23a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q23a.sql
[ds23b]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q23b.sql
[ds24a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q24a.sql
[ds24b]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q24b.sql
[ds25]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q25.sql
[ds26]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q26.sql
[ds27]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q27.sql
[ds28]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q28.sql
[ds29]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q29.sql
[ds30]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q30.sql
[ds31]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q31.sql
[ds32]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q32.sql
[ds33]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q33.sql
[ds34]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q34.sql
[ds35]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q35.sql
[ds36]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q36.sql
[ds37]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q37.sql
[ds38]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q38.sql
[ds39a]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q39a.sql
[ds39b]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q39b.sql
[ds40]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q40.sql
[ds41]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q41.sql
[ds42]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q42.sql
[ds43]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q43.sql
[ds44]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q44.sql
[ds45]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q45.sql
[ds46]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q46.sql
[ds47]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q47.sql
[ds48]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q48.sql
[ds49]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q49.sql
[ds50]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q50.sql
[ds51]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q51.sql
[ds52]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q52.sql
[ds53]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q53.sql
[ds54]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q54.sql
[ds55]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q55.sql
[ds56]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q56.sql
[ds57]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q57.sql
[ds58]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q58.sql
[ds59]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q59.sql
[ds60]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q60.sql
[ds61]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q61.sql
[ds62]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q62.sql
[ds63]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q63.sql
[ds64]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q64.sql
[ds65]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q65.sql
[ds66]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q66.sql
[ds67]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q67.sql
[ds68]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q68.sql
[ds69]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q69.sql
[ds70]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q70.sql
[ds71]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q71.sql
[ds72]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q72.sql
[ds73]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q73.sql
[ds74]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q74.sql
[ds75]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q75.sql
[ds76]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q76.sql
[ds77]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q77.sql
[ds78]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q78.sql
[ds79]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q79.sql
[ds80]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q80.sql
[ds81]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q81.sql
[ds82]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q82.sql
[ds83]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q83.sql
[ds84]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q84.sql
[ds85]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q85.sql
[ds86]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q86.sql
[ds87]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q87.sql
[ds88]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q88.sql
[ds89]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q89.sql
[ds90]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q90.sql
[ds91]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q91.sql
[ds92]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q92.sql
[ds93]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q93.sql
[ds94]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q94.sql
[ds95]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q95.sql
[ds96]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q96.sql
[ds97]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q97.sql
[ds98]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q98.sql
[ds99]: https://github.com/apache/spark/blob/v4.1.4/sql/core/src/test/resources/tpcds/q99.sql
[q02]: query-catalog.md#q02-most-frequently-launched-executables
[q05]: query-catalog.md#q05-change-in-activity-between-observed-minutes
[q09]: query-catalog.md#q09-selective-count-without-a-payload
[q12]: query-catalog.md#q12-launches-without-a-network-contact
[q14]: query-catalog.md#q14-launch-dns-and-network-correlation
[q17]: query-catalog.md#q17-point-lookup-with-progressively-stronger-filters
[q18]: query-catalog.md#q18-projection-width
[q20]: query-catalog.md#q20-two-exact-distinct-counts
[q22]: query-catalog.md#q22-recurring-filenames
[q23]: query-catalog.md#q23-events-by-inventory-department
[q27]: query-catalog.md#q27-machines-with-no-early-events
[q29]: query-catalog.md#q29-approximate-machine-count-and-activity-percentile
[q30]: query-catalog.md#q30-minute-rollups-with-grouping-sets
[q31]: query-catalog.md#q31-http-events-joined-to-two-dimensions
[q33]: query-catalog.md#q33-critical-machines-through-a-semi-join
[q34]: query-catalog.md#q34-department-at-event-time
[q45]: query-catalog.md#q45-network-byte-totals
[q47]: query-catalog.md#q47-deduplicate-overlapping-event-sets
[q48]: query-catalog.md#q48-http-latency-above-each-customers-average
[q55]: query-catalog.md#q55-large-domain-watchlists
[q56]: query-catalog.md#q56-cte-reuse-and-materialization
[q57]: query-catalog.md#q57-overlapping-predicates-and-nulls
[q58]: query-catalog.md#q58-sharing-window-sorts
[q59]: query-catalog.md#q59-running-traffic-totals-under-skew
[q60]: query-catalog.md#q60-full-outer-machine-reconciliation
[q61]: query-catalog.md#q61-intersection-and-difference
[q62]: query-catalog.md#q62-expanded-risk-policies
[q63]: query-catalog.md#q63-many-branch-union-all

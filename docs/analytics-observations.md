# What the local S run revealed about the analytics queries

The original 50 GiB run measured a dense hour of OCSF events on one machine.
Seven queries needed changes before a larger comparison. The [query catalog](query-catalog.md)
describes the revised SQL and the [local guide](local-analytics.md) describes
how to generate and validate a fresh input. Keep the two generations separate
when comparing results.

## Large statements on the revised fixture

Adding [Q62 and Q63](query-catalog.md#large-sql-and-many-branch-unions)
brought the standard suite to 129 cases. With vectorized Iceberg reads
enabled, Spark 4.1.4 and Comet 1.2.0 both passed the full suite on the
10,000-event fixture. All 127 deterministic fingerprints matched.
Q29 and Q54 passed their separate checks. Comet recorded positive native
scan counters in 115 cases, including all five new cases. For both Q62
forms, two of three scans had positive native counters.

The [Q62 sizing check](local-analytics.md#large-sql-and-many-branch-unions)
exposed large task binaries on Comet. Q63 increased Spark task input as
the same groups were split across more branches. These observations come
from the small local fixture. The original S run predates both queries.

## What changed when we regenerated the fixture

The revised generator uses the same schema and class counts. Its new fingerprint
prevents accidental reuse of old inputs. On a fresh 10,000-event fixture with Iceberg
vectorization enabled, Spark 4.1.4 and Comet 1.2.0 each validated all 124
standard cases. All 122 deterministic fingerprints agreed. Q29 uses bounds and
Q54 permits any qualifying subset. The Comet run showed a positive native
scan counter in 110 cases. The three optional reader suites passed all 117
selected cases on Spark, including 52 extra diagnostics. A second preparation
exercised all 21 cases for these seven IDs on both engines through the
distributed Spark controls on the small fixture. These are correctness checks. The old
50 GiB timings below belong to the previous 116-case suite.

| Query | Problem on the original S input | Revised test and observed fixture result |
|---|---|---|
| Q11 | Zero matches among 52,830 eligible launches. A positive in the regex unit test could never test reading a matching row in this run. | Generate inert examples at 120 and 119 characters. Exactly one of 40 eligible launches matched on the fixture. The suite checks the expected count and enforces a 0.1% ceiling with a one-row allowance on tiny inputs. |
| Q14 | Q04 found 796,248 identities, all with DNS. Only two failed the five-minute network cutoff. A one-second DNS-to-contact test on S would have retained 323,811. | Separate sessions with a cached address from those with an unused lookup. Require launch, first DNS and first network contact in order, within five minutes of launch and at most one second from DNS to contact. Of 480 Q04 identities, 400 had DNS and 151 met both time tests. Another 80 had DNS alone. |
| Q17 | The minimum UUID already narrowed the search to one file and one row group. For 205 central IDs, median eligible row groups fell from 500 to 9 with customer, 2 with class and 2 with machine. Only three IDs benefited from the machine filter. | Run four predicate strengths on each of three interior IDs from different customer volume tiers. On the fixture the ID alone opened four files each time. Adding the customer reduced that to 1, 1 and 3. Adding class reduced the last to 1. Machine produced no further reduction. |
| Q22 | The most frequent filename selected a suffix with only four groups for a top 100. | Choose suffix and frequency from the observed group counts. A read-only rerun of the calibration on the original S files chose `%.tmp` and 10 hits, retaining 2,714 names and rejecting 1,756. The tiny fixture retained 86 of 244 names with `%.log` and two hits. Scaled inputs must retain at least 1,000. |
| Q31 | Inventory retained all 1,990,656 HTTP events. Enrichment alone retained 1,592,407. Restricting inventory to critical machines in the busiest critical region would have retained 119,886. | Use the same region as Q24 and Q33. Of 1,200 fixture HTTP events, inventory retained 180 and enrichment retained 965 independently. Both together retained 152, yielding 35 groups. Compare the size of the first join with these counts. |
| Q60 | Almost every machine would appear on both sides at 1 TiB. | Assign arrivals and departures by a stable machine-ID prefix. The unchanged full outer join kept 22 first-only, 17 second-only and 45 shared machines. |
| Q61 | Distinct difference approached zero while the duplicate-preserving forms could still be large. | Check both distinct and multiset counts against per-machine frequencies. Intersection returned 45 distinct keys and 3,206 rows with duplicates. Difference returned 22 distinct keys and 1,941 rows with duplicates. |

### Q17 on the original S files

We applied the new selection rule to the existing sorted files in read-only
mode. Every selected ID left all 500 row groups eligible. The customer and
class predicates now have room to reduce work. The machine predicate
provided no additional reduction for these three targets.

| Customer rank by volume | Customer events | ID only | Add customer | Add class | Add machine |
|---|---:|---:|---:|---:|---:|
| 65 of 256 | 21,169 | 500 | 7 | 2 | 2 |
| 129 of 256 | 43,068 | 500 | 8 | 3 | 3 |
| 193 of 256 | 96,060 | 500 | 9 | 2 | 2 |

The last four columns count row groups that survive partition and Parquet
min/max checks. Actual reads depend on the engine and finer-grained filters.

## How scale affects the keys

All three byte targets refer to compressed source MAP data. With 256 customers,
64 machines per customer, 50 customer buckets and one hour, growth increases
activity per machine. There are at most 16,384 machines. Even at 1 TiB the
inventory is a small dimension. For a study of time pruning or high-cardinality
joins, add a separate multi-day or growing-fleet profile.

The table replays the **original** identity and launch-time generator. The larger
rows assume the same compressed bytes per session as S. The replay matched the
S counts for Q27, Q60 and both distinct Q61 cases. The last three columns count
keys in the full outer join. The first-only column also gives distinct EXCEPT.

| Source MAP | Sessions | Q27 machines absent in first minute | First half only | Second half only | Both halves |
|---|---:|---:|---:|---:|---:|
| 50 GiB | 1,061,681 | 9,225 | 458 | 435 | 15,126 |
| 200 GiB estimate | 4,246,724 | 4,458 | 97 | 89 | 16,156 |
| 1 TiB estimate | 21,743,227 | 1,121 | 2 | 2 | 16,380 |

We reran the machine and time generator with **revision 2** for the same
session counts. The replay used the actual launch-time calculation and emitted
linked event offsets for sessions close enough to cross the midpoint. This
models the revised time overlap without writing a full dataset.

| Source MAP equivalent | Q27 machines absent in first minute | First half only | Second half only | Both halves |
|---|---:|---:|---:|---:|
| 50 GiB | 9,509 | 1,374 | 1,383 | 13,262 |
| 200 GiB | 5,070 | 1,076 | 1,093 | 14,173 |
| 1 TiB | 2,033 | 993 | 1,018 | 14,373 |

At the 1 TiB session count, distinct EXCEPT now has 993 keys versus two
previously. Recheck `distribution.halfHour` after generation. Neither larger
input was built or timed for this analysis.

## Spark and Comet on the original S input

Both engines completed two validated executions per case without explicit
warm-ups. The table sums the two-sample medians in seconds for each layout.
The median per-case speedup was 1.31×. Q08 and Q15 contributed 43.1% of the
total time saved. Without those two cases the aggregate speedup was 1.45×.
The sample ranges overlapped in 29 cases, so small differences are provisional.

| Input | Cases | Spark (s) | Comet (s) | Spark / Comet | Faster on Comet |
|---|---:|---:|---:|---:|---:|
| Retained MAP and relations | 83 | 800.95 | 339.49 | 2.36× | 71 |
| NESTED | 13 | 15.11 | 15.30 | 0.99× | 9 |
| VARIANT | 10 | 152.06 | 154.20 | 0.99× | 4 |
| MIXED | 10 | 48.70 | 59.10 | 0.82× | 4 |
| All inputs | 116 | 1,016.82 | 568.08 | 1.79× | 88 |

Spark 4.1.4, Iceberg 1.12.0 and Comet 1.2.0 ran locally with eight query
slots, an 18 GiB container limit, ZSTD, Iceberg vectorization on and adaptive
execution off. Spark used a 14 GiB heap. Comet used an 8 GiB heap, 6 GiB
off-heap, its shuffle manager and native Iceberg reads where supported.
Of the 116 cases, 94 showed positive native counters on every reported
Iceberg scan in both repetitions, 8 showed mixed coverage and 13 used only
Spark scans. The metadata count had no data scan. Check downstream operator
coverage separately.

The jobs reused the sorted MAP and six join inputs on a local filesystem.
Temporary representations were rebuilt with matching logical fingerprints
and could have different file boundaries. Spark ran 212 measurements before
MIXED preparation exhausted memory. A separate job completed the remaining
20 with four preparation writers and eight query slots. Comet used four
preparation writers and Spark controls. Cache state was uncontrolled.
Timers include SQL construction and full output consumption. Preparation,
calibration, startup and validation ran outside the timers.

## Comparisons worth preserving

- **Q08 and Q15** fell from 133.61 to 4.89 seconds and from 65.57 to 0.81
  seconds respectively. Q15 returned zero rows even with 500 Comet splits.
  The counters cannot establish which individual values were decoded.
- **Q21** was 3.29× faster on Comet for the last-100-row frame. The five-minute
  interval frame kept Spark window execution and the engines were within 1%.
- **Q25 and Q32** both returned 16,640 groups. Shuffle writes fell from 628 to
  15 MiB in Spark and 604 to 17 MiB in Comet with aligned inputs. The input
  projections and tables differ too. A matched flat table with a different
  bucket key would isolate alignment.
- **Q28 and Q34** exposed a Comet 1.2.0 name check. The ordinary tables ending
  in `_history` were treated as metadata. Read-only aliases ending in
  `_versions` restored native scans on the same snapshots. The standard
  table names remain unchanged. Keep this experiment separate.
- **Q35–Q44** summed to 237.54 seconds on MAP and 12.11 on NESTED in Spark,
  versus 95.80 and 12.22 in Comet. Report layout and engine effects separately.
  MIXED Q41, Q42 and Q44 fell back to Spark scans. Q38 slowed on MIXED and
  NESTED despite native reads.
- **Q49–Q53** need reader counters or paired page-index runs. Q50 reduced Q49's
  4,113 events to 205. Both Comet scans still reported ten splits.
- **Q27 and Q54** remain useful. Check unmatched keys, the eligible population
  before the limit and the work done before reaching it. **Q55** kept ten
  matching domains. NESTED exposed the extra cost of 10,000 literals, while
  MAP extraction dominated Spark timings. **Q56** had two scan nodes for
  the CTE on both engines and one for the window alternative.

## Before publishing larger results

1. Generate once per profile and seed. Retain all layouts when capacity allows.
   Pin snapshots across engines and archive the source fingerprint, layout,
   selection files, SQL, expected answers and measured counts.
2. Check the actual populations before comparing times. Review the saved
   pruning bounds alongside the reader's observed work. Run the 200 GiB
   profile on multiple workers with object storage before drawing conclusions
   about network traffic, remote requests or spill. Both local S jobs recorded
   zero remote shuffle reads and zero Spark task disk spill during queries.
3. Publish category results alongside totals. Q35–Q44 and Q55 accounted for
   51% of Spark and 62% of Comet time in this run. Use fresh baselines after
   changing the generator or the case mix.

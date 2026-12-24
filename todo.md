-remove hardwood
-why is flink sql a top level module? shouldn't be in dev.sparkbench.comparison?
-in readme "An open, reproducible benchmark suite for evaluating lakehouse engines across query performance, storage efficiency, correctness and interoperability.
Compare Apache Spark, Comet, Gluten/Velox, Trino, Quanton, Apache Flink SQL and distributed Lakeserve on shared Apache Iceberg snapshots. Use the same events to measure how engine choice, SQL and data layout affect latency, resource use and storage costs.
"  explain the motivation for this benchmark and how is different than tpc-ds
-add a benchmark section about reading from a source/applying some transformations/writing to parquet files  - and why do we want to do that
-should we have a bench for partial compacted data??? eg writing data at 1 min while the compaction is at 30 mins?
-bench about concurrent queries - what do we want to see ? (eg we want to see the caching/hot data/planning etc)
-compact a very large amount of data <todo>
-benchmark when we have a custom function - eg ako corasick -
what else are we missing?

I'd create a dedicated delete benchmark suite with 4 representative queries. There's little value in repeating the entire catalog.

### Recommended queries

| Query | What it tests |
|---|---|
| Q01 — Minute aggregation | Full scan with narrow projection, including the cost of applying deletes when the delete key isn't projected |
| Q10 — Selective MAP retrieval | Interaction between deletes, predicate pushdown and late materialization |
| Q17 — Point lookup | Delete application alongside file pruning, using one calibrated case |
| Q25 — Large join | Whether deletes disrupt native execution, join selection or increase memory pressure |

### Recommended table states

| State | Priority |
|---|---|
| Clean table | Baseline |
| 10% deletion vectors | P0 |
| 10% equality deletes | P1 |
| Compacted table | Reuse as the clean baseline |

Use identical logical live rows across all three states, with deletes distributed randomly across files.

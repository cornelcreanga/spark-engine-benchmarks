# Benchmark documentation

Choose the workload first. The same engine can use different Spark versions,
memory limits and timing rules across runners. A **smoke test** is a small
run to check that the data, engine and results work together.

Use the [benchmark requirements](../benchmark-requirements.md) to check measurement isolation, resource parity and reporting.

## Which queries can I run?

| Runner | Supported engines | Coverage |
|---|---|---|
| [Local Docker analytics](local-analytics.md) | OSS Spark and Comet | Q01–Q63 on a 10,000-event fixture or size S. The small fixture also supports [52 extra diagnostics](reader-diagnostics.md). |
| [Minikube timing-only comparison](local-comparison.md) | OSS Spark, Comet, Gluten/Velox, Trino and licensed Quanton | Experimental. Renders 63 IDs in 96 cases on S or 129 on the small fixture. Result verification is skipped. |
| [Local page-index comparison](local-analytics.md#parquet-page-indexes) | Trino 484 against Spark's sorted MAP snapshot | Q49–Q53 with page indexes off and on, on the small fixture |
| [Minikube prototype](minikube.md) | OSS Spark and Comet | Original Q01–Q15 on MAP and VARIANT |
| [GKE MAP](gke.md) | OSS Spark, Comet and a [separate Trino runner](trino.md) | Original Q01–Q15 on one sorted MAP table |
| [GKE analytics S](gke.md#analytics-s-pilot) | OSS Spark | All 129 standard cases on ten retained tables |

**Size S** targets 50 GiB of committed Parquet files in the original MAP
snapshot. Derived tables, sorted copies and scratch space add to that size.
Use a fresh revision 2 input for the current queries. The [earlier S run](analytics-observations.md)
uses a different generator and query set. The 200 GiB and 1 TiB analytics
profiles describe inputs for the [next distributed comparison](benchmark-roadmap.md).

Start with the [query catalog](query-catalog.md) for SQL, expected results
and optimization checks. See the [schema](../sql/schema/analytics-v1.sql) and
[measurement guide](local-analytics.md#adaptive-repetitions-and-timing) for
table layouts and sampling. The [original SELECT design](select-benchmark-proposals.md)
explains the smaller registry and proposed regex experiments.

## Other workloads

| Goal | Guides |
|---|---|
| Compare Iceberg sort or bin-pack rewrites | [Getting started](getting-started.md), [dataset and validation](dataset.md), [engine profiles](engines.md) |
| Deploy the compaction runner | [Kubernetes](kubernetes.md), [EKS](eks.md), [EMR on EC2](emr.md) |
| Use the licensed Quanton runtime | [Setup and local verification](quanton.md), [Graviton procedure](quanton-graviton-smoke.md). Local checks cover a Spark 3.5 aggregation and Spark 4.1 Iceberg reads. |
| Exercise updates, deletes and recovery | [Local Structured Streaming CDC](structured-streaming-cdc.md), [full-scale CDC proposal](cdc-benchmark-proposal.md) |
| Compare standalone Parquet writers | [Hardwood and parquet-mr](hardwoodsinglewriter.md) |

## Configuration and evidence

Read [architecture](architecture.md) for profile composition and [monitoring](monitoring.md)
for counters and optional profiling. The [results guide](results.md) covers
verification and summaries. [Historical reports](reports/README.md) retain
the software versions and resources used for each experiment. Use the runner
guides above for current settings.

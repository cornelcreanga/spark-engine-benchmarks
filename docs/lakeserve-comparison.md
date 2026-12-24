# Distributed Lakeserve on Minikube

Use `--engine lakeserve` with the [local timing runner](local-comparison.md).
This experimental adapter runs [Lakeserve 0.2.1](https://github.com/contrastdata/lakeserve/releases/tag/v0.2.1)
in separate coordinator and worker pods. They share one Minikube node and
read the same Iceberg snapshots as the other engines. This setup measures
distributed execution on a shared host. It cannot measure cross-node network
costs or predict performance on EKS.

## Run a small selection

Start with a [timing-only export](local-comparison.md#prepare-and-export).
Set `EXPORT` to the directory containing `comparison.json`. Use a profile
[bound to that input root](local-comparison.md#set-up-a-dedicated-profile).
Lakeserve needs the dedicated namespace and permission to create pods,
ClusterIP services and a temporary Secret. It requires no Spark operator.

```bash
EXPORT=build/analytics/m/run-YYYYMMDD-HHMMSS-ffffff
PROFILE=lake-comparison-m
scripts/benchmarks/local-comparison plan --engine lakeserve --profile local \
  --workers 5 --export "$EXPORT" --query-ids Q01,Q02,Q19,Q46
scripts/benchmarks/local-comparison run --engine lakeserve --profile local \
  --workers 5 --export "$EXPORT" --query-ids Q01,Q02,Q19,Q46 --context "$PROFILE"
```

For [Q88](local-comparison.md#q88-large-skewed-join), choose an export
containing Q88 and pass `--query-ids Q88` to run both distributions. The
runner reuses the saved parameters and `VERSION AS OF` snapshot IDs.
Inspect `plan.json`, `kubernetes.json` and `request.json` before deployment.

## Topology and isolation

`--workers` defaults to 2. Choose 2–5 workers for `local` or 2–7 for
`standard`. All workers together share the profile's 15 GiB and 5 or 7 CPUs.
Five local workers each get 1 CPU and 3 GiB. The coordinator gets 1 CPU and
3 GiB. The Java client has its own 0.5 CPU and 1 GiB. Changing worker count
changes per-process memory and exchange costs. Record it with the result.

The [engine profile](../config/engines/lakeserve.json) pins one image digest
for the coordinator and every worker. Each pod mounts the Hadoop-layout
warehouse read-only at `/data/warehouse`. The client only mounts the runtime
and output directories. The runner generates the mesh key and HTTP password
at submission, sends them in a per-run Secret and removes it during cleanup.
The saved manifest contains only a template. Use a private, trusted profile.
The [mesh and HTTP endpoints](https://github.com/contrastdata/lakeserve/blob/v0.2.1/docs/deploying.md)
use plaintext connections.

The adapter sets the single-worker threshold to zero and planning parallelism
to the aggregate worker CPU count. It configures Zstd mesh compression and
disables result reuse, disk block caching, decompressed page caching,
condition caching, Parquet metadata and statistics caches, and optimizer
history. Iceberg metadata, manifests and OS pages can still warm. Check the
configured values and the subset reported by the server in `summary.json`.

Before timing, the client checks the version, settings, worker metrics and
the planned worker count of an untimed `EXPLAIN` on the pinned MAP table.
It checks for idle coordinator admission and zero held and reserved query
memory on every pod around each attempt. A lost connection, timeout or
uncertain drain stops the sequence. The runner removes its own resources
and records actual pod budgets and image identities in `pod-resources.json`
on successful client completion.

## Timing and evidence

The Java client sends the original SELECT under `EXPLAIN ANALYZE`. This
executes the projection and consumes the query in the engine. A direct
[HTTP SELECT](https://github.com/contrastdata/lakeserve/blob/v0.2.1/docs/http-api.md)
stops reading after 10,000 rows. The timer includes HTTP submission, planning,
execution, report construction and response delivery. Parsing, metrics
probes, artifact writes and startup are outside the timer. The shared
[repetition policy](local-comparison.md#reading-the-results) applies.
Result verification is skipped.

Each successful execution links to its [executed plan](https://github.com/contrastdata/lakeserve/blob/v0.2.1/docs/monitoring.md#explain-output).
Inspect `workerQueryIds`, `participatingWorkers`, `taskCount` and
`exchangeReports` in `executions.jsonl`. A task is a reported worker stage
task. Exchange producers are counted separately. The plan reports operator
metrics but lacks comparable task lifetimes and CPU seconds. These fields
stay null. Large output counts are rounded by the engine. For example,
`outputRowsDisplay` can be `10.00 K` with `rows` null.

Only queries with evidence from at least two distinct workers qualify.
Not every worker needs to receive a file. A coordinator can finish parts
of the plan. Coordinator-only or single-worker execution, incomplete
reports and retries fail the case and exclude it from medians. A join
pruning report with `retried 0, reused 0` is eligible. A positive count
in either field disqualifies the case. A failed
case makes the run exit nonzero. Inspect the linked errors and completed
cases in `summary.json`. Compare only common successful cases.

## SQL coverage

The runner uses unhinted Spark SQL. Q43 binds exploded headers in a CTE
before filtering their fields. The plan lists exclusions in `unsupported`.

The standard fixture has 12 exclusions in two groups.

| Cases | Count | Reason |
|---|---:|---|
| Q29 MAP | 1 | The approximate distinct function does not accept the requested 2% relative error argument. |
| Q37, Q38, Q39, Q40 and Q43 VARIANT | 5 | `try_variant_get` rejects the Spark array or array-of-struct type. |
| Q13 MAP and Q39 MAP, NESTED and MIXED | 4 | The coordinator kept these `UnnestExec` plans. |
| Q16 MAP base | 1 | Iceberg metadata answers `COUNT(*)` without a scan. The numeric case still runs both sums. |
| Q54 MAP sparse | 1 | The coordinator kept the sparse scan with `LIMIT 100`. |

The first six cases have SQL compatibility issues. The remaining six can
execute without multiple workers, so they do not qualify for this comparison.
For opt-in queries, Q77 also uses an unnest plan that stayed on the coordinator.
Q66 and Q67 omit Spark-specific optimizer-off controls. Requests exceeding
the HTTP limit of 1 MiB are excluded without shortening their SQL.

In a five-worker, single-repetition smoke test on the 10,000-event fixture,
107 of 129 standard cases showed multi-worker execution, including Q16 numeric
on four workers. The planner excluded 12 cases. Eight Q17 cases ran on the
coordinator and two Q63 cases used one worker.
Both Q88 cases separately used four workers. File layout and selectivity can
change placement on larger inputs. These checks establish execution coverage
only.

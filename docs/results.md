# Results and validation

## Query results

For the 63-query suite, start with the run's `status.json`,
`query-validation.json` and `case-medians.csv`. Check the input revision,
engine settings, number of observations and validation outcome before comparing
cases. The [analytics guide](local-analytics.md#how-to-read-the-results) explains
the per-run files and timing components. The original 15-query runners have
separate output formats for [Minikube](minikube.md), [GKE Spark](gke.md) and
[Trino](trino.md).

## Compaction results

The Kubernetes runner stores per-job configuration, manifests, status, image
IDs when available and driver logs under `build/results/`. [EMR](emr.md)
uses `build/emr-results/`. Read the measured job's `results.jsonl` together
with `verification.json` for the final verdict and restoration status. A job
that deferred restoration and has no verdict is unverified. A skipped row
check has `validationStatus=skipped` and `validatorsPassed=null`.

```bash
python3 scripts/results/summarize.py build/results
```

By default this writes `build/summary.csv` and, for successful samples,
`build/summary-statistics.csv`. Separate incompatible input snapshots,
versions and hardware before aggregating. The summarizer groups by engine,
strategy, storage backend and validation status. Task counters include
attempts. Peak execution memory measures Spark task allocations and misses
some native memory. Use the [monitoring guide](monitoring.md) for pod metrics.

## Offline verification

`scripts/verify` builds both application JARs and runs the repository and
unit checks. `scripts/verify --integration` adds local Spark tests, including
compaction, validation of fingerprints and file statistics, detection of
modified data and missing metrics, and baseline restoration.

The Spark/Iceberg integration tests use temporary filesystem warehouses and require
neither Docker services nor an object-store emulator. Kubernetes/operator scheduling
remains a separate smoke run.

Restricted offline fallback:

```bash
python3 scripts/checks/check-offline.py
python3 scripts/tests/test-runner.py
```

The fallback compiles against cached APIs and runs self-tests. It does not replace the pinned Gradle build or live cluster validation. The simulated runner test checks engine sequencing, validation-before-restoration, Trino mismatch failures, and cleanup/restoration on failure; it does not exercise real Kubernetes, S3, or Iceberg SQL.

See [Iceberg procedures](https://iceberg.apache.org/docs/latest/spark-procedures/),
the [Spark Operator chart](https://github.com/kubeflow/spark-operator/tree/v2.4.0/charts/spark-operator-chart)
and the [optional Trino validator](dataset.md).

## Resource and resume checks

The [default Comet allocation](../config/resources/default/comet.properties)
reserves 4 GiB driver overhead on top of a 2 GiB heap. An earlier 5 GiB
pod was OOM-killed during wide bin-pack rewrites. Smoke and comparison
presets have their own driver budgets. Check the actual manifest with the run.

A stopped suite can skip already completed sample positions with
`benchmark.completedSequences=1,3,4`. Positions refer to the complete engine list,
repetition count, and alternating-order schedule; keep those and the input
baseline unchanged. Retain the original result artifacts separately and combine
only successful samples with matching configuration. A changed engine
configuration requires repeating that engine's affected samples.

### Resume an interrupted instrumented schedule

Pass `--resume` to `scripts/benchmarks/run-instrumented-comparison.py` with the same config,
engine order, output directory and S3 metric options. Previously recorded cases
are retained; the next case starts only after every prior baseline restoration
is confirmed. Failed benchmarks retain their artifact directory so the runner
can record a successful restore even when the benchmark job throws.
Offline safety checks: python3 scripts/tests/test-comparison-resume.py and
python3 scripts/tests/test-failed-run-restore.py (after building :runner:installDist).

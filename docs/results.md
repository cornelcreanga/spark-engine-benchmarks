# Results and validation

Each job saves its effective config, SparkApplication manifest/status, pod metadata with available image IDs, driver logs, and `results.jsonl` under timestamped `build/results` directories. Results include duration, input-byte throughput, file counts/sizes/percentiles, row counts, content fingerprints, restoration status, and Spark task counters: CPU/run/GC time, shuffle, spill, input/output bytes, and maximum per-task peak execution memory. Counters include task attempts; peak execution memory is not process RSS, and native engines may not expose all work through Spark task metrics.

`python3 scripts/results/summarize.py [RESULTS_DIRECTORY]` writes `build/summary.csv` with pod image IDs and prints sample counts, median/min/max timing, and failures.

`./gradlew build verify` compiles pinned dependencies and runs configuration/manifest and dataset checks. Dataset checks cover all 616 OCSF class/activity combinations, field placement, Spark encoding, 4/16/256 actual Iceberg buckets, skew, UUIDs, one-hour timestamps, and determinism. The real local Spark/Iceberg integration compacts a small OCSF table, validates all rows and statistics, detects a modified promoted column and missing metrics, and restores the baseline.

The Spark/Iceberg integration tests use temporary filesystem warehouses and require
neither Docker services nor an object-store emulator. Kubernetes/operator scheduling
remains a separate smoke run.

Restricted offline fallback:

```bash
python3 scripts/checks/check-offline.py
python3 scripts/tests/test-runner.py
```

The fallback compiles against cached APIs and runs self-tests. It does not replace the pinned Gradle build or live cluster validation. The simulated runner test checks engine sequencing, validation-before-restoration, Trino mismatch failures, and cleanup/restoration on failure; it does not exercise real Kubernetes, S3, or Iceberg SQL.

References: [Iceberg procedures](https://iceberg.apache.org/docs/latest/spark-procedures/), [Spark Operator chart](https://github.com/kubeflow/spark-operator/tree/v2.4.0/charts/spark-operator-chart), [Trino 476 Iceberg](https://github.com/trinodb/trino/blob/476/docs/src/main/sphinx/connector/iceberg.md).

### Wide-schema notes

For the wide OCSF workload, Comet's driver reserves 4 GiB overhead on top of its
heap (a 6 GiB pod with the default 2 GiB driver heap). The earlier 5 GiB limit was OOM-killed while planning/running
the many wide bin-pack rewrites. Executor count, cores, heap, and native memory
budgets remain unchanged. This driver allowance is part of the Comet engine
configuration and recorded with every result.

A stopped suite can skip already completed sample positions with
`benchmark.completedSequences=1,3,4`. Positions refer to the complete engine list,
repetition count, and alternating-order schedule; keep those and the input
baseline unchanged. Retain the original result artifacts separately and combine
only successful samples with matching configuration. A changed engine
configuration requires repeating that engine's affected samples.

### Resume an interrupted instrumented schedule

Pass --resume to scripts/benchmarks/run-instrumented-comparison.py with the same config,
engine order, output directory and S3 metric options. Previously recorded cases
are retained; the next case starts only after every prior baseline restoration
is confirmed. Failed benchmarks retain their artifact directory so the runner
can record a successful restore even when the benchmark job throws.
Offline safety checks: python3 scripts/tests/test-comparison-resume.py and
python3 scripts/tests/test-failed-run-restore.py (after building :runner:installDist).

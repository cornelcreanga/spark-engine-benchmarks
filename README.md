# Lakehouse Benchmarks

An open, reproducible benchmark suite for evaluating lakehouse engines across
query performance, storage efficiency, correctness and interoperability.

Compare Apache Spark, Comet, Gluten/Velox, Trino, Quanton,
[Apache Flink SQL](docs/flink-comparison.md) and [distributed Lakeserve](docs/lakeserve-comparison.md)
on shared Apache Iceberg snapshots. Use the same events to measure how engine choice,
SQL and data layout affect latency, resource use and storage costs.

## Workloads

- **[Lake Analytics](docs/local-analytics.md)** runs 63 queries in 129 standard
  cases and offers [25 opt-in queries](docs/local-analytics.md#opt-in-queries).
  Four event layouts and six join inputs share one hour of synthetic OCSF events.
  The [query catalog](docs/query-catalog.md) explains the SQL and what to measure.
- **[Lake Maintenance](docs/dataset.md#lake-maintenance)** compares Iceberg sort and bin-pack rewrites
  on the same tagged input with OSS Spark, Comet, Gluten/Velox or Quanton.
- **[Lake Streaming](docs/structured-streaming-cdc.md)** checks inserts, updates,
  deletes and post-commit recovery in a bounded local Iceberg v3 stream.
- **[Lake Storage](docs/hardwoodsinglewriter.md)** compares single-threaded
  Hardwood and parquet-mr writers. [Reader diagnostics](docs/reader-diagnostics.md)
  examine column selection and Parquet page reads.
- **[Lake Interop](docs/dataset.md#lake-interop)** checks whether a second engine can read
  rewritten Iceberg data. Compaction runs can include an independent Trino read.

Compaction checks cover row counts, aggregate fingerprints and file statistics.
They run outside the timed interval and can be disabled. Reports should identify
which checks ran and which were skipped. A matching fingerprint alone cannot
establish equality of every record.

Start with a small smoke test. Check the [runner and engine matrix](docs/README.md)
before choosing a deployment. The [roadmap](docs/benchmark-roadmap.md) separates
current workloads from proposed experiments.

## Query timing

Read the [benchmark requirements](benchmark-requirements.md) before adding an engine, running a comparison or interpreting results.

Use Java for new benchmark drivers, clients and result consumers. Keep Python
and PySpark out of the measured path. The [Minikube runner](docs/local-comparison.md)
uses Java from planning through reporting on an existing analytics export.
Run `scripts/benchmarks/local-comparison --help` for the CLI.

Timed queries must produce their projected rows and preserve ordering and
limits. Spark, Comet, Gluten/Velox and Quanton drain internal rows on executors. Trino uses
`EXPLAIN ANALYZE` and counts rows entering the report operator. Lakeserve uses
`EXPLAIN ANALYZE` and requires stage reports from multiple workers. Flink SQL runs
in batch mode and counts projected rows on the TaskManager. Keep result
fingerprints and correctness checks outside the timer. These runs record
verification as skipped. Compare only runs with the same timing contract.
For failed queries, follow the diagnostic links in `summary.json`. If the
driver stopped early, see [diagnosing failures](docs/local-comparison.md#diagnosing-failures).

## Start here

| What you want to do | Read |
|---|---|
| Build, inspect plans, run your first benchmark | [Getting started](docs/getting-started.md) |
| Understand the modules and configuration | [Architecture](docs/architecture.md) |
| Create infrastructure in your own AWS account | [EKS guide](docs/eks.md) |
| Run local Minikube smoke tests | [Minikube guide](docs/minikube.md) |
| Run GKE MAP queries or the OSS analytics S pilot | [GKE guide](docs/gke.md) |
| Compare Trino SELECT queries on the same GKE input | [Trino guide](docs/trino.md) |
| Use an existing Kubernetes cluster | [Kubernetes guide](docs/kubernetes.md) |
| Choose an engine or build a custom image | [Engine guide](docs/engines.md) |
| Configure Quanton and its separate operator | [Quanton guide](docs/quanton.md) |
| Understand synthetic data and compaction | [Dataset and workload](docs/dataset.md) |
| Find a query, its SQL, purpose and checks | [Query catalog](docs/query-catalog.md) |
| Run analytics on the smoke, 50 GiB or 100 GiB profile | [Local lake analytics](docs/local-analytics.md) |
| Compare query engines locally without result checks | [Experimental Minikube timing runner](docs/local-comparison.md) |
| Review Q64–Q88, TPC-DS comparisons and regex experiments | [SELECT proposals](docs/select-benchmark-proposals.md#proposed-analytics-queries) |
| Select lightweight metrics or optional profiling | [Monitoring](docs/monitoring.md) |
| Read, compare and export results | [Results](docs/results.md) |
| Run on EMR instead of Kubernetes | [EMR guide](docs/emr.md), [EMR implementation](emr/README.md) |
| Contribute or work through Codex/Claude | [Contributing](CONTRIBUTING.md), [agent instructions](AGENTS.md) |
| Keep credentials and private data out of Git | [Security](SECURITY.md) |

## Safe first commands

Run from the repository root with Java 17 or 21. Existing data preparation,
calibration, validation and repository checks still use Python 3.11+.
The Gradle wrapper downloads its pinned distribution and public dependencies.

```bash
# Compile the runner and both application JARs; no AWS, Docker or Kubernetes calls.
./gradlew :runner:installDist :jobs-spark40:jar :jobs-spark35:jar

# Render a 1 GiB OSS smoke manifest using example placeholders; no deployment.
scripts/bench plan config/deployments/kubernetes/eks-comparison-smoke.properties config/engines/oss.properties

# Install the pinned scanner and enable staged-content protection for this checkout.
python3 scripts/checks/install-gitleaks.py
scripts/install-hooks

# Offline regression checks; add --integration for local Spark integration tests.
scripts/verify
```

The `plan` output is in `build/plan/` and `build/infrastructure/`.
Placeholders are for offline review; create your own ignored `config/local/` overlay
before provisioning or running. See [Getting started](docs/getting-started.md).

## Repository map

```text
core/                 Configuration loading, validation and common utilities
dataset-generator/    Synthetic OCSF schema and deterministic event generation
benchmarks/           Compaction, snapshot restoration, validation and task counters
comparison/           Java SQL planner, drivers, monitoring and reports
jobs/                 Shared entry point, tests, spark35/ and spark40/ assemblies
runner/               Kubernetes orchestration, image building and collection
hardwoodsinglewriter/ Standalone Java 21 Parquet writer comparison
emr/                  Separate EMR job and runner implementation
config/
  deployments/        Kubernetes/EMR storage and catalog examples
  engines/            Runtime versions, libraries and native flags
  workloads/          Dataset and compaction settings
  resources/          Driver/executor CPU and memory presets
  experiments/        Historical tuning profiles; read their compatibility notes
  profiling/          Explicit opt-in profiling configuration
  local/              Your account/cluster settings; ignored by Git
infrastructure/
  minikube/           Local OSS Spark MAP/VARIANT prototype image
  eks/                Terraform cluster, network, storage and workload IAM
  eks-ebs-scratch/     Optional independently managed EBS scratch experiment
scripts/
  bench, bench-emr     Public benchmark entry points
  infra/              Terraform wrapper, configuration and scratch setup
  benchmarks/         Offline comparison planning and sequential run orchestration
  monitoring/         Lightweight counters and optional detailed collectors
  checks/             Repository checks, secret scanning and native-plan checks
  tests/              Offline tests with fake AWS/Kubernetes commands
  data/               Pinned-schema and public calibration maintenance
  results/            Result aggregation and export
docs/                 Operational guides and shareable benchmark reports
build/                Generated plans, images, logs and results; ignored by Git
```

`jobs/spark35/` and `jobs/spark40/` contain their own assembly definitions and
compile the shared application entry point in `jobs/src/`. Keep generated data and results under `build/`.

## Run sequence

```text
account configuration → Terraform plan/review/apply → Kubernetes bootstrap
→ engine images → prepare input → run compaction → inspect results → tear down compute
```

`scripts/bench` supports `plan`, `provision`, `image`, `prepare`, `generate`, `run`,
`reset`, `validate`, and `validate-trino`. `prepare` reuses compatible tagged input;
`generate` creates input. Timed compaction excludes startup, preparation and validation.
Row validation and monitoring are independent settings. Restore the `benchmark_input`
snapshot between measurements; do not expire it while reusing data.

AWS operations create billable resources. Terraform `plan` reads AWS; the benchmark runner’s `plan` only renders local files.
Explicit apply, bootstrap, image publication and benchmark commands mutate live services. Read the
[EKS lifecycle and teardown instructions](docs/eks.md) before deployment.

## Results and reproducibility

The [Graviton 200 GiB report](docs/reports/graviton-200g-2026-11-20/results.md) contains the
OSS/Comet/Quanton comparison, executor memory budgets and all retained metrics.
Its [anonymized raw metrics](docs/reports/graviton-200g-2026-11-20/metrics.json.gz) are compressed JSON.
Historical configurations live in `config/experiments/`; they are not recommended
defaults, and some require locally built images or explicit profiler setup.

Before sharing a change, follow [Contributing](CONTRIBUTING.md). Never add AWS credentials,
Onehouse values, Terraform state, private calibration data, or generated job logs to Git.

## License

This project is licensed under the [Apache License 2.0](LICENSE). Bundled
third-party resources retain their accompanying licenses and notices.

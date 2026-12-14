# Spark engine benchmarks

A framework for reproducible data-engine benchmarks, starting with Spark and its
accelerated runtimes. The goal is to compare **performance, correctness, and
interoperability** across a growing range of workloads using shared datasets and
explicit configurations:

- **Performance:** execution time, throughput, and resource consumption.
- **Correctness:** for compaction and other workloads that change data, check for
  lost, duplicated, or unexpectedly modified records, and verify that file and
  table metadata agree with the stored data. For queries, compare results against
  the expected output or a reference engine.
- **Interoperability:** check that output remains usable by other engines. For
  example, can Trino read files rewritten by Comet and return the same data, with
  consistent Iceberg statistics and metadata?

Timings alone do not establish correctness or compatibility. Each scenario should
record which checks ran and their outcomes; skipped checks must remain explicit.
The current compaction checks use row counts and aggregate fingerprints, file
statistics checks, and an optional independent Trino read. These provide evidence
within their coverage, rather than proof of compatibility with every reader or
of exhaustive record-by-record equality. See [the dataset and validation
contract](docs/dataset.md) for details. Validation runs outside the measured
compaction interval and can be disabled for performance-focused runs.

Today, the implemented workloads are **Iceberg sort and bin-pack compaction** with
OSS Spark, Apache DataFusion Comet, Apache Gluten/Velox, and Quanton. The framework
creates synthetic OCSF event data, retains an input snapshot, and runs each engine
against the same input. Local [Minikube smoke tests](docs/minikube.md) check MAP/VARIANT conversion,
SELECT correctness, and OSS Spark/Comet compatibility. Minikube timings are local
diagnostics; performance reports come from dedicated benchmark environments.

The intended direction is to support additional engines and benchmark scenarios,
including larger analytical query suites, controlled regex stress tests, change
data capture (CDC) pipelines, and additional
streaming scenarios. Broader workload and engine coverage remains planned; the
[SELECT benchmark proposals](docs/select-benchmark-proposals.md) outline a first
step. The [CDC proposal](docs/cdc-benchmark-proposal.md) designs minute-by-minute
OCSF event enrichment, updates and deletes. New scenarios should define their own
input, correctness checks, and
measurement boundaries while reusing the framework's configuration, deployment,
and reporting capabilities where appropriate.

The [local Structured Streaming CDC smoke](docs/structured-streaming-cdc.md)
applies checkpointed OCSF inserts, updates and deletes to Iceberg v3 using
merge-on-read deletion vectors, including a post-commit recovery test.

The standalone [hardwoodsinglewriter benchmark](docs/hardwoodsinglewriter.md)
compares single-threaded Hardwood and parquet-mr generation from one OCSF MAP
Parquet input. It runs locally without a cluster.

Start with a **small smoke test**. Engine profiles pin different Spark/Iceberg versions
for compatibility; do not assume every profile is a version-matched comparison.

## Start here

| What you want to do | Read |
|---|---|
| Build, inspect plans, run your first benchmark | [Getting started](docs/getting-started.md) |
| Understand the modules and configuration | [Architecture](docs/architecture.md) |
| Create infrastructure in your own AWS account | [EKS guide](docs/eks.md) |
| Run local Minikube smoke tests | [Minikube guide](docs/minikube.md) |
| Run the GKE Standard MAP query benchmark | [GKE guide](docs/gke.md) |
| Compare Trino SELECT queries on the same GKE input | [Trino guide](docs/trino.md) |
| Use an existing Kubernetes cluster | [Kubernetes guide](docs/kubernetes.md) |
| Choose an engine or build a custom image | [Engine guide](docs/engines.md) |
| Configure Quanton and its separate operator | [Quanton guide](docs/quanton.md) |
| Understand synthetic data and compaction | [Dataset and workload](docs/dataset.md) |
| Find a query, its SQL, purpose and checks | [Query catalog](docs/query-catalog.md) |
| Run the 53 queries across event layouts and join inputs | [Local lake analytics](docs/local-analytics.md) |
| Review proposed read and regex benchmarks | [SELECT proposals](docs/select-benchmark-proposals.md) |
| Select lightweight metrics or optional profiling | [Monitoring](docs/monitoring.md) |
| Read, compare and export results | [Results](docs/results.md) |
| Run on EMR instead of Kubernetes | [EMR guide](docs/emr.md), [EMR implementation](emr/README.md) |
| Contribute or work through Codex/Claude | [Contributing](CONTRIBUTING.md), [agent instructions](AGENTS.md) |
| Keep credentials and private data out of Git | [Security](SECURITY.md) |

## Safe first commands

Run from the repository root. Use Java 17 or 21 and Python 3.11+.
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

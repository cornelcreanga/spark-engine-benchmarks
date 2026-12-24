# Architecture and configuration

A local Java runner orchestrates work; application JARs execute inside Spark.
Terraform deployment, preparation, validation and monitoring are outside the timed
compaction procedure. Both Kubernetes and EMR runners share the configuration model.

| Source/project | Responsibility |
|---|---|
| `core` | Config composition/validation, CLI selections, JSON/SQL, result emission |
| `dataset-generator` | OCSF schema, deterministic sessions, physical-size calibration |
| `benchmarks` | Rewrite procedure, baseline restoration, validators and task counters |
| `comparison` | Java plan, lifecycle, timing adapters and reports for the Minikube SELECT comparison |
| `jobs/src/` | Shared Spark driver entry point and local integration tests |
| `jobs/spark35/` (`:jobs-spark35`) | Spark 3.5 / Scala 2.12 assembly definition |
| `jobs/spark40/` (`:jobs-spark40`) | Spark 4 / Scala 2.13 assembly definition |
| `runner` | Kubernetes manifests, engine image building, jobs and metrics lifecycle |
| `emr/jobs`, `emr/runner` | EMR-specific entry point and Steps orchestration |
| `infrastructure/` | Terraform/Kubernetes definitions; not a Gradle wrapper project |

The assembly directories contain their own `build.gradle`. Spark 3.5 compiles the
shared sources against its APIs; Spark 4 uses the shared project dependencies.
Neither application JAR supplies Spark/Scala runtime libraries; the engine image
provides those. Java 17 bytecode requires Java 17+ in that image.

## Configuration roles

```text
config/
  base.properties       Shared framework defaults and default profile selections
  deployments/          Context, registry, storage/catalog, EMR connection examples
  engines/              Distribution, versions, libraries and native runtime flags
  workloads/            Dataset, strategy, compaction and measurement policy
  resources/            CPU, task slots, heap, native memory and overhead presets
  experiments/          Named historical combinations of versions/images/presets
  local/                Ignored account values and user overrides
```

`config.parent` loads first; `config.includes` overlays each named file in order.
`config.workload` selects a workload and `config.resources` selects a preset
directory. The declaring file's own values then apply. Paths resolve relative to
the declaring file, including `dataset.calibration` and `config.overrides`.

For an engine run, composition is:

```text
base + deployment + workload
→ selected engine runtime
→ selected resource preset: common.properties, then <engine>.properties
→ explicit sizing from the site/local config (including inherited local files)
→ optional config.overrides file
```

A historical experiment may select a preset as part of its configuration. An
explicit CLI `--resources DIR` takes precedence over that selection. Known engine
names require a matching allocation file; an unsupported combination fails instead
of silently using the wrong native-memory budget. `Config.forEngine` is the shared
composition boundary; `overlay` alone does not resolve engine resource presets.

Reusable engine files do not contain executor sizing or rewrite strategy. Workloads
contain no CPU/memory assignments. Resource files contain allocation settings only.
A site can still override individual sizing keys directly, with predictable priority.

## Example: your settings win

```properties
# config/local/my-run.properties
config.parent=../deployments/kubernetes/eks-glue.properties
config.workload=../workloads/ocsf-1g-sort.properties
config.resources=../resources/smoke
# Add your account's context, registry, warehouse, service-account role here.
spark.executor.cores=2
spark.executor.memory=5g
# Optional final file for runtime flags or any other explicit overrides:
# config.overrides=my-overrides.properties
```

```bash
scripts/bench plan config/local/my-run.properties config/engines/comet.properties
scripts/bench plan config/local/my-run.properties config/engines/comet.properties \
  --resources config/resources/comparison --strategy binpack
```

CLI paths are repository-root-relative. No behavior depends on a config filename
ending in `-smoke`; the file's selectors or explicit options choose resources.
Changing a strategy does not change input size, engine images or resource budgets.
Native memory and JVM heap are distinct budgets. Quanton's convenience off-heap
ratio changes the effective JVM/native split; verify JVM flags and pod limits in a smoke.

## Execution and output

The control engine prepares/restores `benchmark_input`. Each repetition resets the
baseline, compacts, optionally validates outside the timer, then restores in cleanup.
Changing the dataset fingerprint requires a new table. See [the workload guide](dataset.md).

The workstation flattens the resolved configuration before shipping job properties;
drivers never reopen workstation-only resource/workload/override files. Generated
artifacts go under `build/results/<suite>/<job>/`, including effective properties,
status/manifests, driver logs, results, verification and utilization summaries.
These may contain account metadata or private logs and remain ignored by Git.

Python helpers are grouped under `scripts/infra`, `benchmarks`, `monitoring`, `checks`,
`tests`, `data` and `results`. Keep `scripts/bench` and `scripts/bench-emr` as public
entry points. `scripts/verify` runs offline checks; `--integration` adds local Spark
tests. Terraform and optional EMR build checks are separately documented.

Historical artifacts live in [docs/reports](reports/README.md), separate from guides.
The [experiment index](../config/experiments/README.md) records compatibility limits,
including the private experimental Quanton upstream-Iceberg image.

## Local smoke testing

`scripts/infra/minikube-prototype` is a separate direct-submit adapter for the
single-node [MAP/VARIANT smoke tests](minikube.md). Local measurements are
diagnostics kept under ignored `build/`, rather than published performance reports. It uses the existing generator
JAR and `Config.validateWorkload`, a shared local Hadoop catalog, and Spark
4.1 with Iceberg 1.12, optionally accelerated by Comet 1.2. It does not route local filesystem storage through the
S3/GCS-only Kubernetes runner or require an operator. The Python SELECT runner
uses `QueryMetrics` for lightweight counters and distributed result consumption;
SQL definitions live under `sql/select/`. Retained sorted snapshots are SELECT
inputs rather than being restored to small files before every query.

`scripts/benchmarks/local-analytics.py` runs the [63-query analytics suite](local-analytics.md)
on Spark or Comet in Docker. The default 10,000-event fixture retains ten
Iceberg tables and uses a bounded Python reference. Size S targets 50 GiB of
MAP input, retains MAP and six join tables, and builds the three alternate
event layouts one at a time. It checks results against distributed SQL controls.
For Q49–Q53,
`analytics_pages.py` inspects the Parquet indexes on the sorted MAP snapshot.
The optional [Trino comparison](local-analytics.md#parquet-page-indexes) in
`trino_pages.py` serves just that snapshot's table metadata over isolated
loopback and reuses the Trino SQL translator and fingerprint sink.
The [reader diagnostics](reader-diagnostics.md) use the same local launcher.
Only `--trace-reads` installs the Hadoop `LocalReadTrace` file system for that
Spark process. Its ranges cover local Parquet streams in a single JVM.

The [local comparison](local-comparison.md) reads calibrated
parameters exported by the analytics launcher. It renders SQL for the retained
snapshots and uses the same sampling policy for Spark, Comet, Gluten/Velox, Quanton,
Trino, [Flink SQL](flink-comparison.md) and [distributed Lakeserve](lakeserve-comparison.md).
Preparation runs in Docker. All measurements use one dedicated
Minikube node and the same read-only warehouse mount. Kubeflow manages
the Spark jobs, with the Quanton operator creating its Spark child.
The Java Spark drivers return partition counts from the executed query.
Trino runs a coordinator, one worker and a separate Java client pod that serves
the read-only REST catalog. The client uses the input position count of the
Trino `ExplainAnalyzeOperator`. The isolated `flink-sql` module runs a batch
JobManager, one TaskManager and a Java client using the Iceberg Hadoop catalog.
Lakeserve runs a separate coordinator and multiple Rust workers on the shared
warehouse. Its Java client checks the executed plans for multi-worker placement.
The host runs the Java planner, sampler and report writer. This path skips result verification.

## Standalone Parquet writer benchmark

`hardwoodsinglewriter/` is an optional Java 21 application, separate from the Spark
assemblies. Its [local CLI](hardwoodsinglewriter.md) generates a single OCSF MAP
Parquet input and compares native Hardwood / parquet-mr writers with a common
batched input reader. It uses generator row/schema classes without a Spark session.

## GKE queries

The [GKE query adapter](gke.md) uses a single-zone GKE stack with a retained
REST catalog disk and GCS data. It has two independent workloads.

- `--size smoke` and `--size full` run Q01–Q15 on MAP with matching Spark
  and Iceberg versions for OSS and Comet.
- [`--size analytics-s`](gke.md#analytics-s-pilot) runs the full analytics
  registry on OSS Spark only. It retains all ten tables and uses distributed
  controls. The local and GKE analytics runners share SQL rendering and
  [adaptive repetition and timing](local-analytics.md#adaptive-repetitions-and-timing).

The separate [Trino SELECT adapter](trino.md) renders/deploys Trino coordinator and
workers on existing GKE nodes. It consumes the 15-query MAP suite's saved SQL parameters,
snapshot and expected fingerprints, with explicit dialect translation and a
distributed SQL result sink. `config/engines/trino.json` pins the runtime and
cache policy; it is not a Spark runtime profile for the Java runner. Its pod
budgets match the GKE OSS comparison, while engine concurrency and FileIO
differences remain explicit. Planning is offline; deployment, measurement and
engine removal are separate commands.

## Local Structured Streaming CDC

`scripts/benchmarks/local-cdc.py` stages an allowlist of public runtime/config
files and launches a disposable local Spark container. Its
`run-streaming-cdc.py` job uses the shared OCSF generator and task counters with
a checkpointed file stream and `foreachBatch(MERGE INTO)`. `cdc_model.py` supplies
an independent bounded reference model. The isolated format-v3 target writes
deletion vectors; input, checkpoints, recovery attempts and correctness results
remain under ignored `build/`. See [the executable guide](structured-streaming-cdc.md)
for measurement boundaries and limitations versus the full CDC proposal.

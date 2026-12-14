# Working in this repository

Read `README.md`, then `docs/architecture.md` and the guide for the deployment you
are changing. `CONTRIBUTING.md` describes the offline checks. Commands run from
the repository root. Claude users should read the same instructions via `CLAUDE.md`.

## Scope and entry points

- `scripts/bench`: Kubernetes image/plan/prepare/run/reset/validation CLI.
- `scripts/bench-emr`: separate EMR CLI; see `emr/README.md`.
- `scripts/infra/eks-infra`: Terraform environments and reviewed saved plans.
- `scripts/infra/eks-configure.py`: account-specific local overlay and optional bootstrap.
- `scripts/benchmarks/`: multi-engine planning/orchestration.
- `scripts/monitoring/`: basic collection plus explicit opt-in diagnostics/profiling.
- `config/engines/`: reusable runtime profiles. `config/experiments/`: historical variants.
- Generated artifacts go in `build/`; never treat an old `build/` helper as source code.

## Configuration and benchmark contract

A site config loads `config.parent`, then `config.includes` in order, then its own
properties. These paths resolve relative to the declaring file. Engine runtimes and resource presets are resolved separately. Explicit sizing in
site/local files wins over preset defaults; `config.overrides` applies last. Render a
plan to inspect effective values before running. CLI paths are root-relative.

Keep account IDs, buckets, contexts, registries and private endpoints in ignored
`config/local/`; Terraform inputs in `infrastructure/eks/local/`. Commit only
placeholder examples. Keep Onehouse values outside the repository entirely.

Generation tags a valid input snapshot as `benchmark_input`. Reuse it only when
the dataset fingerprint matches. Never silently regenerate or overwrite a table.
Restore the baseline between engine runs, including failures. Timings cover the
rewrite procedure/commits, not preparation, startup, validation or restoration.
Record Spark/Iceberg versions, actual native coverage, concurrency, memory,
compression and FileIO differences when comparing engines. A successful Spark job
or an enabled native flag is not proof of acceleration.

For future hardware comparisons, match node count, vCPUs per node and executor
CPU limits unless the user explicitly requests a different allocation. Do not
increase node CPU counts to obtain higher network bandwidth; record the network
difference instead. Record physical-core counts and SMT separately, since equal
vCPU counts across x86 and Arm do not imply equal physical-core counts.

## Runtime boundaries

`jobs-spark40` targets Spark 4 / Scala 2.13. The `jobs-spark35` assembly compiles the
shared Java sources for Spark 3.5 / Scala 2.12; it is also used by the historical
Graviton OSS/Comet profiles. Do not bundle Spark/Scala libraries into application
JARs. Quanton needs its own operator and vendor image; default to bundled Iceberg.
The upstream-Iceberg Quanton overlay under experiments is not a supported default.

Keep lightweight metrics enabled independently of validation. Profilers, detailed
node collectors and thread/wall sampling are opt-in; do not enable them silently.
Default to ZSTD for new measurements unless the requested experiment differs.

## Changes and checks

1. Inspect Git status first and preserve unrelated work.
2. Update references and profile inheritance when moving files.
3. Run `scripts/verify` for offline build, tests, config/link checks and secret scan.
   `scripts/verify --integration` adds local Spark integration tests. Neither deploys AWS.
4. For Terraform changes, initialize without a backend in a clean checkout and run
   `terraform validate` and mocked `terraform test`; see `CONTRIBUTING.md`.
5. Update the relevant guide and examples for changed behavior. Keep the README short.

No AWS mutation, cluster start/stop, image publication, real benchmark, Git commit
or push is implied by a source-code cleanup or review. Execute those only when
covered by the user's current authorization; do not request it again when already
given. A cloud benchmark should have a reviewed lifecycle/teardown plan that
preserves reusable data unless the user requested its deletion.

## Secrets and external sharing

Run `python3 scripts/checks/scan-secrets.py` before staging, and
`python3 scripts/checks/scan-secrets.py --staged` before commit. The local hook
installed by `scripts/install-hooks` checks staged blob contents, including
force-added ignored files. Do not bypass a finding by ignoring a whole directory.
Never print secret values in diagnostics, copy vendor values into the project,
or commit Terraform state/plans, raw job logs, private calibration or credentials.
Anonymize raw metrics before sharing. A clean scan reduces risk; it is not proof
that arbitrary text can contain no secret.

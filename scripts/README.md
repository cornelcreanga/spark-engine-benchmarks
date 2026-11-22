# Script entry points

Run all commands from the repository root. `scripts/bench` and `scripts/bench-emr`
are the stable public benchmark interfaces; helpers are grouped by responsibility.

| Directory | Purpose | Live effects |
|---|---|---|
| `infra/` | EKS Terraform wrapper, local config/bootstrap, optional EBS mounts | Explicit apply/destroy/bootstrap/mount commands mutate resources |
| `benchmarks/` | Plan matrix and sequential instrumented comparisons | Plan is offline; comparison submits live jobs |
| `monitoring/` | CPU/memory counters, CloudWatch export, optional node/profiler tools | Reads live resources; setup/profiling helpers can change workloads |
| `checks/` | Config/docs/secret/native-plan checks and pinned scanner installer | No AWS mutations; installer downloads a public tool |
| `tests/` | Fake-command regression tests | Offline; no AWS/Kubernetes calls |
| `data/` | Public schema/calibration maintenance | Downloads public datasets/schema when requested |
| `results/` | Local result aggregation | Reads local artifacts |

`scripts/verify` runs the repository's offline checks; `--integration` adds local Spark
integration tests. `scripts/install-hooks` enables staged secret scanning for this
checkout. See [Contributing](../CONTRIBUTING.md) and [Security](../SECURITY.md).

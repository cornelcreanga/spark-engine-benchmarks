# Contributing

Read [AGENTS.md](AGENTS.md) and [the architecture](docs/architecture.md) first.
Keep changes focused; avoid modifying engine versions or measured resource budgets
as part of a documentation cleanup. Historical experiments are separate from defaults.

## Local setup and checks

```bash
python3 scripts/checks/install-gitleaks.py  # pinned tool, verified publisher checksum
scripts/install-hooks                    # this checkout's staged-content secret gate
scripts/verify                           # build, config/link checks and offline fake-command tests
scripts/verify --integration              # also run local Spark and Flink integration tests
```

Use Java 17 or 21 and Python 3.11+. Gitleaks can instead be installed separately
and selected with `GITLEAKS_BIN`. First-time dependency downloads need network
access, but these checks do not provision cloud infrastructure, publish images or
submit live jobs. Python tests use fake AWS/Kubernetes commands. Keep generated
plans, test fixtures and result files under ignored `build/` or temporary directories.

The quick checks build `:runner:installDist`, `:jobs-spark40:jar`, `:jobs-spark35:jar`, run
`dev.sparkbench.runner.SelfTest`, compile Python, check shell syntax and run all
`scripts/tests/test-*.py` scripts. The integration option also runs local Spark tests and a
loopback Flink cluster with disposable Iceberg tables. Allow several minutes
and a few GiB of free memory.
EMR compilation/dependencies are a separate check: `./gradlew :emr-runner:installDist
:emr-jobs:jar`, using the EMR versions declared in `build.gradle`.

For Terraform changes, use a clean checkout without your local backend override:

```bash
terraform fmt -check -recursive infrastructure
terraform -chdir=infrastructure/eks init -backend=false
terraform -chdir=infrastructure/eks validate
terraform -chdir=infrastructure/eks test
terraform -chdir=infrastructure/eks-ebs-scratch init -backend=false
terraform -chdir=infrastructure/eks-ebs-scratch validate
terraform -chdir=infrastructure/eks-ebs-scratch test
```

Both Terraform suites use mocked providers; no AWS credentials or deployment are
needed. Do not run an actual `apply`, `destroy`, bootstrap or benchmark to test a
source-only change without the user's authorization.

## Project conventions

- Run commands from the repository root; use the public `scripts/bench` entry point.
- Put new reusable engine settings in `config/engines/`, workloads in
  `config/workloads/`, and historical tuning in `config/experiments/` with an index entry.
- Keep private/site values in ignored local overlays. Use documented placeholders
  such as account `111122223333`, `BUCKET` and documentation CIDRs in examples.
- Update relative inheritance, Java subprocess paths, Python imports and docs when
  moving helpers. Run `scripts/checks/check-repository.py` and the relevant tests.
- Format Java with Google Java Format AOSP style. Avoid mixing broad formatting or
  dependency upgrades with functional changes.
- Preserve snapshot restoration and failure handling. A failed engine must not let
  the next engine benchmark an unconfirmed input snapshot.
- Record native fallback and version/upload/resource differences with results.
- Basic metrics are the default. Detailed collection, JFR, thread dumps and profiler
  sampling require an explicit experiment; do not enable them accidentally.

## Before staging and committing

```bash
python3 scripts/checks/scan-secrets.py
# Stage only the intended source, examples, docs and tests, then:
python3 scripts/checks/scan-secrets.py --staged
git diff --cached --check
git diff --cached --stat
```

The hook scans exact staged blobs, so cleaning the working copy alone does not
remove an already staged credential. Ignore rules do not protect an already tracked
or force-added file. See [SECURITY.md](SECURITY.md).

Use separate commits for infrastructure, runner/engine behavior, monitoring,
and documentation/results where practical. Do not commit/push merely because an
agent completed a cleanup; leave a reviewable diff until asked to commit.

## Sharing results

Keep summaries small and explain measurement limits. Anonymize accounts, buckets,
resource IDs, hostnames, endpoints and logs before sharing. Larger numerical exports
can be reproducibly gzip-compressed (`mtime=0`) and linked from the report. Verify
that decompression produces valid JSON and that secret scanning traverses archives.
Raw job logs, Terraform output/state and private calibration are not public artifacts.

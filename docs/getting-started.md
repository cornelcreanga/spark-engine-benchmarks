# Getting started

Run commands from the repository root. For SQL, start with the
[local analytics smoke](local-analytics.md#run-locally) in Docker. For
compaction, follow the OSS walkthrough below. See [the architecture](architecture.md)
before changing profiles.

## Prerequisites

- Java 17 or 21, Python 3.11+, Git and a shell on Linux/macOS.
- Network access to public Gradle/Maven artifacts for the first build.
- Docker, kubectl and Helm 3 for live Kubernetes work.
- AWS CLI v2 and Terraform 1.10+ only if deploying EKS yourself.
- Gitleaks 8.30.1+ for repository secret checks; see [security](../SECURITY.md).
- Quanton additionally needs a license, vendor registry access and a values file
  kept outside the checkout. It uses a separate operator.

## Build and inspect without cloud resources

```bash
./gradlew :runner:installDist :jobs-spark40:jar :jobs-spark35:jar
scripts/bench plan config/deployments/kubernetes/eks-comparison-smoke.properties config/engines/oss.properties
scripts/verify
```

`plan` renders JSON under `build/plan/` and `build/infrastructure/`; it does not
contact AWS, Kubernetes or Docker. Example account/bucket values are placeholders.
`scripts/verify --integration` additionally runs local Spark integration tests and can take
several minutes. Never substitute an `apply` or `provision` command for `plan`
when you only want to inspect configuration.

## First EKS smoke test

Applying the plan starts billable infrastructure. Publishing images, preparing
data and running jobs can add storage and compute charges. First configure
your AWS CLI profile and confirm the target identity.
Replace all example account, IAM role and public CIDR values before planning.
The [EKS guide](eks.md) covers permissions, private networking, quotas and teardown.

```bash
export AWS_PROFILE=benchmark
aws sts get-caller-identity
mkdir -p infrastructure/eks/local/tests
cp infrastructure/eks/examples/personal.tfvars.example infrastructure/eks/local/personal.tfvars
cp infrastructure/eks/examples/tests/oss-smoke.tfvars.example infrastructure/eks/local/tests/oss-smoke.tfvars
# Edit infrastructure/eks/local/personal.tfvars for YOUR account and access.
scripts/infra/eks-infra personal init
scripts/infra/eks-infra personal plan oss-smoke
# Review the saved Terraform plan before the next command.
scripts/infra/eks-infra personal apply oss-smoke
python3 scripts/infra/eks-configure.py personal --bootstrap
```

The OSS-only example does not install Quanton or require vendor credentials.
Create a local workload overlay:

```properties
# config/local/personal-smoke.properties
config.parent=personal-eks.properties
config.workload=../workloads/ocsf-1g-sort.properties
config.resources=../resources/smoke
benchmark.controlEngineConfig=config/engines/oss.properties
# Choose a unique table if you change the dataset contract.
catalog.table=machine_events_ocsf_my_smoke
```

Then build/publish the image, prepare input and run one measured compaction:

```bash
scripts/bench image config/local/personal-smoke.properties config/engines/oss.properties
scripts/bench prepare config/local/personal-smoke.properties
scripts/bench run config/local/personal-smoke.properties config/engines/oss.properties
python3 scripts/results/summarize.py
```

Image publication uses the registry rendered from your Terraform outputs. `prepare`
is safe to repeat for matching input; it does not overwrite a table with a different
fingerprint. The 1 GiB workload sets one repetition and disables row validation. Enable
`validation.enabled=true` in the local overlay when you want the separate OSS check;
Trino validation additionally requires the optional Trino service/configuration.
Basic CPU/memory collection is independent of validation.

Check `results.jsonl`, `verification.json`, driver logs and utilization summaries.
Confirm success, no failed file groups, and baseline restoration before another
engine. For native engines, inspect a smoke physical plan: an enabled flag and a
successful job do not prove that scan/sort/shuffle/write ran natively.

## Add another engine or increase size

Choose from [reusable engine profiles](../config/engines/README.md). Comet, Gluten
and Quanton have different binary compatibility requirements. Build each required
image before running it; Quanton uses the vendor image/operator and a staged job
JAR instead of the normal OSS image build. Follow [Quanton setup](quanton.md).

Use a new local overlay to change dataset size, a unique table name and resource
settings. Select an explicit resource preset and inspect the rendered manifest. Site/local
sizing overrides win over presets; do not mix changed configurations into old averages. Historical tuning configurations are explicitly
separated in [experiments](../config/experiments/README.md).

Keep all benchmark workers in one AZ for comparisons. Retain the input snapshot
for repeated runs, finish metrics collection, then remove the compute/network
resources using the [EKS teardown procedure](eks.md#teardown-and-retained-data).
S3 data, ECR images and independently managed EBS scratch can continue incurring
storage charges after workers stop.

## Other deployment options

Use the [Kubernetes guide](kubernetes.md) for an existing EKS/GKE/other cluster or
[EMR guide](emr.md) for EMR Steps. The [Minikube smoke](minikube.md) is a separate MAP/VARIANT workflow.

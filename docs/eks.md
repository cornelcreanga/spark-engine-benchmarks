# EKS infrastructure and benchmark guide

For a first OSS smoke test, follow [Getting started](getting-started.md). This guide
contains the detailed environment, multi-engine and corporate-account options.
The comparison presets enable basic metrics. Detailed collection is opt-in.

`infrastructure/eks/` creates the AWS benchmark environment using Terraform >=1.10.
The AWS provider is locked in `.terraform.lock.hcl`. The same configuration works
with separate personal/corporate variable files and Terraform workspaces; the
provider rejects credentials for an unexpected account ID. Nothing is deployed by
building, validating, or running the mocked tests.

It creates an EKS control plane with explicit IAM access entries, test-sized
managed EC2 workers, encrypted gp3/io2 worker disks, ECR repositories for
OSS and other selected engines that require local image builds,
a private benchmark S3 bucket, scoped IRSA roles, a Glue database and scoped Glue
permissions, and CNI/DNS/kube-proxy/EBS CSI/Metrics Server add-ons. Glue is the default catalog.
The Spark Operator, namespace and RBAC remain declaratively managed by the
existing Java provisioner. Bootstrap also applies the checked-in gp3 StorageClass.
An optional `catalog_backend="rest-fixture"` deploys a REST catalog and PVC
instead of Glue; that PVC explicitly selects the StorageClass.

For a personal environment, Terraform creates a VPC, public/private subnets across
two AZs, one NAT gateway for worker egress, and an S3 gateway endpoint. Workers
have no public IPs. All benchmark workers use one AZ by default (the first private
subnet, colocated with the NAT for a new VPC); `worker_availability_zone` selects
another configured private-subnet AZ. EKS control-plane subnets retain the required
two-AZ layout. This deliberately uses one NAT for a disposable benchmark,
not a multi-AZ production egress design. For corporate use, supply an existing VPC
and private subnets; their routes, NAT/endpoints and DNS are not modified. Those
subnets must have outbound access for image pulls and AWS APIs, and the local
machine/CI must be able to reach the EKS API. A private endpoint requires VPN or
other private connectivity.

Initial setup (no AWS resources are created):

```bash
export AWS_PROFILE=benchmark
mkdir -p infrastructure/eks/local/tests
cp infrastructure/eks/examples/personal.tfvars.example infrastructure/eks/local/personal.tfvars
cp infrastructure/eks/examples/tests/sort-small.tfvars.example infrastructure/eks/local/tests/sort-small.tfvars
# Edit account ID, region, public API CIDR allowlist, and stable admin IAM role ARN.
# The ARN from sts get-caller-identity is an STS session ARN for SSO: use the full
# corresponding IAM role ARN, including its aws-reserved/sso.amazonaws.com path.
scripts/infra/eks-infra personal init
scripts/infra/eks-infra personal plan sort-small
```

Review the saved plan before creating any paid resources. The example Kubernetes
version is explicit; check availability/support in your chosen region. Add-on
versions use AWS's compatible defaults unless pinned with `addon_versions`.
Cluster upgrades use standard support, avoiding automatic enrollment in paid
extended support. A changing default add-on may appear in a later plan: pin
versions for repeatable environments.

To create and configure the reviewed environment:

```bash
scripts/infra/eks-infra personal apply sort-small
python3 scripts/infra/eks-configure.py personal             # render only; no AWS calls beyond Terraform output
python3 scripts/infra/eks-configure.py personal --bootstrap # configure kubectl/ECR and provision K8s services
```

This writes `config/local/personal-eks.properties` (gitignored) from Terraform
outputs: context, region, ECR registry, bucket, architecture, IRSA annotation and
storage class. It defaults to two benchmark repetitions and disabled verification.
Account settings belong in `local/personal.tfvars` or `local/corporate.tfvars`.
Test hardware belongs in `local/tests/<test>.tfvars`, reusable with either account:
`instance_types`, `node_count`, `node_architecture`, `capacity_type`, and
`node_disk_gib`, `node_disk_type` (gp3/io2), `node_disk_iops`,
`node_disk_throughput_mib` (gp3 only). EBS settings configure the encrypted worker
root volume, which also backs default Spark local/shuffle storage; they do not
change the separate catalog database volume or S3 storage. EC2 EBS bandwidth limits
still apply. Use `test_benchmark_properties` for the corresponding executor,
shuffle and dataset settings; it merges after account `benchmark_properties`.
The rendered runner config records the test name and EC2/EBS configuration in results.

For example, switch the same account environment to a larger test:

```bash
cp infrastructure/eks/examples/tests/sort-large.tfvars.example infrastructure/eks/local/tests/sort-large.tfvars
scripts/infra/eks-infra personal plan sort-large
scripts/infra/eks-infra personal apply sort-large
python3 scripts/infra/eks-configure.py personal
```

The account workspace keeps the cluster/network/bucket while Terraform updates
or replaces workers. Finish running jobs first; replacing workers loses their
local scratch/cache. Run bootstrap again after any catalog/namespace/storage
changes. Saved plans are named `<environment>-<test>.tfplan`; apply the matching
test name. Terraform rejects plans made stale by another apply. Omitting the test
argument uses the account/default hardware under the `baseline` test name.

`benchmark_properties` in the environment's tfvars adds workload/resource overrides;
explicit sizing overrides in site/local files win over the selected resource preset.
Choose per-engine memory splits in `config/resources/` and inspect the rendered plan.
Bootstrap checks the CLI's target account before making changes. Docker's ECR
login token travels over stdin and is not written to repository files.

For corporate use, copy `corporate.tfvars.example` to `local/corporate.tfvars` and
run the same commands with `corporate`. Set `permissions_boundary_arn`, tags,
network IDs, node sizes/count and optionally a bucket KMS key. Its key policy must
allow the benchmark role. `assume_role_arn` applies to the Terraform provider only;
for bootstrap and kubectl use an AWS CLI profile that resolves to the target
account with an IAM principal listed in `admin_principal_arns`. Authentication,
Organizations/SCPs, permissions boundaries, quotas and access to existing network
resources remain account prerequisites; this stack does not change corporate
identity governance.

Each environment uses its own local state workspace. State/plan files and tfvars
are gitignored; keep the state to update/destroy resources. Do not reuse an
environment name across accounts. For shared corporate use, configure an approved
remote backend with locking in a gitignored `infrastructure/eks/backend_override.tf`
and initialize/migrate it before deployment. Isolate state keys by environment;
AWS provider role assumption does not configure credentials for a remote backend.
The lockfile contains provider versions/checksums, not credentials, and is tracked.
For a corporate provisioning role, generate its baseline deployment permissions
from a real reviewed plan using IAM Policy Autopilot, rather than copying an
administrator policy. After `scripts/infra/eks-infra corporate plan`:

```bash
umask 077
terraform -chdir=infrastructure/eks show -json "$PWD/build/eks/corporate-baseline.tfplan" > build/eks/corporate-plan.json
uvx iam-policy-autopilot@latest generate-policies \
  "$PWD/build/eks/corporate-plan.json" --region YOUR_REGION --account YOUR_ACCOUNT_ID --pretty
rm -f build/eks/corporate-plan.json
```

Review that generated policy with your IAM administrators; it is not automatically
uploaded or attached. Plans/state can include sensitive configuration: keep them
on protected storage and out of Git. Use short-lived role/SSO credentials for
provisioning and an approved auditable corporate CI role for shared deployments.

Start with a smoke overlay before generating the full dataset:

```properties
# config/local/personal-smoke.properties
config.parent=personal-eks.properties
config.workload=../workloads/ocsf-64m-sort.properties
config.resources=../resources/tiny
validation.enabled=false
```

```bash
scripts/bench image config/local/personal-eks.properties config/engines/oss.properties
scripts/bench image config/local/personal-eks.properties config/engines/comet.properties
scripts/bench prepare config/local/personal-smoke.properties
scripts/bench run config/local/personal-smoke.properties config/engines/oss.properties config/engines/comet.properties
```

Destroy the benchmark namespace first so its catalog pod/PVC and EBS volume can
be cleaned up while the CSI controller still exists (use the generated context
and namespace, especially if overridden). Wait for the catalog PV/EBS volume to be deleted by CSI before removing AWS infrastructure:

```bash
kubectl --context YOUR_GENERATED_CONTEXT -n spark-bench delete deployment iceberg-rest --ignore-not-found
kubectl --context YOUR_GENERATED_CONTEXT delete namespace spark-bench --wait=true
kubectl --context YOUR_GENERATED_CONTEXT delete storageclass spark-bench-gp3 --ignore-not-found
scripts/infra/eks-infra personal destroy sort-small
```

S3 data and ECR images block deletion by default. To intentionally erase them,
set `force_destroy_data=true`, plan/apply that change, then destroy. Retained EBS
volumes/snapshots, buckets, logs or networking can still incur charges; confirm
cleanup in the resulting Terraform plan and AWS account. Cluster, worker, NAT,
storage and networking costs accrue while resources exist, even between jobs.

Local checks (no AWS credentials required):

```bash
terraform -chdir=infrastructure/eks init -backend=false
terraform -chdir=infrastructure/eks validate
terraform -chdir=infrastructure/eks test
python3 scripts/tests/test-eks-configure.py
```

The Terraform tests use a mocked AWS provider to exercise personal/corporate
networking, account settings, role scoping, access entries and rejection of unsafe
API configuration. They do not replace a real AWS plan and smoke deployment.

### OSS Spark, Comet and Quanton EKS tests

A shared comparison setup is prepared for three independently selectable engines:

| Engine | Spark | Iceberg | Executor allocation |
|---|---|---|---|
| OSS Spark | 4.0.2 | 1.12.0 | 32 GiB heap + 6 GiB overhead |
| DataFusion Comet 1.2.0 | 4.0.2 | 1.11.0 | 4 GiB heap + 30 GiB off-heap + 4 GiB overhead |
| Quanton | 3.5.2 | vendor bundled | 4 GiB heap + 30 GiB off-heap + 4 GiB overhead |

Each uses fourteen five-core executors (38 GiB per executor container), the same
15 GiB driver heap + 3 GiB driver overhead, one repetition and disabled data
verification. The initial suite runs only sort compaction. All engines reuse the
same OCSF table/seed and baseline snapshot; the engine-specific Iceberg versions
are retained for binary compatibility. The [full workload](../config/workloads/ocsf-1t-sort.properties) targets
1 TiB and inherits its distribution from [the OCSF defaults](../config/workloads/ocsf-default.properties).
The smoke overlay selects 1 GiB of input with
one single-core executor and smaller per-process memory budgets. These S3/EKS tests do not have the old
local-filesystem pre-cache stage, so their cache/storage conditions differ from
the earlier Minikube warm-filesystem results.

These tests use the AWS Glue Data Catalog through Iceberg's AWS SDK GlueCatalog
client and the pod's IRSA role. The SDK client supports the metadata-table queries
used by generation/reset; the Glue REST endpoint rejected those nested names in
the first live smoke run. Terraform prepares an isolated Glue
database and scoped table permissions; table data stays in the benchmark S3
bucket. No REST catalog pod or catalog PVC is deployed. The generated settings
use the S3 path for `catalog.warehouse`, the account ID for `glue.id`,
an explicit S3 table location root,
and a separate S3 staging URI for Quanton's JARs. Account-wide Lake Formation
settings are not changed; corporate accounts enforcing Lake Formation may also
need grants for the benchmark role on this database and its tables.

The shared compute example is
`infrastructure/eks/examples/tests/engine-comparison.tfvars.example`: five
`r8id.4xlarge` amd64 workers with 100 GiB encrypted gp3 root/scratch disks,
3000 IOPS and 125 MiB/s. The five machines provide 80 vCPUs and 640 GiB
advertised RAM in total. Executors request 70 CPU slots and 532 GiB; the one
measured driver adds five cores and 18 GiB (75 Spark CPU slots total), with remaining capacity for Kubernetes,
operators and the catalog. Validate actual node allocatable resources/DaemonSet
requests during the first authorized deployment. R8id availability and regional
On-Demand vCPU quotas must also allow the selected fleet.

The default shuffle and full-generation partition counts are 280. Full-test
workers enable `node_local_storage=true`: AL2023 nodeadm configures instance-store
RAID0 and binds kubelet/containerd storage onto local NVMe, so Spark's default
`emptyDir` shuffle/spill uses it. Root disks remain 100 GiB encrypted gp3.
The smoke hardware example leaves local NVMe setup disabled. Durable table data
and metadata remain in S3; local scratch is disposable when workers are replaced.

The full input table is retained in Glue/S3 with the `benchmark_input` snapshot
tag. Each engine restores that baseline; it does not delete or regenerate the
input. Future `prepare` runs reuse the same input when the dataset fingerprint
matches. Cluster/executor sizing and engine choices can change without regenerating
it. Dataset/schema/seed/generator changes require a matching new input instead.
No committed-data expiration rule is installed on the bucket; its lifecycle rule
only aborts incomplete multipart uploads. Explicit cleanup is required to remove
retained input or benchmark outputs. Retention continues to incur S3 storage costs.

EC2 type/count and EBS settings can be changed independently
for a different hardware experiment. Keep `enabled_engines` set to all three;
Quanton is selected for this test; Gluten remains available separately.

Prepare/inspect the three sort-compaction cases entirely locally, with placeholder
account values and no AWS/Kubernetes calls:

```bash
python3 scripts/benchmarks/plan-eks-comparison.py
# Just one engine/strategy:
python3 scripts/benchmarks/plan-eks-comparison.py --engine comet --strategy sort --output build/comet-sort-plan
# Same engines with 1 GiB input and one executor on a single worker:
python3 scripts/benchmarks/plan-eks-comparison.py config/deployments/kubernetes/eks-comparison-smoke.properties --output build/eks-smoke-plans
```

`matrix.json` records case names, profiles, images, Spark versions and actual
container resource budgets alongside the rendered manifests. The planner rejects
unequal container budgets. The manifests are inspection artifacts, not standalone
jobs to apply manually: the runner supplies the per-job ConfigMaps and lifecycle.
No image builds/pushes, job submission or benchmark timing occur in this planner.

The smoke test uses a separate single-worker hardware example:
`infrastructure/eks/examples/tests/engine-comparison-smoke.tfvars.example`.
It fixes the worker group at one `r8id.xlarge` (4 vCPUs, 32 GiB) and uses one
single-core executor plus a single-core driver. The driver has 4 GiB heap + 2 GiB
overhead. Each executor uses 12 GiB: OSS 10+2 GiB; Comet 3 GiB heap + 7 GiB native
+ 2 GiB overhead; Quanton 10 GiB split 70% native + 2 GiB overhead. Smoke uses
the explicit `config/resources/smoke` preset. The composition example selects it
with `config.resources`; the planner also accepts `--smoke`. Filenames do not select behavior.
This fits the current 5-vCPU regional quota and leaves capacity for services. The full
1 TiB test retains five workers and fourteen executors. Both run one sort
compaction per engine without data validation.

For a later smoke deployment, copy that example to
`infrastructure/eks/local/tests/engine-comparison-smoke.tfvars` and select
`engine-comparison-smoke` as the test argument to `scripts/infra/eks-infra`.
Use the generated `personal-comparison-smoke.properties` for its benchmark jobs.
The smoke overlay changes the workload; the selected Terraform test sets the
actual node count. Run the smoke and full configurations sequentially in the
same account workspace, or use separate environments for separate clusters.

For future deployment, copy the hardware example to
`infrastructure/eks/local/tests/engine-comparison.tfvars` and use
`scripts/infra/eks-infra personal plan engine-comparison`. After that plan is separately
authorized/applied, create the site-specific comparison configurations:

```bash
python3 scripts/infra/eks-configure.py personal --comparison
python3 scripts/infra/eks-configure.py personal --comparison --smoke
```

The two files inherit `personal-eks.properties`. The generated
`personal-comparison.properties` selects the 1 TiB workload and comparison
preset. The `personal-comparison-smoke.properties` overlay selects 1 GiB and
the smoke preset. Both require amd64 workers and OSS, Comet and Quanton in
the infrastructure output. Explicit CPU and memory settings inherited from
the site still win over the resource preset. Use a separate child overlay for
local changes so regeneration preserves them. Inspect each engine manifest
before scheduling pods.

Image preparation and real test commands below are for later execution only;
they are not part of the offline checks:

```bash
scripts/bench image config/local/personal-comparison.properties config/engines/oss.properties config/engines/comet.properties
scripts/bench prepare config/local/personal-comparison-smoke.properties
# Each engine separately; each command performs one sort measurement:
scripts/bench run config/local/personal-comparison-smoke.properties config/engines/oss.properties
scripts/bench run config/local/personal-comparison-smoke.properties config/engines/comet.properties
scripts/bench run config/local/personal-comparison-smoke.properties config/engines/quanton.properties
```

For the full 1 TiB suite, prepare `personal-comparison.properties` and pass
`config/engines/oss.properties`, `comet.properties` and `quanton.properties`
to one `scripts/bench run` invocation. This yields three measurements, one sort
compaction per engine, without data validation. Binpack remains available via
runner `--strategy binpack` or planner `--strategy binpack|both`.

Quanton uses its operator-managed Spark 3.5.2 image and bundled Iceberg. Its
34 GiB executor allocation is split using `offHeapRatio=30/34` (4 GiB JVM,
30 GiB native), plus 4 GiB overhead. Follow the [Quanton bootstrap and upgrade guide](quanton.md)
for the external values file, chart version and CRD checks. The licensed
Minikube check covered a small aggregation. Validate EKS access and inspect
the physical plans and fallback logs for each engine on the actual workload.

## Teardown and retained data

Finish all jobs, restore `benchmark_input`, collect results, then remove compute.
A full `scripts/infra/eks-infra ENV destroy TEST` also targets the data bucket and ECR
repositories; their nonempty-data protection intentionally prevents erasure. Do not
use `force_destroy_data=true` when the goal is to retain reusable input/images.

For a disposable benchmark environment, review a compute/network-only destroy plan
using the same workspace and variable files as the deployment:

```bash
export TF_WORKSPACE=personal
terraform -chdir=infrastructure/eks plan -destroy \
  -var-file=local/personal.tfvars -var-file=local/tests/oss-smoke.tfvars \
  -var=environment=personal -var=test_name=oss-smoke \
  -target=aws_vpc.benchmark -target=aws_eip.nat -target=aws_eks_cluster.benchmark \
  -out="$PWD/build/eks/stop-compute.tfplan"
# Review: only compute, workload IAM and project-owned network resources should be deleted.
# The cluster target also covers an existing-network deployment; existing VPC/subnets remain.
terraform -chdir=infrastructure/eks apply "$PWD/build/eks/stop-compute.tfplan"
```

Targeted plans are a deliberate partial teardown, not normal deployment planning.
Review the actual dependency set rather than assuming the example covers every
optional resource. Remove catalog PVCs while the CSI controller still exists if
using the in-cluster REST catalog; Glue has no catalog PVC. Optional independent
EBS scratch needs its own teardown. Check worker instances/volumes, cluster, NAT,
Elastic IPs and project network resources afterward; retain Terraform state to
manage the remaining S3/ECR/Glue resources. S3 data, ECR images and retained volumes
continue to incur storage charges. Confirm bucket/table names and snapshot tags
before reusing input on a later cluster.

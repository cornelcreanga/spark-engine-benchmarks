# Quanton on EKS

Start with the [EKS account and Terraform setup](eks.md). Use the Quanton
test file below when selecting the hardware and engines. For the check
already performed on the current runtime, see [local verification](#what-has-been-verified).

The optional Quanton bootstrap follows the [AWS integration guide](https://quanton.dev/docs/integrations/aws/).
Select `enabled_engines = ["quanton"]` in a test tfvars file; OSS/control remains
available for generating input/restoring snapshots. For a comparison, use e.g.
`["quanton", "comet"]`. ECR repositories are derived from the selected non-vendor
engines; Quanton's runtime images come from Onehouse, not a locally rebuilt image.
Keep previously used engines selected if you want their ECR repositories retained.

```bash
cp infrastructure/eks/examples/tests/quanton-small.tfvars.example infrastructure/eks/local/tests/quanton-small.tfvars
# Plan/review the AWS layer only; this does not install any operators:
scripts/infra/eks-infra personal plan quanton-small
```

The bootstrap order is namespace/RBAC and the Kubeflow Spark Operator, then the
Quanton Operator (pinned Helm chart `2.0.9`, overridable through
`quanton_chart_version`). It watches only the benchmark namespace. The optional
AI agent is disabled by default (`quanton_ai_agent_enabled=false`). The benchmark
service account `spark-bench` uses the existing IRSA role for S3 and Glue, scoped
to that exact namespace/account and cluster OIDC issuer. Driver and executor pods
must use this service account when jobs are submitted; the controller's service
account is not the data-access identity.

Download the appropriate project's `onehouse-values.yaml` from the Onehouse
console and keep it outside this repository, e.g. `~/onehouse-values.yaml`.
Neither Terraform nor the configuration helper reads/parses its contents or puts
them in state/manifests/results. Only Helm receives the external filename during
an explicitly requested bootstrap. Helm stores its release configuration and
Kubernetes Secrets in the cluster, so control access to those namespaces/backups.
The offline tests use placeholder values.

## Upgrading an existing installation

Match the chart to the supplied controller. In the local check, the older
chart lacked permission for the 2.0.9 controller to read its runtime mTLS
Secret. The matching chart provided the required access. Keep the vendor
values external and check any explicit `quanton_chart_version` override.
Bootstrap reads the **applied** Terraform connection, so editing the default
alone leaves existing installations unchanged.

[Helm skips existing CRDs packaged under `crds/`](https://helm.sh/docs/chart_best_practices/custom_resource_definitions/).
Before upgrading a cluster, compare the installed definition with the chart.
The following commands download public definitions and preview differences.

```bash
mkdir -p build/quanton
helm show crds oci://registry-1.docker.io/onehouseai/quanton-operator --version 2.0.9 > build/quanton/crds.yaml
kubectl --context YOUR_GENERATED_CONTEXT diff -f build/quanton/crds.yaml
```

Review any differences with the cluster owner and update the CRD through
the cluster's normal change process. The bootstrap check for `Established`
only confirms that a definition exists and is served.

## Preview and bootstrap

An entirely offline command preview, before any AWS deployment:

```bash
python3 scripts/infra/eks-configure.py personal --plan-bootstrap \
  --connection-file infrastructure/eks/examples/quanton-connection.json.example \
  --onehouse-values "$HOME/onehouse-values.yaml"
```

The example contains placeholder connection settings. This mode prints argument
arrays, validates only the external file path, and does not call AWS, kubectl,
Helm, Terraform, or Docker, or write generated config. `--connection-file` cannot
be combined with `--bootstrap`; actual bootstrap must read applied Terraform
outputs. After a separately reviewed/applied infrastructure plan, the deployment
command would be:

```bash
python3 scripts/infra/eks-configure.py personal --bootstrap \
  --onehouse-values "$HOME/onehouse-values.yaml"
```

This checks the active AWS account, then installs both operators and waits for
the Quanton CRD/controller. It submits no benchmark jobs. Quanton uses
`quantonsparkoperator.onehouse.ai/v1beta2` / `QuantonSparkApplication`, with the
Spark specification nested under `spec.sparkApplicationSpec`.
The [engine profile](../config/engines/quanton.properties) selects Spark 3.5.2
and the image's bundled Iceberg runtime. For a bin-pack run, use
`--strategy binpack`. Do not layer OSS Iceberg 1.12 JARs onto
the vendor image. For Graviton, verify that the selected vendor image publishes
an ARM64 manifest, then use `image.platform=linux/arm64` and
`quanton.arm64RuntimeVerified=true` in an ignored local engine overlay inheriting
`config/engines/quanton.properties`; see
[the Graviton smoke procedure](quanton-graviton-smoke.md).
Job completion alone does not establish native execution: inspect physical plans
and missing-class errors before treating a result as accelerated.

After deployment is explicitly authorized and both operators are ready, choose a
control engine compatible with the worker architecture. The dedicated Graviton
smoke uses Quanton for input preparation and baseline restoration. Mixed-engine
suites can use the OSS control image. The runner rejects builds for the vendor image. The application JAR is built by
`scripts/bench`, then uploaded once per suite to a SHA-256-addressed name under
`catalog.warehouse/.sparkbench/jobs/`. This is setup work, outside compaction timing.
The Spark 3.5 pod downloads it via S3A using AWS SDK v1 Web Identity credentials;
Iceberg S3FileIO uses SDK v2. The generated Glue SDK profile uses an S3
warehouse and sets `quanton.jobsUri` to its staging prefix. Glue REST uses
a catalog ID as the warehouse, so set `quanton.jobsUri` explicitly to a
writable S3 prefix for that profile.
The CLI upload identity needs write permission there, and the pod IRSA role needs
read permission. The Terraform bucket role covers its warehouse prefix.

For the Quanton-only example, create the
[local smoke overlay](getting-started.md#first-eks-smoke-test) using the
generated site configuration. The following commands publish the OSS control
image, prepare the table and submit a live compaction. To include Comet,
also enable its repository and publish its image first.

```bash
scripts/bench image config/local/personal-smoke.properties config/engines/oss.properties
scripts/bench prepare config/local/personal-smoke.properties
scripts/bench run config/local/personal-smoke.properties config/engines/quanton.properties
```

Use `scripts/bench plan ... config/engines/quanton.properties` to render a job
without uploading the JAR or contacting AWS/Kubernetes. It requires a locally
built jobs JAR to compute the artifact hash; `scripts/bench` builds it first.
Spark 3.5 Quanton jobs use the separate `:jobs-spark35:jar` build (Scala 2.12),
leaving the OSS/Comet Spark 4 / Scala 2.13 artifact unchanged.
The submission includes the configured vendor Spark 3.5 image because the operator
requires an image field. The operator selects the licensed runtime; its actual
image/digest is captured in the child `status.json` and `pods.json`. The runner
keeps parent status separately, follows the operator-reported child name, and
collects that child's logs and task results. Failed submissions stop the parent
and child, wait for writer pods to disappear, and only then restore the baseline.
An uncertain cleanup aborts without concurrent restoration. Upload failures never
submit a Quanton resource. The runner does not install/update the vendor operator
or read its credentials as part of benchmark submission.

With the default resource preset, the executor gets 2 GiB heap, 6 GiB
native and 4 GiB overhead. The smoke and comparison presets have
[different allocations](eks.md#oss-spark-comet-and-quanton-eks-tests).
Site settings such as the example's `spark.executor.memory` take precedence.
Check the rendered plan, child spec and JVM flags. Bin-pack requests the
bundled Parquet rewriter. Inspect the physical plan for each measured operation.

## Spark 4.1 for local analytics

[Onehouse lists Spark 3.5 and 4.1 images](https://quanton.dev/faq/).
The operator selects the runtime using `sparkVersion`. The [release notes](https://quanton.dev/releases/)
also describe the Spark 4.1 Iceberg integration. Chart 2.0.9 exposes a
separate `onehouseConfig.quantonSpark4Image` mapping. A read-only registry
check found Linux AMD64 and ARM64 manifests for the configured Spark 4 image.

The [local timing runner](local-comparison.md) requests the 4.1 line with a
Java driver, Scala 2.13 runtime and vendor-bundled Iceberg. Check the actual Spark
and Iceberg versions in the driver results. The requested patch version can
differ from the version in the selected image. The existing EKS compaction
profile continues to use Spark 3.5.2.

On 20 December 2026 the earlier PySpark Minikube driver reported Spark 4.1.0 and
Iceberg 1.11.0 and completed SELECT measurements on the sorted S snapshot.
The [bundled Iceberg JARs](https://quanton.dev/docs/guides/snowflake/) in
`/opt/spark/user-jars/` need explicit driver and executor classpaths.
The local run skipped result checks. Inspect executed plans and native
counters before attributing timings to acceleration.

## What has been verified

On 19 December 2026 a licensed Minikube check on Linux AMD64 used Kubeflow
Spark Operator 2.4.0, the 2.0.9 Quanton chart and controller, and the
`v0.59.2-crowdstrike-al2023` runtime. Spark 3.5.2 grouped 128 generated rows
into four groups and returned the expected counts and sums. Both the parent
and child applications completed, with Velox markers in the run.

This confirms registry access, license initialization and execution for
that configuration. EKS permissions, ARM64 execution, Iceberg compaction
and the [analytics suite](local-analytics.md) were outside this check.
`python3 scripts/tests/test-quanton-runner.py` separately exercises staging
and lifecycle failures with fake AWS and Kubernetes commands.

## Networking and cleanup

For created VPCs, two private `/20` subnets provide pod address headroom
(`private_subnet_newbits=4` with the default `/16` VPC). Outbound HTTPS uses the
NAT; S3 uses the gateway endpoint's AWS default full-access endpoint policy while
IAM still restricts each pod's data access. No vendor inbound API allowlist or
extra inbound ports are added. With corporate networking, arrange DNS and outbound
TCP 443 to the documented Onehouse/image-registry endpoints:
`gwc.onehouse.ai`, `metrics.onehouse.ai`, `dist.onehouse.ai`, Docker Hub and its
image-layer/CDN endpoints. See the vendor's [complete network requirements](https://quanton.dev/docs/prerequisites/network-configuration/).
For restrictive existing S3 endpoint policies, preserve access to the data bucket
and registry layer buckets; this stack does not rewrite corporate endpoint policies.
PrivateLink requires a separately arranged Onehouse endpoint; it is not created
by this example. Keep API access private/VPN or on your own explicit CIDR allowlist.

For cleanup, finish jobs and restore the baseline while both controllers
still run. Follow the [EKS teardown guide](eks.md#teardown-and-retained-data)
for the benchmark namespace and any catalog PVC. Uninstall the Quanton
release before destroying the cluster.

```bash
helm uninstall quanton-operator --namespace quanton-operator --kube-context YOUR_GENERATED_CONTEXT
```

Terraform formatting/validation and mocked tests require no AWS changes. Local
bootstrap tests cover installation order, namespace scope, external secret-file
handling, multiple engines and the no-cloud-command preview.

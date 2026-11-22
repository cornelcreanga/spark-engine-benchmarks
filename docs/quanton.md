# Quanton on EKS: infrastructure preparation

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
Quanton Operator (pinned Helm chart `2.0.7`, overridable through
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
No real vendor credentials are used by the local tests.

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
Spark specification nested under `spec.sparkApplicationSpec` (verified against
the pinned chart; some older documentation uses a different API group).
The benchmark runner supports `config/engines/quanton.properties`; use
`--strategy binpack` for a bin-pack run. The runtime profile declares the vendor Spark 3.5.2 line, use its
bundled Iceberg runtime on the driver/executor classpath, and submit a
`QuantonSparkApplication` rather than an OSS `SparkApplication`. The Onehouse
operator selects the Spark 3.5 runtime for `sparkVersion: "3.5.2"`, as recommended
by Quanton for ARM64 native execution. Do not layer OSS Iceberg 1.12 JARs onto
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
suites can use the OSS control image. Do not build a Quanton image: the runner rejects that operation. The application JAR is built by
`scripts/bench`, then uploaded once per suite to a SHA-256-addressed name under
`catalog.warehouse/.sparkbench/jobs/`. This is setup work, outside compaction timing.
The Spark 3.5 pod downloads it via S3A using AWS SDK v1 Web Identity credentials;
Iceberg S3FileIO uses its separate SDK v2 credentials. Glue's warehouse is a catalog ID rather than a
bucket URI; the configuration helper sets `quanton.jobsUri` to the bucket staging
prefix automatically for Glue. Set it explicitly in hand-authored profiles.
The CLI upload identity needs write permission there, and the pod IRSA role needs
read permission. The Terraform bucket role covers its warehouse prefix.

Future benchmark commands (these upload data/submit jobs; they are not offline checks):

```bash
scripts/bench image config/local/personal-eks.properties config/engines/oss.properties
scripts/bench prepare config/local/personal-smoke.properties
scripts/bench run config/local/personal-smoke.properties config/engines/quanton.properties config/engines/comet.properties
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

The profile requests an 8 GiB executor budget split by Quanton into 2 GiB heap
and 6 GiB native, plus 4 GiB overhead, matching the default 12 GiB OSS/Comet
container budget. Operator settings can affect the effective allocation; inspect
the child spec and logs during the first live smoke run. Bin-pack explicitly
selects the bundled Parquet rewriter. Clustering flags alone do not prove native
sort execution; preserve execution plans with measured results.

`python3 scripts/tests/test-quanton-runner.py` exercises staging and lifecycle failures
using fake AWS/Kubernetes executables. These tests do not establish live vendor
runtime compatibility or native execution; a real EKS smoke run is still needed
when deployment is authorized.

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

For cleanup, stop/delete jobs while both controllers still run and remove the
benchmark namespace/PVC as described above. Then uninstall the Quanton release
before destroying the AWS cluster:

```bash
helm uninstall quanton-operator --namespace quanton-operator --kube-context YOUR_GENERATED_CONTEXT
```

Terraform formatting/validation and mocked tests require no AWS changes. Local
bootstrap tests cover installation order, namespace scope, external secret-file
handling, multiple engines and the no-cloud-command preview.

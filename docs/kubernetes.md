# Kubernetes clusters (EKS, GKE, others)

`config/deployments/kubernetes/kubernetes.properties` is the generic Kubernetes profile: Spark Operator, engine images pushed
to a registry, Iceberg data in object storage, and an in-cluster Iceberg REST catalog. Cloud
specifics live in an overlay whose parent is that file:

| Overlay | Images | Storage | Pod identity |
|---|---|---|---|
| `config/deployments/kubernetes/eks.properties` | ECR | S3 (`S3FileIO`) | EKS Pod Identity, or IRSA via `k8s.serviceAccount.annotation.eks.amazonaws.com/role-arn` |
| `config/deployments/kubernetes/eks-glue.properties` | ECR | S3, catalog: AWS Glue (SDK client; current benchmark default) | as EKS |
| `config/deployments/kubernetes/eks-glue-rest.properties` | ECR | S3, catalog: AWS Glue (Iceberg REST endpoint, SigV4) | as EKS |
| `config/deployments/kubernetes/eks-polaris.properties` | ECR | S3, catalog: existing Polaris (OAuth) | as EKS |
| `config/deployments/kubernetes/gke.properties` | Artifact Registry | Cloud Storage (`GCSFileIO`) | Workload Identity via `k8s.serviceAccount.annotation.iam.gke.io/gcp-service-account` |
| `config/deployments/kubernetes/s3-compatible.properties` | any registry | MinIO, Ceph RGW, ... (`s3.endpoint`, path style) | access keys from the `k8s.credentialsSecret` Secret |

Put real values (context, registry, bucket, identity) in a gitignored overlay under
`config/local/` whose parent is one of these, then use `scripts/bench`:

```bash
scripts/bench provision config/local/my-cluster.properties
scripts/bench image config/local/my-cluster.properties config/engines/oss.properties      # and each engine
scripts/bench generate config/local/my-cluster.properties
scripts/bench run config/local/my-cluster.properties config/engines/oss.properties config/engines/comet.properties
```

With `catalog.service=rest-fixture` (the default here), `provision` deploys Apache's Iceberg REST
catalog image (`apache/iceberg-rest-fixture`, a JdbcCatalog on SQLite) as one pod with a 1 GiB
PVC for its database, a Service at `http://iceberg-rest.<namespace>.svc:8181`, and the same service
account and FileIO settings as Spark (`CATALOG_*` environment variables), so it needs no cloud
catalog service. Table metadata and data files live under `catalog.warehouse` (`s3://` or `gs://`,
matching `storage.backend`). Only drivers call the catalog (table loads and a few commits per
compaction), so it is not on the data path.

External catalogs set `catalog.service=none` and `catalog.uri`; `catalog.property.*` adds REST
client properties (`spark.sql.catalog.<name>.*`):

The shared configuration sets Iceberg S3FileIO multipart upload parts to 128 MiB
(`catalog.property.s3.multipart.part-size-bytes=134217728`). Override this property
in an experiment profile to compare upload part sizes.
The Iceberg Apache HTTP client pool allows 200 connections per client
(`catalog.property.http-client.apache.max-connections=200`).

- **AWS Glue** (`eks-glue.properties`): `https://glue.<region>.amazonaws.com/iceberg`, warehouse =
  the Glue catalog (account) ID, Glue databases as namespaces, and
  `catalog.property.rest.sigv4-enabled=true` with `rest.signing-name=glue`. Requests are signed
  with the pod's AWS credentials, which need Glue catalog/database/table permissions plus S3 on
  the table location; no Lake Formation credential vending is used.
- **Polaris** (`eks-polaris.properties`): with `polaris.credentialSecret`, the driver receives the
  OAuth client credential from that Secret as an environment variable and sets it on the catalog
  at startup, so it never appears in manifests, `job.properties`, or results.

`image.registry` prefixes every `engine.image`; images build for `image.platform` (set it to the
node architecture; Gluten needs `linux/amd64`) and pushed. GCS profiles add
`iceberg-gcp-bundle` to the images. Outputs accumulate in object storage between runs. The
Kubernetes overlays have not yet been run against real clusters, Glue's Iceberg REST endpoint is
untested with the runner's snapshot tagging and restoration, and Comet's native Iceberg scan has
only been exercised on S3.

## Existing infrastructure

To reuse an existing operator, catalog, or namespace, skip `provision` and configure the context,
namespace, `catalog.service=none` with `catalog.uri`/`catalog.warehouse`, and the storage settings
(`storage.backend`, `s3.endpoint`/`s3.region` or `gcs.projectId`). The operator must watch the
benchmark namespace, and the `spark-bench` service account needs the RBAC that `provision` would
create. `k8s.credentialsSecret` injects SDK environment credentials into drivers, executors, and
the in-cluster catalog; omit `s3.accessKey`/`s3.secretKey` to use them. Additional Spark settings go
in `spark.conf.*`. Saved effective configs/manifests contain any configured credentials; use
Secrets and pod identity instead.

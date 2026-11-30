# Deployment examples

`kubernetes/` defines generic Kubernetes, EKS, GKE and S3-compatible storage/catalog
examples. `emr/` defines existing EMR/YARN environments. All values are placeholders;
inherit them from ignored `config/local/` files before a real run.

For EKS, `kubernetes/eks-glue.properties` uses Iceberg's AWS SDK Glue catalog.
`eks-glue-rest.properties` is the separate REST/SigV4 alternative.
The `eks-comparison*.properties` files are offline composition examples selecting
a workload and resource preset; their filenames have no behavioral significance.

Deployment settings identify context, registry, storage and catalog. Engine libraries
belong in `config/engines/`, input/compaction in `config/workloads/`, and resource
budgets in `config/resources/`. Use explicit `config.workload`, `config.resources`
and optional `config.overrides` selectors to compose a run.

`minikube/prototype.properties` is used by the separate direct-submit local adapter
with a node-local Hadoop catalog. See [the Minikube guide](../../docs/minikube.md);
it does not use the generic cloud Kubernetes CLI.

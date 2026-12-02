# GKE Standard query benchmarks

This Terraform stack creates a single-zone GKE Standard cluster, five fixed
`c4-highmem-16-lssd` workers, private networking with Cloud NAT, Artifact Registry,
an optional private image repository, a workload identity, a private GCS bucket and a persistent Iceberg catalog disk.
Use `node_count=1` for the smoke test before scaling to five workers. Spark uses
local-SSD-backed `emptyDir` shuffle; table data and event logs use GCS.

Put account-specific values in ignored `local/site.tfvars`. Review a saved plan
before applying. APIs are enabled declaratively and are not disabled on teardown.
The bucket, catalog disk and image repository have `prevent_destroy`; reusable
input and snapshots must survive compute teardown. Terraform state is private.

Offline checks (use a clean temporary copy without local inputs/state):

```bash
terraform init -backend=false
terraform validate
terraform test
```

After jobs finish, collect local results and scale down/delete driver pods, then
review a targeted destroy plan for the node pool, cluster and NAT/router. Preserve
the bucket, catalog disk, workload identity and repository. For example:

```bash
# First disable Terraform's cluster deletion protection in a reviewed update.
terraform plan -var-file=local/site.tfvars -var=allow_cluster_deletion=true -out=local/arm-stop.tfplan
python3 ../../scripts/infra/gke-apply.py local/arm-stop.tfplan --arm-teardown
terraform plan -destroy -var-file=local/site.tfvars -var=allow_cluster_deletion=true \
  -target=google_container_node_pool.benchmark \
  -target=google_container_cluster.benchmark \
  -target=google_compute_router_nat.benchmark \
  -target=google_compute_router.benchmark -out=local/stop.tfplan
terraform show local/stop.tfplan
python3 ../../scripts/infra/gke-apply.py local/stop.tfplan --teardown
```

These retained disks/images/data have storage charges. Reattach the same catalog
disk when recreating the cluster; do not generate over an existing table. Apply a
new reviewed plan to resume. Never commit local inputs, state, plans or job logs.

GKE can reflect the active pool SSD settings into the removed bootstrap pool
configuration. The cluster ignores bootstrap-only `node_config` and
`initial_node_count` drift; the separate worker-pool resource owns its sizing.
Always use the apply wrapper: a normal scaling plan must not replace the cluster.

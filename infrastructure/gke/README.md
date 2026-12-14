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

For the five-executor C4N comparison, use an ignored variables file overriding
`node_count=2`, `machine_type="c4n-highmem-16-lssd"`, and a GKE version/channel
supporting that hardware. Use that **same variables file** for subsequent plans,
including arming teardown, to avoid accidentally planning a worker-shape change.
The default remains the earlier C4 layout. `node-exporter.yaml` is an explicit
opt-in for read-only OS counters; see the [GKE guide](../../docs/gke.md).

The historical ARM MAP-lookup sweep selected `c4a-standard-32-lssd` with
`network_tier="TIER_1"` and two nodes. It uses six local SSDs per node. Runtime
images must include ARM64 manifests and native libraries; see the
[Q06 sweep](../../docs/gke.md#arm-q06-task-slot-sweep).
Future hardware comparisons must match node count and vCPUs per node, preserving
executor CPU limits. Do not use the historical larger ARM shape to match network
bandwidth; report networking and physical-core/SMT differences separately.

For matched 16-vCPU ARM measurements, select `c4a-highmem-16-lssd` (128 GiB,
four local SSDs) and default networking (`TIER_UNSPECIFIED`). This preserves the
38 GiB worker budgets while fitting three workers on one node. The standard
16-vCPU ARM shape has insufficient RAM for those allocations. Tier_1 networking
is unavailable at this size; keep that difference explicit in comparisons.

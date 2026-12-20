# Monitoring and optional profiling

Standard comparison profiles collect lightweight node/pod CPU and working-set memory.
Detailed node counters and executor profiling described below are opt-in experiments.
They can affect performance; do not mix their results with lightweight measurements
without reporting the instrumentation difference.

## Node and pod utilization

The EKS comparison profiles enable `monitoring.enabled=true` independently of data
validation. Terraform installs the Metrics Server EKS add-on, with 15-second
metrics resolution. The local runner starts a collector for each job, using the
same Kubernetes context and local AWS authentication; no agent is added to Spark
containers and their service-account permissions are unchanged.

Each job's `utilization/` directory contains:

- `samples.jsonl`: timestamped node/pod metrics and identity/resource metadata.
- `utilization.csv`: node and per-container CPU cores, CPU percentages against
  allocatable resources/requests/limits, memory working set and memory percentages.
- `summary.json`: average/max observed CPU and maximum sampled working-set memory
  per node/container, sample coverage and collection status.
- `errors.jsonl` and `collector.log`: missing API permissions, unavailable metrics
  or other collector failures. Missing data is not presented as zero usage.

Node samples include other workloads on the worker; container samples select the
actual Spark application's driver/executors in the benchmark namespace, including
Quanton's reported child application. Memory working set includes JVM and native
allocations, but is not a JVM heap breakdown. Metrics API CPU values are averages
for the reported window; memory maxima are sampled peaks. Duplicate and stale
metric timestamps are excluded from summaries. Short-lived pods can finish before
Metrics Server produces a sample. These files cover the job lifetime, including
startup; procedure-only task counters remain separate. Disk/network utilization
and CPU throttling are not collected by this lightweight monitor.

Set `monitoring.enabled=false` to disable it, or change
`monitoring.intervalSeconds` (default 15). Other Kubernetes deployments need a
working `metrics.k8s.io/v1beta1` API. The local collector identity needs read access
to node/pod metrics and node/pod metadata. The collector persists no pod environment
values or mounted configuration. It runs locally and requires Python 3 and kubectl.

Manual bounded collection for every pod in the benchmark namespace:

```bash
AWS_PROFILE=benchmark python3 scripts/monitoring/monitor-utilization.py \
  --context YOUR_CONTEXT --namespace spark-bench \
  --interval 15 --duration 60 --output build/utilization-check
```

Use `--application ACTUAL_SPARK_APPLICATION_NAME` to select one application.
Historical runs completed before monitoring was enabled cannot be backfilled.

Opt into detailed EKS diagnostics with `monitoring.detailed.enabled=true` in your
local comparison overlay. It is disabled in the standard comparison profile. Install the optional host exporter once per cluster:

```bash
kubectl --context YOUR_CONTEXT apply -f infrastructure/eks/node-exporter.yaml
```

Each job writes `utilization/detailed/counters.jsonl`, `summary.json`,
`report.json`, and `errors.jsonl`. The collector queries kubelet cAdvisor through
Kubernetes node proxy and node exporters through pod proxy using the caller's
existing kubeconfig; it needs `nodes/proxy` and `pods/proxy` read access. No
Prometheus server, public endpoint, new IAM role, or CloudWatch subscription is
required. Missing exporters or unavailable metrics produce partial diagnostics.
The exporter mounts host `/proc` and `/sys` read-only, uses the host network to
observe host interfaces, and has no service-account token or elevated capabilities.
Remove it with `kubectl delete -f infrastructure/eks/node-exporter.yaml`.

Captured counters include container CFS throttled periods/seconds, available
container filesystem/network/pressure counters, host CPU modes (including I/O wait
and steal), disk throughput/IOPS/read and write latency/busy time/queue depth,
host I/O pressure, and network bytes/errors/drops/TCP retransmits. `report.json`
contains average disk await in milliseconds, busy percentage, queue depth and
container throttled-period percentages. CPU throttled seconds can overlap across
threads and must not be interpreted as elapsed job seconds. CPU I/O wait is a
host scheduling statistic; disk busy percentage and latency do not prove disk
throttling. Network counters do not identify time blocked on network operations.
Spark task shuffle-fetch-wait metrics or targeted profiling are needed for that.
Native spill metric coverage varies by engine. Disk device layers (e.g. RAID and
its NVMe members) and pod/container network counters must not be summed together.
Counter deltas exclude resets, duplicate timestamps and gaps over 60 seconds;
short-lived failed executors may have incomplete coverage. Metrics from completed
runs cannot be reconstructed without contemporaneous samples.

For AWS EBS and EC2 I/O-limit checks, use the read-only collector separately.
Replace the example timestamps with the UTC start and end of your own run.
Collect while the worker nodes still exist.

```bash
python3 scripts/monitoring/collect-aws-io.py --context YOUR_CONTEXT --region eu-central-1 \
  --profile benchmark --start 2026-11-16T18:30:00Z --end 2026-11-16T19:03:50Z \
  --output build/eks/cloudwatch-io
```

It saves CloudWatch datapoints and explicitly reports missing series. EBS checks
apply to attached EBS volumes, not the local NVMe scratch used by this benchmark.
The host exporter also attempts to read ENA allowance-exceeded counters through
its ethtool collector; unsupported drivers or denied access are visible in
`node_scrape_collector_success` and must not be interpreted as zero throttling.
The task listener now records shuffle fetch-wait milliseconds and shuffle write
nanoseconds plus local/remote shuffle byte counts. Those fields require a newly
built engine image (or the staged jobs JAR for Quanton); previously built OSS and
Comet images retain their old listener until rebuilt. Native engines may expose
only part of the work through Spark task metrics.

The 200 GiB comparison uses `config/workloads/ocsf-200g-sort.properties`:
a separate retained table, one sort per engine, and no data validation. The
`config/experiments/executor-profiling/` profiles use versioned image tags containing the
expanded task timing listener. Set `benchmark.controlEngineConfig` to the matching
OSS profile so generation and baseline restoration use that image too. The full
Quanton allocation is 34 GiB split 30/34 native (4 GiB heap, 30 GiB native), plus
4 GiB overhead, matching Comet's 38 GiB executor container. The smoke profile
keeps its smaller allocation.

After installing the metrics-server EKS add-on, configure diagnostics with:

```bash
python3 scripts/monitoring/eks-monitoring-setup.py --context YOUR_CONTEXT
```

This installs the node-exporter DaemonSet and sets metrics-server's resolution to
15 seconds. Each job's detailed `coverage.json` records available container
counters and configured CPU limits. Container CPU-usage counters measure native
threads too; their deltas cover only the intervals observed while containers
exist. A missing CFS metric on an unlimited container is unavailable, not zero.

The optional AWS NVMe probe is defined in infrastructure/eks/nvme-metrics.yaml
and installed by the monitoring setup script. It reads the documented nvme amzn
stats counters every 15 seconds. The container needs privileged device access for
NVMe admin reads, mounts only the host /dev read-only, and has no service-account
token. Its packages are installed inside the container; the host is unchanged.
A 1 GiB memory limit accommodates package installation, with a 32 MiB request.

Reports include actual NVMe IOPS/throughput-limit time in seconds and read/write
p50/p95/p99 latency upper bounds from histogram counter deltas. Raw driver
snapshots are saved in nvme-samples.jsonl. Older nvme-cli versions use EBS-prefixed
JSON keys for instance-store statistics too; normalization handles these aliases
while keeping devices separate. Operation times overlap and are not additive job
wall-time components. Confirm both devices on every worker in a live preflight.

Worker network weighting is parameterized by node_bandwidth_weighting (default,
vpc-1 or ebs-1) in the EKS Terraform module. Supported EC2 types can exchange EBS
bandwidth for network bandwidth without changing their CPU, memory, or local NVMe.
The requested setting is included in connection.compute and benchmark provenance.
Always verify `NetworkPerformanceOptions.BandwidthWeighting` on the actual EC2
instances: an observed managed-node-group update accepted the customer launch
template but omitted the option from its generated launch template, leaving
instances at `default`. A successful Terraform/EKS rollout alone is insufficient.

When the account's vCPU quota is fully allocated, set node_update_strategy to
MINIMAL and apply that change before updating the launch-template version. This
makes EKS replace workers without requesting surge capacity. Keep all benchmark
writers stopped during maintenance, then verify the actual EC2 weighting and run
the monitoring preflight before measuring. The retained S3 input is reused.

To compare EBS scratch on existing workers, use the separate Terraform root in
[`infrastructure/eks-ebs-scratch`](../infrastructure/eks-ebs-scratch/README.md).
It attaches configurable encrypted gp3 data volumes without replacing workers.
The default comparison uses two 250 GiB volumes per worker, each 3,000 IOPS and
500 MiB/s; aggregate throughput is still bounded by the instance's EBS allowance.
After reviewing and applying its plan, export its `mounts` output and run
`scripts/infra/eks-ebs-mount.py` with that JSON, the cluster context and an evidence
directory. The helper identifies exact EBS volume serials, mounts separate XFS
filesystems and labels only successfully prepared nodes.

Configure the site benchmark overlay to select the EBS-labeled hosts and mount
both EBS-backed directories as Spark local directories in driver/executor pods.
Confirm `SPARK_LOCAL_DIRS`, hostPath volumes, block-manager directories and
device identities inside the running driver/executors. Local instance-store
storage remains in use for container/runtime files; this comparison redirects
Spark shuffle/spill, not all node I/O. Collect both EBS and instance-store counters
and retain missing metrics as unavailable. Scratch EBS volumes remain billable
until explicitly removed; a worker replacement requires reattachment and mount
verification before it can receive the benchmark node label.

Additional network diagnosis records sampled interface throughput peaks, TCP
retransmissions, resets, timeouts, listen-queue drops and socket gauges. Node
exporter explicitly enables all Tcp/TcpExt fields and sockstat; raw counter deltas
and sampled peak rates are retained alongside averages. Retransmissions per
outbound segment are an indicator, not a packet-loss percentage. Node counters
combine host/pod traffic and cannot identify shuffle versus S3 by themselves.

Set `s3_request_metrics_enabled = true` in the EKS Terraform test variables to
opt into paid CloudWatch S3 request metrics for the `warehouse/` prefix. Verify the
`benchmark-warehouse` metrics configuration on the bucket. These metrics are
prospective and best effort, not a way to recover past requests. Pass
`--s3-bucket BUCKET --s3-filter-id benchmark-warehouse` to
`scripts/benchmarks/run-instrumented-comparison.py` (or `scripts/monitoring/collect-aws-io.py`) to save
GET/PUT/HEAD/LIST/all request counts, bytes uploaded/downloaded, 4xx/5xx errors,
and average/p95/p99 first-byte and total-request latency alongside EC2/EBS data.
Latency sums and sample counts support request-weighted means. Queries round
outward to minute boundaries, so boundary minutes can include traffic outside
the application interval. Missing series remain unavailable. Percentile series are retained per minute;
maximum minute-p99 is not the entire-run p99.

S3 5xx metrics do not isolate 503 SlowDown. The comparison workflow separately
counts matching driver log lines for SlowDown, HTTP503 and S3Exception, explicitly
not unique failed requests or a complete retry count. SDK and native-client
retries can be silent; executor-only messages are not covered by that log scan.
S3 server latency does not include client connection-pool, DNS, TLS or retry
backoff wait. Per-connection RTT and native/SDK retry instrumentation remain
separate follow-up work. No traffic payloads, authorization headers or credentials
are captured by these collectors.

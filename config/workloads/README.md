# Workloads

Workloads define input shape/size, table names, sort/bin-pack strategy, compaction
options and measurement/validation policy. They contain no driver/executor sizing
or cluster credentials. Those belong in `config/resources/` and deployment/local files.

- `ocsf-default.properties`: shared OCSF dataset and compaction contract (30 GiB).
- `ocsf-64m-sort.properties`: tiny 64 MiB smoke overlay.
- `ocsf-1g-sort.properties`: 1 GiB comparison smoke.
- `ocsf-10g-select.properties`: 10 GiB template-based MAP input for the local MAP/VARIANT SELECT prototype.
- `ocsf-analytics-s.properties` targets 50 GiB of compressed MAP input in a separate `analytics_s_v1` namespace. See [running S](../../docs/local-analytics.md#run-the-s-profile).
- `ocsf-analytics-m.properties` targets 100 GiB of compressed MAP input in `analytics_m_v1`. See [running M](../../docs/local-analytics.md#run-the-m-profile).
- `ocsf-analytics-v1.properties` targets 200 GiB in one hour with 14 event classes and 50 customer buckets.
- `ocsf-analytics-1t.properties` uses the same fleet, buckets and sort order at 1 TiB in a separate table.
- `ocsf-analytics-smoke.properties` fixes 640 sessions for the [local Q01–Q63 suite](../../docs/local-analytics.md).
- `ocsf-200g-sort.properties`: retained 200 GiB experiment contract.
- `ocsf-1t-sort.properties`: 1 TiB full comparison.
- `ocsf-emr-200g-sort.properties`: original EMR generation layout.
- `binpack.properties`: strategy-only overlay, reusing the same input.

Use `config.workload=../workloads/FILE` in a local site file, or pass
`--workload config/workloads/FILE` to the runner. `--strategy sort|binpack` changes
only the rewrite strategy, without switching resource profiles or engine images.
Choose a new table when changing the dataset fingerprint. An existing compatible
`benchmark_input` tag is reused; changing the strategy does not regenerate input.

`ocsf-200g-select.properties` targets the reusable MAP-only GKE query input; see
[the GKE guide](../../docs/gke.md).

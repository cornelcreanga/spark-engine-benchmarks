# EMR on EC2

`emr/` is a separate variant for an already-provisioned EMR on EC2 cluster with S3 storage and an existing Polaris catalog and namespace. The Kubernetes benchmark is unchanged. `emr-jobs` compiles the shared job sources against EMR 7.14's Spark 3.5.8 / Scala 2.12. `emr-runner` runs on your workstation and submits each job as an EMR step through the AWS CLI.

```bash
./gradlew :emr-jobs:engineJars           # Iceberg/Comet jars into emr/jobs/build/engine-jars
scripts/bench-emr plan config/local/my-emr.properties config/engines/emr/oss.properties config/engines/emr/comet.properties
scripts/bench-emr generate config/local/my-emr.properties
scripts/bench-emr run config/local/my-emr.properties config/engines/emr/oss.properties config/engines/emr/comet.properties
python3 scripts/results/summarize.py build/emr-results
```

Create an ignored `config/local/my-emr.properties` inheriting `../emr/emr.properties`. Set `emr.clusterId`, `emr.region`, `emr.s3Prefix`, `catalog.uri` (`https://HOST/api/catalog`), `catalog.warehouse` (the Polaris catalog name), and `polaris.credentialUri` in that local overlay; leave public profiles as placeholders. The credential object holds `client_id:client_secret`; the driver reads it from S3 at startup and sets it as session configuration, so it never appears in step arguments. S3 data access uses the cluster's instance profile. The Polaris principal needs table create/write, property, and snapshot/ref management privileges on the namespace (generation creates a tag; restoration uses `set_current_snapshot`).

Each step is a `command-runner.jar` bash script that copies the jobs jar and engine jars from `emr.s3Prefix`, then execs `spark-submit --deploy-mode client` on the primary node. Engine jars are prepended to EMR's driver/executor `extraClassPath` (required by Comet's shuffle manager) instead of replacing it. Each engine ships its own Iceberg runtime (OSS 1.12.0, Comet 1.11.0). The runner refuses clusters that enable EMR's bundled Iceberg (`iceberg-defaults`). Dynamic allocation and AQE are disabled and executor sizes are explicit, overriding EMR's defaults; the EMR profile generates 200 GiB of input and requests twelve 5-core, 19 GiB executors (228 GiB, 60 cores; Comet and Gluten split each into 5 GiB heap and 11 GiB off-heap) plus a 15 GiB client-mode driver on the primary node, which must fit the cluster's YARN containers and primary node. Client mode makes `cancel-steps` stop the application, so a terminal step proves the driver exited before restoration.

The driver copies its stdout to `<run>/driver-stdout.log` under `emr.s3Prefix`, so results do not wait for EMR log delivery. Artifacts mirror the Kubernetes runner (`job.properties`, `step.sh`, `status.json`, `driver.log`, `results.jsonl`, `verification.json`) under `build/emr-results`, plus `cluster.json` with the release label. Trino validation is disabled; the OSS Spark and Iceberg-statistics validators run. "OSS" here means EMR's Spark runtime, so EMR results are not comparable with the local Spark 4 results.

For a smoke input, include `../emr/smoke.properties` from the local overlay and
override all site-specific values in that overlay itself. The run commands require
an existing live cluster; start with the plan and inspect the effective settings.


## S workload for MAP generation and compaction

The EMR CLI uses the shared generator and compaction jobs on Spark 3.5.
For the 50 GiB input, render the plan with the workload override below.
Use the same override for prepare, run, validation and reset. Verify access
to the dedicated `analytics_s_v1` namespace in the chosen catalog first.

```bash
./gradlew :emr-jobs:engineJars
scripts/bench-emr plan config/local/my-emr.properties config/engines/emr/oss.properties \
  --workload config/workloads/ocsf-analytics-s.properties
```

The [61-query analytics workflow](local-analytics.md#run-the-s-profile)
requires a separate Spark 4.1 runner. An EMR compaction run does not create
the derived tables or run those queries.

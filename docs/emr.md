# EMR on EC2

The [EMR runner](../emr/README.md) submits compaction jobs as steps to an
existing EMR on EC2 cluster. It targets EMR 7.14, Spark 3.5.8 and Scala 2.12.
The cluster must have access to S3 and the chosen catalog.

## Choose a deployment and inspect the plan

Create an ignored `config/local/my-emr.properties` overlay. Choose one parent
relative to that file and supply the site-specific values in the overlay.

| Parent under `../deployments/emr/` | Input | Catalog |
|---|---|---|
| [`polaris.properties`](../config/deployments/emr/polaris.properties) | 200 GiB | Existing Polaris namespace |
| [`glue.properties`](../config/deployments/emr/glue.properties) | 200 GiB | Glue REST with SigV4 |
| [`smoke.properties`](../config/deployments/emr/smoke.properties) | 64 MiB | Polaris with smaller YARN allocations |

Set `emr.clusterId`, `emr.region`, `s3.region`, `emr.s3Prefix`, `catalog.uri`,
`catalog.warehouse` and `catalog.namespace`. Choose a distinct table for each
input. For Polaris set `polaris.credentialUri` to an S3 object containing
`client_id:client_secret`. The driver reads it at startup. For Glue set
the account ID as the warehouse and match the signing region to the endpoint.
Grant the instance profile S3 access and arrange catalog permissions for
table creation, commits, snapshot tags and restoration.

```bash
./gradlew :emr-jobs:engineJars
scripts/bench-emr plan config/local/my-emr.properties config/engines/emr/oss.properties config/engines/emr/comet.properties
```

Inspect the generated step scripts under `build/emr-plan/`. For a preview
without site values, pass `config/deployments/emr/polaris.properties` as the
site file to `plan`. Use a configured local overlay for live commands.

## Resources and execution

The [full resource preset](../config/resources/emr/common.properties) requests
12 executors with five cores and 19 GiB each, plus a client-mode driver with
15 GiB heap on the primary node. Dynamic allocation and AQE are disabled.

| EMR engine | Iceberg | Heap | Off-heap | Overhead |
|---|---|---:|---:|---:|
| OSS | 1.12.0 | 16 GiB | 0 | 3 GiB |
| [Comet 1.1.0](../config/resources/emr/comet.properties) | 1.11.0 | 2 GiB | 15 GiB | 2 GiB |
| [Gluten 1.7.0](../config/resources/emr/gluten.properties) | 1.10.0 | 5 GiB | 11 GiB | 3 GiB |

Gluten needs x86 workers and a separate `:emr-jobs:glutenEngineJars` build.
The runner rejects clusters with bundled Iceberg enabled. Each step uses
`command-runner.jar` to stage the application and engine JARs from S3 and
launch `spark-submit --deploy-mode client`. The engine libraries precede
EMR's libraries on the driver and executor classpaths.

## Run on the configured cluster

```bash
scripts/bench-emr prepare config/local/my-emr.properties
scripts/bench-emr run config/local/my-emr.properties config/engines/emr/oss.properties config/engines/emr/comet.properties
python3 scripts/results/summarize.py build/emr-results
```

The driver copies stdout to `<run>/driver-stdout.log` under `emr.s3Prefix`.
The runner writes step scripts, logs, status, results, verification and
`cluster.json` under `build/emr-results/`. With validation enabled, the OSS
control job checks row fingerprints and Iceberg statistics. The EMR runner
does not run Trino validation. Compare runs using the same EMR release,
engine versions and executor budgets. See the [earlier measurements](reports/emr-compaction/findings.md)
for the settings used in that experiment.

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

The [63-query analytics workflow](local-analytics.md#run-the-s-profile)
requires a separate Spark 4.1 runner. An EMR compaction run does not create
the derived tables or run those queries.

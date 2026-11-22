# Quanton Graviton smoke test

Use a single ARM64 worker in one availability zone and the retained 1 GiB OCSF table. Run one sort compaction with no row validation or executor profiling. Preserve driver logs and Spark SQL physical plans, and inspect missing classes and native execution markers separately from job completion.

Use an ignored local engine overlay inheriting `config/engines/quanton.properties`, with `image.platform=linux/arm64`. Before using it, verify that the selected vendor image publishes a `linux/arm64` manifest; `quanton.arm64RuntimeVerified=true` explicitly acknowledges that check. The reusable profile uses vendor-recommended Spark 3.5.2 with image `quanton-operator-release-v0.43.0-al2023`, retaining the Iceberg classpath. The shared application sources are compiled separately against Spark 3.5 / Scala 2.12 in `jobs-spark35`; the vendor image supplies all runtime dependencies. It does not assert that native execution is active.

For the November 18 smoke, the deployment uses one `r8g.2xlarge` in `eu-central-1a`, AL2023 ARM64, a 100 GiB gp3 root disk, one executor with one task slot and a 12 GiB total allocation, and a driver with one CPU and 6 GiB total memory. Glue and the existing S3 input are reused. Prepare and baseline restore use the same ARM64 vendor runtime, so no x86 control image is scheduled on ARM workers.

The external Onehouse values file remains outside the repository. Remove the cluster and network resources after collecting artifacts; retain the input data and results.

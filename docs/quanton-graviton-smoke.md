# Quanton Graviton smoke test

The [current licensed smoke check](quanton.md#what-has-been-verified) ran on AMD64. The current image tag also publishes an ARM64 manifest. A Graviton run is still needed to check the native libraries and compaction plan on that architecture.

Use a single ARM64 worker in one availability zone and the retained 1 GiB OCSF table. Run one sort compaction with no row validation or executor profiling. Preserve driver logs and Spark SQL physical plans, and inspect missing classes and native execution markers separately from job completion.

Use an ignored local engine overlay inheriting the [Quanton profile](../config/engines/quanton.properties) with `image.platform=linux/arm64`. Whenever `engine.image` changes, verify that the new tag publishes a `linux/arm64` manifest before setting `quanton.arm64RuntimeVerified=true`.

The profile requests Spark 3.5.2 with bundled Iceberg. The shared application sources compile against Spark 3.5 and Scala 2.12 in `jobs-spark35`. Check the image digest selected by the operator and verify native execution separately.

## Historical setup from 18 November 2026

That deployment used one `r8g.2xlarge` in `eu-central-1a`, AL2023 ARM64, a 100 GiB gp3 root disk, one executor with one task slot and a 12 GiB total allocation, and a driver with one CPU and 6 GiB total memory. Glue and the existing S3 input were reused. Preparation and baseline restoration used the ARM64 vendor runtime to keep the x86 control image off ARM workers.

For a repeat run, keep the Onehouse values file outside the repository. Remove the cluster and network resources after collecting artifacts and retain the input data and results.

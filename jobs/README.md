# Shared Spark application and assemblies

`src/main/java` contains the shared driver entry point; `src/test/java` contains
local Spark integration tests. Runtime-version-specific builds are defined here:

| Directory | Gradle target | Artifact |
|---|---|---|
| `spark35/` | `:jobs-spark35:jar` | `spark35/build/libs/spark-bench-jobs-spark35.jar` |
| `spark40/` | `:jobs-spark40:jar` | `spark40/build/libs/spark-bench-jobs-spark40.jar` |

Spark 3.5 / Scala 2.12 is used by Quanton and the matching historical OSS/Comet
profiles. Spark 4 / Scala 2.13 is the default OSS/Comet/Gluten line. These are
assembly projects, not separate workload implementations. Spark and Scala are
provided by the selected engine image. The EMR variant has its own assembly under
`emr/jobs` with the EMR release's API dependencies.

`spark40/src/main/java` contains Spark-4-only helpers such as the schema-aware
OCSF Variant converter. These are excluded from the Spark 3.5 assembly.

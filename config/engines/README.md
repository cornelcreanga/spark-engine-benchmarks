# Engine runtime profiles

Engine files define distributions, versions, libraries, plugins and native flags.
CPU/memory allocations are selected separately from `config/resources/`; input size
and sort/bin-pack strategy come from `config/workloads/`. Do not add sizing or
strategy variants to this directory.

- `oss.properties`: Spark 4.0.2 / Scala 2.13 / Iceberg 1.12.0.
- `comet.properties`: Comet 1.2.0, Spark 4.0.2 / Iceberg 1.11.0; native writes requested.
- `gluten.properties`: pinned Gluten/Velox Spark 4 distribution, linux/amd64 only.
- `quanton.properties`: vendor Spark 3.5.2 / Scala 2.12 with bundled Iceberg;
  requires its separate licensed operator and external values file.
- `emr/`: EMR-specific runtime libraries and plugin settings, not Kubernetes images.
- `custom.example.properties`: template for another distribution.

```bash
scripts/bench plan SITE config/engines/comet.properties \
  --resources config/resources/smoke --strategy binpack
```

Version pins express compatibility, not uniform version matching. Record versions,
native coverage, resources and upload differences with every comparison. Comet 1.2
can reject explicit multipart overrides and use JVM writing despite an enabled flag.
The historical Graviton experiment omits those transport properties and records
that difference. Inspect a real smoke plan before claiming native acceleration.

Historical image/tuning combinations are under `config/experiments/`. For EMR use
`scripts/bench-emr` with `config/engines/emr/` rather than the Kubernetes runtime files.

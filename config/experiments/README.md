# Historical benchmark configurations

Experiments combine a named runtime/image selection with an explicit resource
preset. They preserve historical measurements and are not general defaults.
New runs should start with `config/engines/`, `config/workloads/` and `config/resources/`.
Account/credential values still belong in ignored local configuration.

| Directory | Purpose | Limitations |
|---|---|---|
| `graviton-200g-spark35-iceberg111/` | ARM64 Spark 3.5.2 / Scala 2.12 / Iceberg 1.11 comparison and compatibility smoke | Quanton requires a private experimental upstream-Iceberg image |
| `expanded-counters/` | Historical OSS/Gluten images with expanded task counters | Versioned image tags need rebuilding in your registry |
| `executor-profiling/` | OSS/Comet/Gluten images with executor sampling enabled | Explicitly intrusive; see `config/profiling/README.md` |

The Graviton experiment's full profiles select `resources/graviton-comparison`;
its smoke variants select `resources/graviton-smoke`. Use the corresponding 200 GiB
or 1 GiB workload. CLI `--resources` can explicitly replace a selected preset;
record that as a new experiment, not another sample of an old configuration.

See `docs/reports/graviton-200g-2026-11-20/results.md` for the measured results.
The matched Quanton image replaced the vendor Iceberg runtime/AWS bundle with
upstream 1.11.0. There is no automatic builder for this experimental combination.
Use the unmodified vendor image and bundled Iceberg for a first Quanton smoke.
Enabled flags and successful jobs do not prove native acceleration.

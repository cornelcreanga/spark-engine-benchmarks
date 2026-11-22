# Driver and executor resource presets

Resource presets are directories containing `common.properties` and per-engine
memory overrides (`oss.properties`, `comet.properties`, `gluten.properties`,
`quanton.properties`). Native memory is engine-specific; a missing known-engine
allocation is an error, rather than silently using a JVM-only budget.

| Preset | Purpose |
|---|---|
| `default/` | Original small default allocations |
| `tiny/` | Original 64 MiB smoke allocation |
| `smoke/` | One single-core executor, 12 GiB total executor memory |
| `comparison/` | Fourteen five-slot executors, 38 GiB per executor |
| `graviton-comparison/` | Measured 200 GiB ARM comparison: 14 executors, 6 slots, 5 requested CPUs |
| `graviton-smoke/` | One-executor compatibility variant of that ARM comparison |
| `emr/`, `emr-smoke/` | Original YARN allocations, separate from EMR runtime libraries |

Select a preset relative to the declaring configuration:

```properties
config.resources=../resources/smoke
```

Or override it explicitly from the repository root:

```bash
scripts/bench plan SITE ENGINE --resources config/resources/smoke
```

The common allocation loads first, then the selected engine's memory overrides.
Explicit sizing in the site configuration (including inherited local files) wins
last. A final `config.overrides` file can override any setting. Engine-local sizing
is supported for custom local profiles, but reusable `config/engines/` files contain
runtime settings only. Do not put CPU or memory assignments into workloads.

Executor memory normally means JVM heap + enabled Spark off-heap + overhead.
Quanton's `spark.quanton.executor.offHeapRatio` convenience mode instead splits
its configured memory allocation; verify actual JVM flags and pod limits in a smoke.
Task slots (`spark.executor.cores`) and requested Kubernetes CPUs can differ.
Changing any allocation creates a new benchmark configuration; do not mix it into
an old engine average without reporting the change.

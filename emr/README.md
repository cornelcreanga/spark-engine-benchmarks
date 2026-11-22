# EMR implementation

See [the EMR guide](../docs/emr.md) for deployment prerequisites, commands and results.

- `jobs/`: shared workload compiled for EMR's Spark 3.5 / Scala 2.12 runtime, plus
  `EmrMain` and optional executor memory instrumentation.
- `runner/`: local Java orchestration using AWS CLI EMR Steps; the runner does not
  provision an EMR cluster.
- `../config/deployments/emr/`: placeholder deployment settings; runtime profiles
  are in `config/engines/emr/`, with workloads and allocations selected separately.
- `../scripts/bench-emr`: public entry point. Run it from the repository root.

Put real cluster, S3/catalog and credential-object settings in ignored
`config/local/` overlays. Never edit public examples to contain live credentials.
Compile/build operations are local; generate/run/reset/validate commands use the
configured live cluster and require authorization.

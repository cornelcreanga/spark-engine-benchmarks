# Benchmark reports

Historical measurements and anonymized numerical exports are grouped by experiment.
These are result records, not deployment instructions or recommended defaults.
Minikube is used for smoke testing; its generated diagnostics stay under ignored
`build/` rather than being published here.

- [Graviton 200 GiB, November 20, 2026](graviton-200g-2026-11-20/results.md): OSS,
  Comet and Quanton, plus the bundled-Iceberg/larger-heap diagnostic. Its
  [compressed metrics](graviton-200g-2026-11-20/metrics.json.gz) retain all samples.
- [EMR compaction findings](emr-compaction/findings.md): earlier EMR observations.
- [Q15 zero-match late materialization, December 8, 2026](q15-late-materialization-2026-12-08.md):
  one-page OSS Spark, Comet and Trino comparison on matched 16-core ARM nodes.

See [the results guide](../results.md) for current output formats and collection limits.

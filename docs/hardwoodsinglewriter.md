# Lake Storage

The `hardwoodsinglewriter` module compares Hardwood and Apache parquet-mr **Parquet writers** locally.
No Kubernetes, Minikube, Iceberg catalog or AWS resources are used. Java 21+ and
Linux `taskset` are required. Spark SQL classes supply the existing OCSF generator's
row/schema model; no Spark session, executor or distributed write is started.

## Run

From the repository root:

```bash
# Small real writer/reader compatibility check first.
scripts/benchmarks/hardwoodsinglewriter.py --target-bytes 16777216 \
  --input build/hardwoodsinglewriter/smoke-input/ocsf-map.parquet

# Generate one ~1 GiB Parquet input and compare both writers.
scripts/benchmarks/hardwoodsinglewriter.py

# Input preparation only, or reuse the existing fingerprint-matching input later.
scripts/benchmarks/hardwoodsinglewriter.py --generate-only
```

The default target is **1,073,741,824 committed Parquet bytes**, within 5% tolerance,
not 1 GiB of uncompressed records. The input is exactly one Parquet file, using the
existing OCSF event schema: 200 promoted fields, event helpers and
`attributes MAP<STRING,STRING>`. The transient Spark partition bucket is excluded.
The existing process calibration and requested 5% PowerShell override are retained.
There is no partitioning, sorting or Iceberg metadata in this benchmark.

Generation calibrates the row count using completed trial files; it removes only
its own calibration files after success. The input, resolved properties, schema,
source hashes and content SHA-256 are retained under ignored `build/`. A changed
input contract, orphan input, or an existing output is rejected; choose a new path
instead of overwriting it. Keep about 10 GiB free for input, calibration and outputs.

## Comparison contract

- Hardwood **1.1.0.CR1**, parquet-mr **1.18.2**; the Hardwood write API is experimental.
- Both writers: ZSTD level 3, PLAIN values with dictionaries disabled, V1 data pages,
  1 MiB page target, 20,000-row page limit, **10,000,000-row row-group limit**,
  and row-group buffer targets of **512 MiB for Hardwood** and **128 MiB for
  parquet-mr**. The byte target can close a row group before
  its row-count limit is reached.
  Hardwood buffers pre-compression values, whereas parquet-mr includes already
  compressed pages in its buffer accounting. The larger Hardwood target aims for
  comparable output grouping; actual row-group counts and row
  counts are recorded rather than claiming identical physical boundaries.
- One calling thread, one CPU affinity, 6 GiB heap and Serial GC for both engines.
  `HardwoodContext.create(0)` disables Hardwood's worker pool: encoding runs on the
  caller. Merely giving it a one-worker pool would also leave the caller active.
  The JVM still has housekeeping/JIT threads, all constrained to the same CPU.
- Input is decoded by a **common parquet-mr reader** into batches of 256 neutral
  records outside the writer timer. Each writer maps those records into its own
  API inside the timer. Hardwood uses its native row writer; no parquet-mr writer
  shim or fallback is used for Hardwood output.
- File I/O differs: parquet-mr uses Hadoop `RawLocalFileSystem`, without checksum
  sidecars; Hardwood uses its native local `OutputFile`. These API costs are
  included in write timings. Both write ordinary buffered local files.
- `writerSeconds` sums open, batch serialization/submission, encoding/compression,
  I/O and close/final-footer time. This measures the row-writer API and adapters,
  not an isolated encoding kernel. GC during a timed section is included; input
  decoding can still influence heap/cache state. GC triggered during untimed input
  decoding is excluded even if earlier writer allocations contributed. Shared
  schema discovery is excluded from both timers.
- `pipelineSeconds` includes the common input reader/decode and all writing; it
  excludes validation and footer inspection. Neither measure requests `fsync`;
  these are buffered local writes, not durable-storage latency measurements.
- Default: one filesystem warm-up and two measured runs per engine, alternating
  order. Every run uses a **fresh JVM**; the warm-up does not warm measured JVM JITs.
  Results include JVM compilation during writing and are not JMH steady-state results.
- Full ordered content hashes cover every field, including nulls and sorted MAP
  entries. Both libraries read the input and every output independently; results
  must match. Schema and footer row counts are also checked. Validation is outside
  timing and can be disabled explicitly with `--skip-validation`; skipped checks
  are recorded. Lightweight wall-time/file/row metrics only; no profiler.

This is a **writer comparison**, not a Hardwood-versus-parquet-mr parser speed test:
common input decoding is deliberate. Hardwood's parser is used for independent
cross-reader correctness checks. JSON fingerprints preserve all generated scalar
values and MAP entries, but are aggregate cryptographic evidence, not an external
engine interoperability certification.

## Outputs

Each run writes `manifest.json`, `measurements.json`, `summary.json`, `status.json`,
per-JVM logs and output Parquet files to a fresh directory under
`build/hardwoodsinglewriter/runs/`. A success status is written only after all
requested checks finish. `--output`, `--cpu`, `--input`, `--target-bytes`,
`--warmups` and `--repetitions` make the setup explicit. Logs and data stay ignored.

The optional module builds with `./gradlew :hardwoodsinglewriter:installDist`.
The normal Spark application JARs do not depend on or bundle Hardwood.

Primary API references: [Hardwood release source](https://github.com/hardwood-hq/hardwood/tree/v1.1.0.CR1),
[Hardwood writer docs](https://hardwood.dev/dev/), and
[Apache parquet-java](https://github.com/apache/parquet-java).

## Concurrent independent writes

To measure aggregate throughput, use the separate parallel runner with a registered
input and a successful single-writer reference run for that input:

```bash
scripts/benchmarks/hardwood-parallel-writes.py \
  --input build/hardwoodsinglewriter/input-hw512/ocsf-map.parquet \
  --reference build/hardwoodsinglewriter/hw512-20261130 \
  --output build/hardwoodsinglewriter/parallel-16
```

The default is **16 concurrent files per library**, one batch for Hardwood followed
by one for parquet-mr. Each file contains the entire input; 16 copies of a 1 GiB
input produce approximately 16 GiB per batch. Each writer has one calling thread;
Hardwood has zero pool workers per writer. A common reader broadcasts immutable
256-row batches through bounded queues. Writers share one **22 GiB heap with G1**
and use all CPUs in the invoking process's affinity. The full 16-writer OCSF run exhausted a 16 GiB shared heap at the
512 MiB Hardwood buffer setting. A 22 GiB heap completed, with some swapping;
leave room for native buffers and the operating system and inspect the recorded
RSS/swap before drawing scaling conclusions. This differs from the
single-writer fresh-JVM/Serial-GC protocol. The parallel runner has no warm-up or
repeated measurements; it is a throughput experiment, not a steady-state claim.

Batch wall time includes shared input reading/decoding, writer opening, writing
and closing. Per-file writer times exclude waiting for input batches. Output
throughput divides total committed file sizes by batch wall time. GC milliseconds,
Linux peak RSS and end-of-run swap, individual row-group counts and row counts
are retained.
File writes are buffered without an explicit fsync. Validation remains outside
measurement, using both readers and the reference's full ordered content hash.

The runner verifies the input SHA and all previously registered source hashes;
new parallel-runner sources are recorded separately. It never regenerates input.
Allow roughly 22 GiB free disk for a 16-file batch. After both readers validate
every output, the runner deletes **its own derivative Parquet files** before
starting the next library, retaining JSON results, fingerprints, manifests and
logs. A failed batch is marked failed and its files remain for diagnosis. The
input and reference run are preserved. `--writers`, `--heap` and
`--validation-workers` make resource changes explicit; validation defaults to
four threads in a separate 4 GiB JVM after the writing JVM exits.

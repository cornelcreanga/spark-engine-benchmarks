# Minikube smoke testing

For Q01–Q63 on OSS Spark, Comet, Gluten/Velox, Trino and Quanton, use the
[Minikube timing runner](local-comparison.md) on a dedicated
profile. The original 15-query prototype below uses its own profile.

For Q01–Q63 with result checks and the four-layout fixture, use the separate
[local analytics launcher](local-analytics.md). It runs Spark directly in Docker
and leaves this Minikube warehouse untouched.

Use Minikube for smoke testing dataset generation, MAP/VARIANT conversion, SQL
correctness and engine compatibility. Local timings are diagnostic and should not
be published as engine performance comparisons. Generated logs, counters and
summaries stay under ignored `build/`.

This adapter runs OSS Spark **4.1.4** with Iceberg **1.12.0**, directly submitting a
Spark driver pod and one executor, with optional Comet **1.2.0** acceleration. It uses no AWS services, object-store emulator,
or Spark operator. Iceberg's Hadoop catalog and data use the same `/data` hostPath
on the single Minikube node. This is a local prototype, not a shared production
catalog or a cloud storage performance comparison.

The Spark 4 application JAR is compiled against 4.0 APIs. The container
supplies the matching Spark 4.1 and Iceberg runtime.

## Resources and storage

- Minikube profile/context: `sparkbench-prototype`, Docker driver, 10 requested CPUs, 26 GiB RAM.
- The Linux Docker driver recorded the CPU request but did not apply a parent CPU
  quota in this run; the node advertises 16 logical CPUs. Driver/executor pod CPU
  limits enforce the actual benchmark budget. Inspect Docker/cgroups if a node-wide
  cap is required.
- Driver: 2 cores, 4 GiB JVM heap, 1 GiB container overhead.
- OSS executor: one, 5 cores, 15 GiB JVM heap, 3 GiB overhead and five task slots.
- Namespace: `sparkbench`; local shuffle and warehouse storage; ZSTD compression.
- Smoke target: **128 MiB**, selected with `--target-bytes 134217728`. The retained
  prototype profile still describes a 10 GiB MAP input; always pass the smoke-size
  override for smoke testing. The byte target measures committed Parquet files
  within the generator's tolerance. The derived Variant table has the same rows, not a
  separately calibrated byte target. Retained snapshots and spills need additional
  disk space. Allow memory and disk space for the host as well.

Resource settings are in `config/resources/prototype/common.properties`; the
adapter uses them for both Spark settings and the driver pod budget. Keep the
combined allocation within the single node's available resources.

## Run

From the repository root, with Docker, Minikube, kubectl, Java and Python available:

```bash
scripts/infra/minikube-prototype up
scripts/infra/minikube-prototype build

# Separate small tables (25% size tolerance) exercise conversion, sorting and all queries first.
scripts/infra/minikube-prototype run --phase probe --target-bytes 134217728
scripts/infra/minikube-prototype wait
scripts/infra/minikube-prototype status
# Use the printed driver pod name with kubectl logs; wait for success before proceeding.
scripts/infra/minikube-prototype collect
```

`--phase prepare` stops after conversion, sorting and validation; `--phase queries`
reuses both sorted tables. Collection copies the latest run's SQL, plans, timings,
lightweight task counters, checksums and footer evidence into
`build/minikube-prototype/<driver-pod>/`. Driver logs remain ignored local artifacts.
Do not start overlapping runs against these tables. The helper uses an explicit
Kubernetes context on every operation; it does not deploy to the current cloud
context. `minikube start` itself may change the current context.

The driver uses client deploy mode inside a pod; its 4 GiB heap plus overhead is
reserved by that pod. Executors are created by Spark's Kubernetes scheduler. A
headless Service supplies driver connectivity. Port-forward its Service's port
4040 to inspect the live Spark UI.

## Tables, conversion and compaction

- `bench.events.events_map_processmix_ps5_probe_v1`: template-based OCSF generator, 200 promoted fields, five
  helper fields and `attributes MAP<STRING,STRING>`, with `benchmark_input` retained.
- `bench.events.events_variant_processmix_ps5_probe_v1`: the same promoted fields and logical
  attribute values, with native `VARIANT` attributes. The table uses Iceberg format
  version 3; the original map table remains format version 2.
- This workload uses `template-v1`: fixed field selection per synthetic producer,
  event class and activity, with limited correlated optional groups. See
  [field-presence modes](dataset.md#field-presence-modes). It remains synthetic;
  public mapping examples do not establish production frequency distributions.
- Earlier `events_map_10g`, `events_variant_10g` and `events_variant_typed_10g`
  tables remain historical random-sparsity inputs and are never overwritten. The
  previous `events_map_template_10g` / `events_variant_template_10g` pair is also retained.
- Conversion uses `OcsfVariant` and the pinned per-event OCSF schema. Integers and
  epoch-millisecond timestamps become native integers; floating-point fields become
  native doubles; booleans, arrays and objects retain their native categories.
  Schema-defined strings stay strings, including numeric-looking UIDs and text
  that happens to contain JSON. Dotted top-level keys remain literal keys.
- A Spark-4-only JVM converter builds Variant directly, avoiding Python UDFs and
  JSON type guessing. Unknown fields, invalid values and unsupported exact numeric
  ranges fail instead of silently dropping data or reverting to strings.
- The original one-row/string-only table `events_variant_10g` is retained as a
  historical diagnostic and is not reused for the native-type comparison.
- Both tables are rewritten with Iceberg sort compaction in ascending
  `eventtype, cid, sid` order, NULLS FIRST, within the existing hour/customer/event
  bucket partitions. Target output file size is 512 MiB; partitions can be smaller.
- `select_sorted` tags preserve query inputs. Compaction output is deliberately
  retained rather than restored to the small-file baseline before SELECT queries.
- During conversion, a fused source observation counts rows and computes two
  aggregate fingerprints over every promoted column and a schema-aware attribute
  digest. After compaction, a full target scan must match this reference. The
  attribute digest preserves scalar categories, array order and object fields;
  JSON object order and lossless numeric widening do not change it.
- Validation runs outside timed compaction. Conversion timing includes its fused
  source checks. These are probabilistic checks, not exhaustive row-by-row equality.
  The adapter does not run Trino or independent per-file statistics validation.
- Existing sorted input matching the current fingerprint is reused; rerunning this experiment does not rewrite
  or delete the previous map/Variant tables. New Variant output is sorted once.

Existing input is reused only with the expected generator fingerprint. Existing
Variant input must reference the same source snapshot and have a completed input
tag. Incomplete conversion fails without overwriting it. Probe tables have separate
names. Never delete the profile to recover from an application failure without
first deciding whether its retained data is still needed.

## Reader compatibility

The probe exposed `Unsupported variant: shredded typed_value primitive` from
Iceberg 1.12's vectorized reader, even during a metadata-file projection. This
experiment explicitly sets `spark.sql.iceberg.vectorization.enabled=false` for
**both** tables. Shredded storage and typed field extraction remain enabled, but
these results describe the row-reader configuration, not the best possible
vectorized-map performance. Do not silently compare them with a vectorized run.
The probe also checks conversion and compaction round trips before query timing.

## Shredded and residual key queries

Shredding is enabled with `write.parquet.shred-variants=true`. The inference-buffer
property is **unset**, using Iceberg 1.12's normal **100-row default per file**.
The manifest reads this default from the runtime. We do not weaken shredding to
manufacture a residual case.

After compaction the runner reads the footer of every active Variant Parquet file.
It chooses an event-type scope and two populated real OCSF scalar keys:

- Q06 primary count: a key with a physical `typed_value` in **every relevant file**.
- Q06 secondary count: a key with **no** physical `typed_value` in any relevant file.

The probe plans still project the whole Variant object before `try_variant_get`;
physical shredding does not establish query-time field projection or predicate
pushdown. Inspect the saved plans when interpreting the key-search results.

Both map and Variant queries use the same scope, key, value and expected match
count and comparison type. MAP values are cast to that type; VARIANT values are
extracted as that native type. The count is asserted independently of the result fingerprints. Selection fails if a strict pair cannot be found; mixed layouts are never
called fully shredded. `key-selection.json` records scope, keys, values and file
coverage; `variant-footers.json` and `map-footers.json` contain physical schemas
and compressed-byte breakdowns for metadata, residual/typed values, map keys/values,
other columns and row lineage. Q06 evaluates both keys in one query and reports
separate counts; its timing combines shredded/residual work. The keys can differ
in selectivity, so this is not an isolated shredding speedup measurement.

## Query suite and timing

The **15 workloads** in [the registry](../sql/select/README.md) cover aggregation,
top-N, exact distinct counts, join, window, combined attribute lookup, wide filtered
read, regex, selective filtering with and without payloads, a rare PowerShell regex hunt, anti-join, attribute expansion, three-way correlation and an absent-ID probe. The registry
includes a brief query description and feature description for each workload.
Q09/Q10 share a calibrated non-partition predicate; the latter consumes the entire
MAP/VARIANT payload for surviving rows. Selectivity calibration runs outside timing.
Native coverage and late materialization must be established from executed plans
and scan metrics, rather than inferred from the query name.
Q15 adds an independently verified zero-match event-ID predicate while projecting
the complete MAP/VARIANT payload. It records file-bound overlap and rejects
nonempty output; see the [query contract](../sql/select/README.md#zero-match-payload-materialization).

Each query runs against both tables: one warm-up and two measured repetitions.
No explicit DataFrame cache is populated; repeated runs warm OS/storage caches.
The map variant runs first for each query, so order effects remain possible.
This is a quick prototype rather than a randomized comparison study.

A JVM partition sink consumes every result value and returns bounded count/hash
summaries. Its row conversion and hashing are included in query time. The RDD
boundary retains requested sorts, unlike replacing a sorted query with `count()`.
Wide reads compare schema-aware semantic attribute digests, decoding the map
according to OCSF or reading the native Variant object before the sink; wide-read time therefore includes different
normalization work and is not a pure storage-decoding measurement.

Regexes scan `coalesce(process command line, actor process command line)` from
the existing synthetic events, covering process launches and their caused events. No threat fixtures are injected;
a rule can return zero matches. The process join is an hour-bounded PID correlation,
not a complete detection rule with lifecycle/reuse resolution. The activity window
compares consecutive observed minutes and does not fill missing minutes with zeros.

Each query's output fingerprints must agree across repetitions and across tables.
Plans, lightweight executor CPU/run/GC, shuffle, spill and I/O counters are retained.
DataFrame plans can show a pre-final adaptive state; event logs retain runtime
adaptive updates. GC counters are task-summed and can overlap, and peak execution
memory is not the same as the executor JVM heap or pod RSS.
No profiler, thread dumps or wall sampling are enabled. The `wait` command also
collects existing lightweight pod/node CPU and memory metrics every 15 seconds via
metrics-server. It stops collection when the driver finishes. The Spark event log
is retained under `/data/events` on the node for further basic analysis.

## Stop and retain data

```bash
scripts/infra/minikube-prototype stop
```

Stopping keeps node-local tables and results for later prototypes. Deleting the
Minikube profile deletes its warehouse; data is not backed up by `collect` (which
only copies reports). No cluster or data is deleted automatically.

To summarize a completed SELECT run:

```bash
python3 scripts/results/summarize-select.py build/minikube-prototype/SELECT_RUN \
  --output build/minikube-prototype/summary
```

The summary excludes warm-ups and reports per-query timing ranges and mean task
counters. Spark's input-byte counters may not account for every byte read by
Iceberg's local FileIO; do not treat them as the complete physical scan volume.

## Comparing OSS and Comet SELECT runs

The adapter supports `--engine oss` (default) and `--engine comet` for image builds
and submissions. Both use Spark 4.1.4 / Iceberg 1.12.0 and the existing sorted
MAP/VARIANT snapshots. Comet submissions are SELECT-only; prepare datasets with OSS.
This is a separate local experimental overlay: the standard Comet profile remains
pinned to Iceberg 1.11. Comet documents testing through Iceberg 1.11, so the 1.12
combination requires the small compatibility run before full measurements.

```bash
scripts/infra/minikube-prototype build --engine oss
scripts/infra/minikube-prototype build --engine comet
scripts/infra/minikube-prototype run --engine oss --phase queries --target-bytes 134217728
scripts/infra/minikube-prototype wait
scripts/infra/minikube-prototype collect
# Then run the same probe with --engine comet. Probe tables must already be prepared.
```

Keep `--target-bytes 134217728` for smoke runs. Pass `--reference-run` with the completed
OSS run's `/data/results/<driver-pod>` path to reuse its exact SQL and footer/key
selection evidence. Reference status and snapshots must match; Comet outputs must
match OSS fingerprints. Every run also checks MAP/VARIANT result equality and that
input snapshots remain unchanged.

Both executors retain five cores and an 18 GiB container budget. OSS uses 15 GiB
heap + 3 GiB overhead. Comet uses 4 GiB heap + 10 GiB off-heap + 4 GiB overhead,
configured in `config/resources/prototype/comet.properties`. Drivers remain
2 cores / 4 GiB heap + 1 GiB overhead. Shuffle and native spill use ZSTD.

Comet's Iceberg VARIANT reads fall back to Spark; queries that project only promoted
columns can still use a native scan. Saved executed plans, per-execution native
markers and fallback logs document coverage. An enabled plugin does not prove native
execution. Regex compatibility fixtures and two measured result checks remain enabled;
profilers and detailed collectors remain disabled. Footer inspection uses a bulk JVM
helper outside query timings to avoid a Python/JVM call for every physical column.

See [Comet's Variant support](https://datafusion.apache.org/comet/user-guide/1.2/datatypes.html#variant)
and [Iceberg integration](https://datafusion.apache.org/comet/user-guide/1.2/iceberg.html).

For actual execution evidence, copy the completed application's event-log directory
from `/data/events/` (its name is printed in the driver log), then run
`scripts/results/summarize-select-plans.py` on its event files with `--output FILE`.
The offline parser follows the last AQE update and records native scan output-row
counters. It requires the `zstd` command for compressed logs and processes one
Spark application at a time. This distinguishes final executed plans from the
DataFrame plan text, which can retain a pre-final AQE state. Raw event logs stay
under ignored `build/`; share only reviewed summaries.

For engine submissions, `manifest.json` records the actual selected engine and an
allowlisted set of live Spark settings. `driver-pod.json` records the rendered
submission and container budgets. `effective.properties` is the generator/site
configuration; it is not a replacement for those runtime settings because this
adapter applies the engine flags directly to `spark-submit`.

## Measured executable mix and command lengths

Smoke runs target `events_map_processmix_ps5_probe_v1` and
`events_variant_processmix_ps5_probe_v1` through the size override. The retained
10 GiB profile uses `events_map_processmix_ps5_10g` and
`events_variant_processmix_ps5_10g`. Previous template inputs, the small PowerShell stress probe and the interrupted
process-mix preparation remain historical inputs; they are never overwritten.

`config/calibration/public-process-profile.json` retains the existing session/event
calibration but replaces executable selection with all **112 observed basenames**
and per-executable UTF-8 command-length histograms from **20,329 unique process
starts** on four Windows hosts in corrected OpTC's benign 2019-09-19 capture.
The sample is an emulated lab workload, not a production population estimate.
See [the process calibration](dataset.md#measured-process-command-calibration) for
counts, source selection, missing values and reproduction commands.

The generator samples the empirical length histogram conditional on the executable,
including missing command lines. Commands remain synthetic: raw commands, users
and host identifiers are not copied. At larger sampled PowerShell lengths it emits
harmless inline inventory statements; short commands retain the sampled size.
The requested `dataset.powershell.sessionShare=0.05` override makes PowerShell
5% of Windows process sessions. The remaining 95% follow the measured relative
weights after excluding PowerShell. Of PowerShell sessions, 70% use larger inline
commands (2 KiB median, 16 KiB P99, cap near 24 KiB); 30% reference script files.
These PowerShell frequencies and lengths are synthetic stress settings, not
measurements from the endpoint sample. Explicit stress settings take precedence
over the measured PowerShell length histogram.
The source sample contains only one short PowerShell launch; the 5% override is
explicitly requested rather than inferred from that sample. Script-body regex stress
requires a separate workload and must not be presented as measured process telemetry.

Use `run --phase prepare --target-bytes 134217728` for the separate process-mix
smoke test. Keep any generated diagnostics local under `build/`.

Q11 is the [rare PowerShell hunt](../sql/select/README.md#rare-powershell-hunt-and-regex-contract).
All regex fixtures are RE2/J-validated, while actual SQL regex backend coverage
remains engine/version dependent. No threat strings are injected into retained data.

The suite also includes **Q12** (five-minute `NOT EXISTS` anti-join), **Q13**
(lateral MAP/VARIANT key expansion), and **Q14** (three-way process/DNS/network
join after per-identity aggregation). See [query semantics](../sql/select/README.md#anti-join-attribute-expansion-and-multiway-join)
for time boundaries, NULL handling, expansion cost and PID-reuse limitations.

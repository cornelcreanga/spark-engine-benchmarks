# EMR compaction benchmark: Apache Spark vs Comet

Findings from Iceberg `rewrite_data_files` runs on EMR on EC2 (November 2026). All inputs are
the synthetic OCSF dataset from `dataset-generator`, generated with an earlier version that
sampled independent rows across all 86 OCSF classes (since replaced by calibrated sessions, so
new tables differ). Cluster identifiers, buckets, and catalog endpoints are intentionally omitted.

## Setup

- EMR 7.14 (Spark 3.5.8); EMR's bundled Iceberg disabled. OSS: Iceberg 1.12.0. Comet: Comet 1.1.0 with Iceberg 1.11.0, native Iceberg
  scan and native Iceberg write enabled.
- Catalog: Polaris REST, data on S3 (`S3FileIO`).
- Table: OCSF events, partitioned `hours(eventtime), bucket(cid), bucket(eventtype)`; sort
  compaction orders by `eventtype, cid, sid`; target file size 512 MiB.
- Inputs: 207.6 GB (75.1 M rows, 32,247 files) and 1.05 TB (380.1 M rows, 158,230 files).
- Cluster: executors on four r8g.4xlarge task nodes (16 vCPU, 128 GiB, one gp3 volume at
  500 MB/s each); 12 executors of 38 GiB (three per node).
- Every run restores the baseline snapshot afterwards; compaction outputs stay on S3 under old
  snapshots until expired.
- Durations are the `rewrite_data_files` call only. Node CPU, disk, network, and pressure
  figures come from `ExecutorMemoryPlugin` samples (5-10 s) of `/proc`.

## Headline results (1 TiB, zstd shuffle)

| Strategy | OSS | Comet | Speedup | Node CPU, OSS / Comet |
|---|---|---|---|---|
| Sort, 12 x 8 tasks (OSS) vs 12 x 7 tasks (Comet) | 2,476 s | 1,928 s | 1.28x | 148,120 s / 80,046 s (1.85x) |
| Binpack, 12 x 7 tasks | 1,188 s | 772 s | 1.54x | 68,463 s / 33,418 s (2.05x) |
| Binpack, OSS 7 vs Comet 8 tasks | 1,188 s | 597 s | 1.99x | 68,463 s / 34,414 s (1.99x) |

All runs produced identical row counts and no failed rewrite groups. Comet's CPU saving is
about 1.85-2x per byte compacted. Its wall-clock gain is lower for sort because the native sort
spills heavily (below); binpack has no sort and shows the full gain.

## Sort: Comet configurations on 1 TiB (zstd)

| Run | Duration | Disk spill | Node idle | I/O pressure |
|---|---|---|---|---|
| OSS, 8 tasks | 2,476 s | 11 GB | 7% | 1.8% |
| Comet, 8 tasks | 2,039 s | 2,365 GB | 26% | 16.9% |
| Comet, 7 tasks | 1,928 s | 1,801 GB | 32% | 4.5% |
| Comet, 7 tasks, `greedy_unified` pool | 1,918 s | 1,744 GB | 32% | 4.6% |
| Comet, 6 tasks | 2,050 s | 936 GB | 39% | 2.1% |
| Comet, 6 tasks, `spark.comet.batchSize=2048` | 2,110 s | 1,017 GB | 38% | 2.6% |

- 7 tasks per executor is the best trade-off: fewer tasks cut spill but leave more CPU idle.
- Neither the memory pool type nor a smaller batch size changes the spill.
- Executor pools peak at about 18 of 30 GiB in every run; sorting tasks spill well before the
  executor's pool is full.

## Why Comet's sort spills

- DataFusion 55.1 (used by Comet 1.1.0) reserves about 2x each buffered batch before sorting
  (`get_reserved_bytes_for_record_batch_size` in `sorts/sort.rs`: "sorted copies ... will use
  more memory than the original record batch"). A task spills once buffered data reaches about
  half of its allowance.
- Each allocation must also be granted by Spark's off-heap execution memory, which caps a task
  at roughly its share of `spark.memory.offHeap.size` across running tasks. Native sort
  out-of-memory errors in the step logs were Spark refusals, not Comet pool refusals.
- The rows are wide (200 top-level columns, a 4 KB payload, an attributes map), so Arrow batches
  are large (an estimated 50-80 MB per 8,192-row batch).
- Spill is very sensitive to sort-task size. 1 TiB output files are 15-25% larger than at
  200 GiB (median 523 vs 443 MB), and spill per input byte rose about 8x (Comet 7: 45 GB on
  200 GiB with lz4, 72 GB with zstd, 1.8 TB on 1 TiB).
- Spark's sort spilled far less in the same containers (0-11 GB): it sorts compact binary rows
  plus a pointer array, without a 2x reservation.

Comet needs much more memory per task than Spark to stop spilling on these rows: with 6 GB of
off-heap per task (5 tasks per 38 GiB executor) it spilled 3 GB at 200 GiB, against 45 GB at
4.3 GB per task (7 tasks).

## Bottlenecks

- 200 GiB, lz4 shuffle, 5 tasks: OSS about 60% CPU, Comet half idle and
  latency-bound (neither disk, network, nor CPU saturated). More tasks per executor helped
  Comet: 7 tasks 324 s vs 5 tasks 392 s on 200 GiB.
- 1 TiB, zstd shuffle, 8 tasks: OSS fully CPU-bound (92% busy, 26% CPU pressure), as in
  production. Comet idle 26-39% depending on spill.
- About 60-65% of Comet's idle CPU fell in the first 90 s (planning and the sort's sampling
  pass) and the last 45 s (tail of file groups); 200 GiB runs exaggerate this.
- zstd level 3 shuffle cut shuffle bytes from about 2.8x to 1.5x input for OSS and took load off
  the disks on 1 TiB; on 200 GiB, where disks were not the bottleneck, it made Comet 11% slower.

## Memory sizing for Comet (5-8 tasks per 38 GiB executor)

| Measure | Peak |
|---|---|
| JVM heap used | 0.9-2.1 GiB |
| Comet pool reserved | 7-20 GiB of 30 GiB |
| Native memory not tracked by the pool | 1.5-2.3 GiB at 5 tasks; 2.1-3.6 GiB at 8 tasks on 200 GiB; up to 5.3 GiB at 8 tasks on 1 TiB |
| Direct buffers (with `noPreferDirect`) | 0.5-3.0 GiB |
| RSS, sort | 12-30 GiB |
| RSS, binpack | 5.6-7.8 GiB |

- Untracked native memory and direct buffers live outside the heap and the pool: the overhead
  must cover them when the pool is full. 5 GiB overhead was sufficient at 7-8 tasks (the
  1 TiB 8-task peak of 5.3 GiB fit in unreserved off-heap); YARN memory checks never killed an
  executor.
- The heap is mostly idle: 3 GiB is enough.
- Recommended for sort: 7 tasks per 38 GiB executor, 3g heap + 30g off-heap + 5g
  overhead, default `fair_unified` pool, zstd shuffle.
- Binpack needs far less memory per task (under 8 GiB RSS per 8-task executor).

## Comet on EMR: issues found and fixes

- EMR sets `parquet.preread.footer.enabled` in the Hadoop configuration. Comet 1.1.0 refuses its
  native Iceberg write when any `parquet.*` Hadoop key other than
  `parquet.hadoop.vectored.io.enabled` is set, and silently falls back to the JVM writer.
  `EmrMain` now drops configured prefixes (`emr.dropHadoopConfPrefix`) before planning.
- Throttled instance-metadata (IMDS) calls failed JVM S3 multipart uploads at 60 concurrent
  tasks; `AWS_METADATA_SERVICE_TIMEOUT=10` on executors fixed it (the SDK in the Iceberg AWS
  bundle has no NUM_ATTEMPTS setting).
- `spark.comet.batchSize` below 8192 breaks `CometConf` initialization on executors in 1.1.0
  (apache/datafusion-comet#6286, fixed after 1.1.0). Preloading `CometConf$` at executor start
  works around it; the batch-size change gave no benefit and was reverted.
- Iceberg's `shuffle-partitions-per-file` makes Comet fall back for the write:
  `OrderAwareCoalesce` is not supported, so its output is not Arrow and `IcebergWrite` runs on
  the JVM. Sort, shuffle, and scan stay native.
- Spark's task CPU metric misses Comet's native runtime threads (`tokio-rt-worker`, 49-68% of
  Comet's process CPU); use node-level CPU when comparing engines.
- Related upstream issues: #7197 and #7088 (fair_unified per-consumer limits, fixed after
  1.1.0), #6196 (native shuffle writer buffers not charged to the pool), #7240 (native Iceberg
  write falls back on Iceberg 1.12), #5649 (production-quality native Iceberg writes epic).

## Runner changes made during these runs

- `ExecutorMemoryPlugin` (EMR jobs): every 5-10 s per executor, RSS, heap, direct buffers,
  process CPU by thread name, process I/O, node CPU/disk/network, and pressure-stall counters,
  plus Comet's native memory log lines, printed as `EXECUTOR_MEMORY` JSON in `driver.log`.
  Thread CPU only counts threads alive at each sample, so it undercounts short-lived threads.
- `scripts/bench-emr` runs under `caffeinate -ims`; idle sleep broke AWS request signing and
  the runner cancelled a 70-minute step.
- Step-status polling retries for about ten minutes instead of cancelling the step on one
  failed request.
- Generation can resume an interrupted, untagged table with the same input fingerprint
  (`dataset.resume=true`); a dropped Polaris commit request failed a 1 TiB generation midway.

## Open questions

- OSS was not tuned past 8 tasks per executor for sort, or past 7 for binpack.
- Why spill per byte grows so much from 200 GiB to 1 TiB (likely the sort-task size threshold
  effect above; not confirmed).
- Whether zstd shuffle itself increases Comet's sort spill (72 vs 45 GB, one run each).
- Local NVMe (r8gd, about 15% more per node than r8g plus gp3 at us-east-1 list prices) for
  shuffle and spill was not tested.

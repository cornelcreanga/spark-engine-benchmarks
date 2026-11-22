# Spark, Comet and Quanton: 200 GiB sort-compaction benchmark on AWS Graviton

The benchmark compacted the same synthetic OCSF dataset using Iceberg’s sort-based `rewrite_data_files` procedure.

- **Infrastructure:** 5 × `r8gd.4xlarge`, one Availability Zone; 80 vCPUs total, local NVMe scratch storage.
- **Execution:** 14 executors, each requesting 5 CPUs with 6 concurrent task slots; no CPU limits.
- **Driver:** 5 CPUs, 15 GiB heap + 3 GiB overhead.
- **Software:** Spark 3.5.2; Comet 1.2.0; Quanton v0.43.0.
- **Input:** approximately 200 GiB across 23,922 Parquet files, with roughly 200 top-level fields plus a map.
- **Configuration:** Glue catalog, ZSTD compression, 512 MiB target output files.
- **Measurement:** sort-compaction time only. Lightweight CPU/memory sampling and Spark counters; no intrusive profiling or row validation. The input snapshot was restored between runs.

## Results

| Engine/configuration | Run 1 | Run 2 | Average |
|---|---:|---:|---:|
| OSS Spark, Iceberg 1.11.0 | 416.12 s | 416.90 s | **416.51 s** |
| Comet, Iceberg 1.11.0 | 229.09 s | 241.14 s | **235.12 s** |
| Quanton, upstream Iceberg 1.11.0 | 555.05 s | 554.01 s | **554.53 s** |
| Quanton, bundled Iceberg, larger JVM heap | 528.33 s | — | **528.33 s** |

Comet took **43.6% less time than OSS Spark**, equivalent to a **1.77× speedup**. The Quanton diagnostic run improved by **4.7%** over its previous average.

## Executor memory settings

| Configuration | JVM heap | Off-heap | Overhead | Total per executor |
|---|---:|---:|---:|---:|
| OSS Spark | 32 GiB | Not explicitly allocated | 6 GiB | **38 GiB** |
| Comet | 4 GiB | 29 GiB | 6 GiB | **39 GiB** |
| Quanton, upstream Iceberg | 4 GiB | 29 GiB | 6 GiB | **39 GiB** |
| Quanton, bundled Iceberg diagnostic | 8 GiB | 25 GiB | 6 GiB | **39 GiB** |

The diagnostic used Quanton’s bundled **Iceberg `1.5.2-INTERNAL-0.16`**. Its earlier configuration experimentally replaced the bundled Iceberg runtime and AWS bundle with upstream 1.11.0, retaining the vendor integration JAR.

## Memory-related observations

Values below are averages of two runs, except for the single diagnostic run.

| Metric | OSS Spark | Comet | Quanton, upstream Iceberg | Quanton diagnostic |
|---|---:|---:|---:|---:|
| Summed task GC / summed task runtime | 0.75% | 0.25% | 2.18% | **1.25%** |
| Disk spill | 11.8 GiB | 78.8 GiB | 57.8 GiB | **90.5 GiB** |

GC values are task-attributed counters, **not wall-clock pause percentages**: concurrent tasks can count the same executor GC event. Spill accounting also differs across engines.

## Interpretation and limitations

Comet’s native scan, shuffle, sort and write were verified in preflight. Quanton’s native sort and shuffle were verified; its scan and write remained on the JVM.

Comet required native multipart-upload defaults because its native writer rejected explicit Iceberg multipart settings. OSS and Quanton used 128 MiB parts and 16 upload threads. This is a configuration difference in the comparison.

The Quanton diagnostic reduced GC attribution but increased spill, with only a modest elapsed-time improvement. Because it changed both Iceberg and the heap/off-heap split, their individual effects cannot be isolated.

All runs completed successfully with zero failed file groups. Comet recovered from 6 and 10 native-memory-related lost task attempts in its two runs; the other runs had none. These results describe this workload and configuration, rather than a general engine ranking.

<!-- detailed-retained-metrics -->

## Detailed retained metrics

Measurements were collected on 2026-11-20. The tables below include every retained Spark task-counter field, input/output file statistic, utilization resource summary, CloudWatch metric series, driver S3-error counter, and numeric field from the diagnostic run’s one-time Spark executor snapshot. Raw sampled values are also provided as [anonymized gzip-compressed JSON](metrics.json.gz). Decompress with `gzip -dc docs/reports/graviton-200g-2026-11-20/metrics.json.gz > build/graviton-200g-metrics.json` from the repository root (create `build/` first). AWS account IDs, bucket names, resource IDs, IP addresses, application identifiers and local paths are excluded.

O1/O2 = OSS runs; C1/C2 = Comet runs; Q1/Q2 = Quanton with upstream Iceberg 1.11; QB = Quanton with bundled Iceberg and the larger heap. Run order was Q1, O1, C1, C2, O2, Q2, followed by QB on a recreated cluster. Nodes N1–N5 refer to each cluster’s nodes; QB used a different fleet. E1–E14 identify Spark executor numbers; D is the driver.

### Timing, task work and reliability

| Metric | O1 | O2 | C1 | C2 | Q1 | Q2 | QB |
|---|---|---|---|---|---|---|---|
| Sort duration (s) | 416.117 | 416.897 | 229.092 | 241.141 | 555.052 | 554.008 | 528.330 |
| Physical input / sort duration (MiB/s) | 491.513 | 490.593 | 892.772 | 848.163 | 368.483 | 369.177 | 387.120 |

| Metric | O1 | O2 | C1 | C2 | Q1 | Q2 | QB |
|---|---|---|---|---|---|---|---|
| Task attempts | 3,693 | 3,694 | 3,701 | 3,701 | 3,693 | 3,693 | 3,693 |
| Lost task attempts | 0 | 0 | 6 | 10 | 0 | 0 | 0 |
| Native-memory lost attempts | 0 | 0 | 6 | 10 | 0 | 0 | 0 |
| Failed rewrite file groups | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Baseline restored | true | true | true | true | true | true | true |
| Utilization collector errors | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Application container metrics missing | false | false | false | false | false | false | false |
| CloudWatch collection exit code | 0 | 0 | 0 | 0 | 0 | 0 | 0 |

### All retained Spark task counters

| Metric | O1 | O2 | C1 | C2 | Q1 | Q2 | QB |
|---|---|---|---|---|---|---|---|
| Summed task-thread CPU (s) | 19,178.572 | 19,296.186 | 6,339.892 | 6,262.947 | 28,230.321 | 28,524.873 | 28,999.248 |
| Summed task executor runtime (s) | 31,123.056 | 30,646.990 | 16,543.017 | 16,385.271 | 41,097.368 | 40,496.957 | 40,964.113 |
| Summed task GC attribution (s) | 217.891 | 245.146 | 41.120 | 41.301 | 885.850 | 888.925 | 510.669 |
| Reported memory bytes spilled (GiB) | 22.812 | 44.937 | 0.000 | 0.000 | 3,652.630 | 3,764.114 | 5,779.133 |
| Disk bytes spilled (GiB) | 7.943 | 15.645 | 81.468 | 76.192 | 56.873 | 58.787 | 90.529 |
| Shuffle read (GiB) | 325.929 | 325.929 | 221.710 | 221.402 | 254.147 | 254.109 | 254.132 |
| Shuffle write (GiB) | 325.929 | 325.929 | 219.924 | 219.931 | 254.147 | 254.109 | 254.132 |
| Remote shuffle read (GiB) | 296.187 | 295.410 | 199.091 | 199.954 | 229.368 | 231.632 | 230.586 |
| Local shuffle read (GiB) | 29.742 | 30.519 | 22.619 | 21.448 | 24.779 | 22.476 | 23.546 |
| Remote shuffle fetched to disk (GiB) | 1.787 | 2.177 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 |
| Summed shuffle fetch wait (s) | 11.233 | 10.635 | 3.010 | 3.181 | 1.773 | 2.779 | 2.688 |
| Summed shuffle write time (s) | 340.991 | 337.681 | 23.426 | 23.479 | 25.341 | 26.054 | 25.651 |
| Reported task input bytes (GiB) | 2.251 | 2.251 | 412.077 | 412.078 | 2.251 | 2.251 | 391.565 |
| Reported task output bytes (GiB) | 197.199 | 197.204 | 196.676 | 196.677 | 197.238 | 197.240 | 197.220 |
| Maximum task-reported peak execution memory (GiB) | 6.203 | 6.203 | 0.000 | 0.000 | 6.297 | 6.156 | 3.828 |

| Derived metric | O1 | O2 | C1 | C2 | Q1 | Q2 | QB |
|---|---|---|---|---|---|---|---|
| Task GC attribution / task runtime (%) | 0.700 | 0.800 | 0.249 | 0.252 | 2.155 | 2.195 | 1.247 |

Task CPU measures task-thread CPU and does not reliably include native worker threads or JVM GC threads. Summed durations represent concurrent work, not elapsed time. GC attribution overlaps between concurrent tasks. `memoryBytesSpilled` is logical/uncompressed spill accounting and may accumulate repeated spilling; it is not peak RAM use. The native engines and Iceberg versions report input, spill and peak-execution counters differently. In particular, the large input-byte differences are not evidence of corresponding S3 traffic differences, and Comet’s reported zero task peak-execution memory does not imply zero native memory use.

### Input and output file statistics

File-size percentiles are approximate P50, P90 and P99 from Iceberg file metadata; they are not independently validated row contents. Small differences in the input percentiles reflect approximate distributed aggregation; all runs used the same restored input, with identical file counts, bytes, record counts, minimum file size and maximum file size.

| Input statistic | O1 | O2 | C1 | C2 | Q1 | Q2 | QB |
|---|---|---|---|---|---|---|---|
| files | 23,922 | 23,922 | 23,922 | 23,922 | 23,922 | 23,922 | 23,922 |
| bytes | 214,461,924,742 | 214,461,924,742 | 214,461,924,742 | 214,461,924,742 | 214,461,924,742 | 214,461,924,742 | 214,461,924,742 |
| records | 68,797,865 | 68,797,865 | 68,797,865 | 68,797,865 | 68,797,865 | 68,797,865 | 68,797,865 |
| minFileBytes | 83,863 | 83,863 | 83,863 | 83,863 | 83,863 | 83,863 | 83,863 |
| maxFileBytes | 10,613,190 | 10,613,190 | 10,613,190 | 10,613,190 | 10,613,190 | 10,613,190 | 10,613,190 |
| File size P50 (bytes) | 9,495,449 | 9,495,427 | 9,495,489 | 9,495,427 | 9,495,479 | 9,495,427 | 9,495,449 |
| File size P90 (bytes) | 10,347,024 | 10,347,530 | 10,347,530 | 10,347,219 | 10,347,530 | 10,347,024 | 10,347,219 |
| File size P99 (bytes) | 10,514,115 | 10,513,801 | 10,514,115 | 10,513,626 | 10,513,801 | 10,513,801 | 10,513,801 |

| Output statistic | O1 | O2 | C1 | C2 | Q1 | Q2 | QB |
|---|---|---|---|---|---|---|---|
| files | 469 | 465 | 471 | 467 | 470 | 467 | 466 |
| bytes | 211,740,586,881 | 211,745,841,723 | 211,178,759,182 | 211,180,278,064 | 211,783,007,511 | 211,785,119,741 | 211,763,815,174 |
| records | 68,797,865 | 68,797,865 | 68,797,865 | 68,797,865 | 68,797,865 | 68,797,865 | 68,797,865 |
| minFileBytes | 722,260 | 5,443,098 | 10,982,841 | 10,986,262 | 5,468,022 | 3,348,069 | 3,348,235 |
| maxFileBytes | 742,828,749 | 742,825,347 | 751,569,671 | 742,843,598 | 742,998,338 | 742,924,945 | 743,048,189 |
| File size P50 (bytes) | 485,341,257 | 480,409,281 | 470,999,158 | 469,017,107 | 470,648,800 | 479,445,128 | 474,841,608 |
| File size P90 (bytes) | 739,597,606 | 739,277,727 | 739,772,408 | 739,521,640 | 739,558,877 | 739,288,493 | 739,240,774 |
| File size P99 (bytes) | 742,123,745 | 741,015,531 | 742,563,127 | 742,315,990 | 742,374,920 | 740,686,467 | 742,658,561 |

| Rewrite procedure result | O1 | O2 | C1 | C2 | Q1 | Q2 | QB |
|---|---|---|---|---|---|---|---|
| added_data_files_count | 469 | 465 | 471 | 467 | 470 | 467 | 466 |
| failed_data_files_count | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| removed_delete_files_count | 0 | 0 | 0 | 0 | 0 | 0 | N/A |
| rewritten_bytes_count | 214,461,924,742 | 214,461,924,742 | 214,461,924,742 | 214,461,924,742 | 214,461,924,742 | 214,461,924,742 | 214,461,924,742 |
| rewritten_data_files_count | 23,922 | 23,922 | 23,922 | 23,922 | 23,922 | 23,922 | 23,922 |

`removed_delete_files_count` is not returned by the bundled older Iceberg procedure; it is marked N/A rather than inferred to be zero.

### Aggregate CPU and memory utilization

Utilization comes from Metrics Server at a requested 15-second interval over application lifetime, including startup and teardown. CPU means are sampled-window means, not integrated CPU seconds. Node usage includes system and operator activity. Container working set combines heap, native and other charged memory. Peaks can miss activity between samples. P50/P95 pool unique fresh executor samples; they do not describe JVM heap occupancy. Summed individual resource means can differ from simultaneous cluster usage because resources have different sample windows.

| Metric | O1 | O2 | C1 | C2 | Q1 | Q2 | QB |
|---|---|---|---|---|---|---|---|
| Sum of node average CPU (cores) | 47.677 | 48.060 | 51.757 | 46.661 | 54.354 | 53.329 | 52.560 |
| Sum of node average CPU / 80 cores (%) | 59.596 | 60.075 | 64.696 | 58.327 | 67.942 | 66.662 | 65.700 |
| Mean executor average CPU (cores) | 3.555 | 3.564 | 4.026 | 3.769 | 4.111 | 3.976 | 4.175 |
| Highest executor sampled CPU (cores) | 5.883 | 5.614 | 5.749 | 5.383 | 6.124 | 6.208 | 5.772 |
| Driver average CPU (cores) | 1.266 | 1.275 | 1.676 | 1.657 | 1.190 | 1.164 | 1.152 |
| Driver sampled peak CPU (cores) | 2.026 | 2.721 | 2.690 | 3.904 | 2.437 | 2.496 | 2.463 |
| Driver sampled peak working set (GiB) | 3.318 | 2.918 | 4.844 | 6.417 | 4.286 | 8.415 | 3.675 |
| Highest node sampled working set (GiB) | 112.557 | 112.475 | 112.003 | 110.869 | 85.025 | 80.527 | 94.332 |
| Pooled executor sample mean working set (GiB) | 30.534 | 31.533 | 22.582 | 22.441 | 16.037 | 15.135 | 18.335 |
| Pooled executor sample P50 working set (GiB) | 36.204 | 36.203 | 25.870 | 26.632 | 17.578 | 16.372 | 19.141 |
| Pooled executor sample P95 working set (GiB) | 37.276 | 37.318 | 36.947 | 36.906 | 28.439 | 26.045 | 30.721 |
| Highest executor sampled working set (GiB) | 37.482 | 37.455 | 38.701 | 38.235 | 35.857 | 31.589 | 35.269 |

### Per-node, driver and executor utilization

Each resource is shown separately to retain utilization skew. Memory figures are working-set GiB. First/last times are metric timestamps in UTC; duplicate or stale samples are excluded.

<details><summary>O1: all resource summaries</summary>

| Resource | Node | Samples | First UTC | Last UTC | Mean CPU cores | Peak CPU cores | Mean GiB | P50 GiB | P95 GiB | Peak GiB |
|---|---|---|---|---|---|---|---|---|---|---|
| N1 | N1 | 30 | 2026-11-20T14:24:10Z | 2026-11-20T14:31:31Z | 10.067 | 14.722 | 86.804 | 108.408 | 112.028 | 112.114 |
| N2 | N2 | 30 | 2026-11-20T14:24:09Z | 2026-11-20T14:31:29Z | 7.854 | 11.909 | 60.989 | 76.365 | 78.529 | 78.536 |
| N3 | N3 | 30 | 2026-11-20T14:24:18Z | 2026-11-20T14:31:28Z | 9.990 | 15.018 | 86.937 | 108.847 | 112.556 | 112.557 |
| N4 | N4 | 30 | 2026-11-20T14:24:17Z | 2026-11-20T14:31:27Z | 9.983 | 15.035 | 88.073 | 108.717 | 112.017 | 112.018 |
| N5 | N5 | 30 | 2026-11-20T14:24:10Z | 2026-11-20T14:31:31Z | 9.782 | 14.587 | 85.836 | 107.811 | 112.302 | 112.304 |
| D | N2 | 25 | 2026-11-20T14:24:47Z | 2026-11-20T14:31:20Z | 1.266 | 2.026 | 3.099 | 3.281 | 3.317 | 3.318 |
| E1 | N5 | 25 | 2026-11-20T14:24:48Z | 2026-11-20T14:31:31Z | 3.442 | 5.064 | 30.403 | 35.657 | 37.229 | 37.303 |
| E10 | N2 | 26 | 2026-11-20T14:24:49Z | 2026-11-20T14:31:26Z | 3.460 | 5.524 | 30.725 | 36.268 | 37.296 | 37.343 |
| E11 | N1 | 28 | 2026-11-20T14:24:49Z | 2026-11-20T14:31:34Z | 3.234 | 4.807 | 31.024 | 35.993 | 37.354 | 37.355 |
| E12 | N5 | 26 | 2026-11-20T14:24:49Z | 2026-11-20T14:31:26Z | 3.599 | 5.229 | 30.238 | 36.225 | 37.240 | 37.240 |
| E13 | N4 | 25 | 2026-11-20T14:24:49Z | 2026-11-20T14:31:32Z | 3.667 | 5.444 | 31.215 | 36.285 | 37.173 | 37.200 |
| E14 | N3 | 26 | 2026-11-20T14:24:49Z | 2026-11-20T14:31:27Z | 3.543 | 5.633 | 30.125 | 36.300 | 37.369 | 37.411 |
| E2 | N4 | 25 | 2026-11-20T14:24:49Z | 2026-11-20T14:31:31Z | 3.298 | 5.123 | 29.422 | 35.845 | 37.280 | 37.280 |
| E3 | N1 | 27 | 2026-11-20T14:24:43Z | 2026-11-20T14:31:27Z | 3.690 | 5.533 | 31.282 | 36.344 | 37.094 | 37.482 |
| E4 | N3 | 26 | 2026-11-20T14:24:49Z | 2026-11-20T14:31:21Z | 3.732 | 5.499 | 29.900 | 35.269 | 37.337 | 37.340 |
| E5 | N2 | 25 | 2026-11-20T14:24:49Z | 2026-11-20T14:31:18Z | 3.763 | 5.883 | 30.244 | 36.395 | 37.358 | 37.367 |
| E6 | N5 | 27 | 2026-11-20T14:24:46Z | 2026-11-20T14:31:33Z | 3.477 | 5.370 | 30.897 | 36.204 | 37.108 | 37.212 |
| E7 | N1 | 26 | 2026-11-20T14:24:49Z | 2026-11-20T14:31:24Z | 3.798 | 5.647 | 29.653 | 36.423 | 37.093 | 37.325 |
| E8 | N3 | 27 | 2026-11-20T14:24:46Z | 2026-11-20T14:31:33Z | 3.473 | 5.505 | 31.452 | 36.476 | 37.239 | 37.239 |
| E9 | N4 | 27 | 2026-11-20T14:24:49Z | 2026-11-20T14:31:33Z | 3.588 | 5.148 | 30.738 | 35.794 | 36.977 | 37.282 |

</details>

<details><summary>O2: all resource summaries</summary>

| Resource | Node | Samples | First UTC | Last UTC | Mean CPU cores | Peak CPU cores | Mean GiB | P50 GiB | P95 GiB | Peak GiB |
|---|---|---|---|---|---|---|---|---|---|---|
| N1 | N1 | 30 | 2026-11-20T14:43:03Z | 2026-11-20T14:50:14Z | 10.082 | 15.388 | 89.853 | 108.605 | 111.877 | 112.420 |
| N2 | N2 | 30 | 2026-11-20T14:43:00Z | 2026-11-20T14:50:11Z | 7.909 | 12.640 | 62.082 | 75.679 | 78.405 | 78.408 |
| N3 | N3 | 30 | 2026-11-20T14:43:00Z | 2026-11-20T14:50:10Z | 9.953 | 15.376 | 87.076 | 107.664 | 111.951 | 112.428 |
| N4 | N4 | 30 | 2026-11-20T14:42:59Z | 2026-11-20T14:50:10Z | 10.059 | 14.909 | 89.512 | 109.697 | 111.947 | 112.036 |
| N5 | N5 | 30 | 2026-11-20T14:43:02Z | 2026-11-20T14:50:13Z | 10.056 | 14.755 | 90.443 | 108.765 | 111.998 | 112.475 |
| D | N2 | 23 | 2026-11-20T14:43:33Z | 2026-11-20T14:50:07Z | 1.275 | 2.721 | 2.841 | 2.882 | 2.917 | 2.918 |
| E1 | N5 | 26 | 2026-11-20T14:43:28Z | 2026-11-20T14:50:17Z | 3.448 | 4.773 | 32.226 | 35.719 | 37.316 | 37.318 |
| E10 | N2 | 26 | 2026-11-20T14:43:30Z | 2026-11-20T14:50:14Z | 3.439 | 5.403 | 31.543 | 36.397 | 37.336 | 37.340 |
| E11 | N5 | 25 | 2026-11-20T14:43:34Z | 2026-11-20T14:50:12Z | 3.723 | 5.614 | 31.464 | 36.355 | 37.070 | 37.156 |
| E12 | N1 | 25 | 2026-11-20T14:43:32Z | 2026-11-20T14:50:06Z | 3.930 | 5.391 | 32.690 | 36.395 | 36.994 | 37.449 |
| E13 | N4 | 28 | 2026-11-20T14:43:31Z | 2026-11-20T14:50:11Z | 3.699 | 5.334 | 31.536 | 36.112 | 37.168 | 37.170 |
| E14 | N3 | 26 | 2026-11-20T14:43:30Z | 2026-11-20T14:50:11Z | 3.524 | 5.356 | 31.332 | 36.430 | 37.353 | 37.379 |
| E2 | N4 | 26 | 2026-11-20T14:43:34Z | 2026-11-20T14:50:09Z | 3.713 | 5.092 | 31.713 | 36.642 | 37.235 | 37.249 |
| E3 | N1 | 27 | 2026-11-20T14:43:29Z | 2026-11-20T14:50:13Z | 3.498 | 5.578 | 31.830 | 35.475 | 36.951 | 37.106 |
| E4 | N3 | 25 | 2026-11-20T14:43:34Z | 2026-11-20T14:50:14Z | 3.448 | 5.094 | 30.014 | 36.025 | 37.438 | 37.455 |
| E5 | N2 | 25 | 2026-11-20T14:43:30Z | 2026-11-20T14:50:16Z | 3.684 | 5.579 | 31.110 | 36.223 | 37.319 | 37.323 |
| E6 | N5 | 23 | 2026-11-20T14:43:33Z | 2026-11-20T14:50:11Z | 3.536 | 5.063 | 32.873 | 36.408 | 37.139 | 37.148 |
| E7 | N1 | 24 | 2026-11-20T14:43:34Z | 2026-11-20T14:50:10Z | 3.446 | 5.568 | 29.969 | 35.747 | 37.396 | 37.416 |
| E8 | N3 | 27 | 2026-11-20T14:43:31Z | 2026-11-20T14:50:07Z | 3.588 | 5.329 | 30.605 | 36.256 | 37.111 | 37.127 |
| E9 | N4 | 26 | 2026-11-20T14:43:33Z | 2026-11-20T14:50:16Z | 3.223 | 4.739 | 32.576 | 36.221 | 37.013 | 37.090 |

</details>

<details><summary>C1: all resource summaries</summary>

| Resource | Node | Samples | First UTC | Last UTC | Mean CPU cores | Peak CPU cores | Mean GiB | P50 GiB | P95 GiB | Peak GiB |
|---|---|---|---|---|---|---|---|---|---|---|
| N1 | N1 | 17 | 2026-11-20T14:32:31Z | 2026-11-20T14:36:32Z | 10.461 | 15.000 | 61.724 | 77.079 | 107.237 | 109.670 |
| N2 | N2 | 17 | 2026-11-20T14:32:29Z | 2026-11-20T14:36:30Z | 8.963 | 12.201 | 43.237 | 54.132 | 75.192 | 78.324 |
| N3 | N3 | 17 | 2026-11-20T14:32:28Z | 2026-11-20T14:36:29Z | 10.950 | 15.231 | 61.137 | 70.831 | 103.745 | 108.065 |
| N4 | N4 | 17 | 2026-11-20T14:32:28Z | 2026-11-20T14:36:28Z | 10.450 | 15.369 | 61.190 | 75.700 | 107.199 | 107.247 |
| N5 | N5 | 17 | 2026-11-20T14:32:31Z | 2026-11-20T14:36:31Z | 10.933 | 15.293 | 59.433 | 68.210 | 107.962 | 112.003 |
| D | N2 | 13 | 2026-11-20T14:33:00Z | 2026-11-20T14:36:33Z | 1.676 | 2.690 | 4.419 | 4.810 | 4.825 | 4.844 |
| E1 | N3 | 15 | 2026-11-20T14:33:04Z | 2026-11-20T14:36:33Z | 4.203 | 5.645 | 21.690 | 24.347 | 34.574 | 34.772 |
| E10 | N4 | 14 | 2026-11-20T14:33:04Z | 2026-11-20T14:36:24Z | 3.713 | 5.342 | 23.667 | 29.922 | 37.419 | 37.462 |
| E11 | N3 | 14 | 2026-11-20T14:33:02Z | 2026-11-20T14:36:26Z | 4.063 | 5.749 | 24.390 | 26.750 | 35.167 | 35.208 |
| E12 | N5 | 13 | 2026-11-20T14:33:03Z | 2026-11-20T14:36:23Z | 4.155 | 5.438 | 23.790 | 32.262 | 35.376 | 35.768 |
| E13 | N1 | 13 | 2026-11-20T14:33:03Z | 2026-11-20T14:36:17Z | 4.120 | 5.173 | 22.861 | 29.675 | 34.137 | 34.689 |
| E14 | N4 | 14 | 2026-11-20T14:33:04Z | 2026-11-20T14:36:31Z | 3.854 | 5.254 | 21.834 | 24.574 | 33.098 | 33.667 |
| E2 | N5 | 14 | 2026-11-20T14:33:04Z | 2026-11-20T14:36:20Z | 4.183 | 5.344 | 21.886 | 22.384 | 37.210 | 38.701 |
| E3 | N1 | 14 | 2026-11-20T14:33:04Z | 2026-11-20T14:36:29Z | 3.771 | 5.036 | 23.220 | 24.331 | 37.310 | 37.919 |
| E4 | N4 | 15 | 2026-11-20T14:33:04Z | 2026-11-20T14:36:31Z | 4.054 | 5.077 | 22.098 | 26.058 | 36.184 | 37.875 |
| E5 | N2 | 15 | 2026-11-20T14:33:04Z | 2026-11-20T14:36:30Z | 4.019 | 5.674 | 22.232 | 25.533 | 36.859 | 37.552 |
| E6 | N3 | 15 | 2026-11-20T14:33:04Z | 2026-11-20T14:36:25Z | 3.949 | 5.432 | 21.560 | 23.432 | 37.171 | 38.169 |
| E7 | N5 | 15 | 2026-11-20T14:33:04Z | 2026-11-20T14:36:20Z | 4.195 | 5.687 | 22.602 | 23.178 | 36.389 | 36.752 |
| E8 | N1 | 14 | 2026-11-20T14:33:04Z | 2026-11-20T14:36:26Z | 4.003 | 5.489 | 23.319 | 28.235 | 36.447 | 36.547 |
| E9 | N2 | 14 | 2026-11-20T14:33:04Z | 2026-11-20T14:36:22Z | 4.076 | 5.454 | 21.294 | 22.848 | 33.375 | 35.053 |

</details>

<details><summary>C2: all resource summaries</summary>

| Resource | Node | Samples | First UTC | Last UTC | Mean CPU cores | Peak CPU cores | Mean GiB | P50 GiB | P95 GiB | Peak GiB |
|---|---|---|---|---|---|---|---|---|---|---|
| N1 | N1 | 19 | 2026-11-20T14:37:32Z | 2026-11-20T14:42:03Z | 9.570 | 15.525 | 63.821 | 75.895 | 106.344 | 107.058 |
| N2 | N2 | 19 | 2026-11-20T14:37:30Z | 2026-11-20T14:42:00Z | 8.074 | 12.607 | 49.378 | 59.767 | 82.501 | 82.959 |
| N3 | N3 | 19 | 2026-11-20T14:37:29Z | 2026-11-20T14:42:00Z | 9.526 | 15.377 | 61.932 | 82.320 | 104.731 | 104.923 |
| N4 | N4 | 19 | 2026-11-20T14:37:28Z | 2026-11-20T14:41:59Z | 9.974 | 15.420 | 62.949 | 72.727 | 105.199 | 107.878 |
| N5 | N5 | 19 | 2026-11-20T14:37:32Z | 2026-11-20T14:42:02Z | 9.517 | 15.069 | 64.632 | 77.502 | 109.702 | 110.869 |
| D | N2 | 16 | 2026-11-20T14:38:04Z | 2026-11-20T14:41:43Z | 1.657 | 3.904 | 5.831 | 6.385 | 6.417 | 6.417 |
| E1 | N3 | 15 | 2026-11-20T14:38:04Z | 2026-11-20T14:41:44Z | 3.558 | 5.133 | 22.575 | 27.750 | 35.102 | 37.431 |
| E10 | N2 | 16 | 2026-11-20T14:38:04Z | 2026-11-20T14:41:46Z | 3.684 | 5.222 | 22.972 | 26.400 | 37.502 | 37.740 |
| E2 | N5 | 16 | 2026-11-20T14:38:04Z | 2026-11-20T14:41:46Z | 3.633 | 5.054 | 22.762 | 25.841 | 36.582 | 36.676 |
| E3 | N1 | 15 | 2026-11-20T14:38:04Z | 2026-11-20T14:41:45Z | 3.568 | 5.108 | 21.701 | 28.378 | 35.437 | 37.552 |
| E4 | N4 | 16 | 2026-11-20T14:38:04Z | 2026-11-20T14:41:47Z | 3.909 | 5.218 | 22.560 | 28.113 | 35.776 | 37.831 |
| E5 | N2 | 15 | 2026-11-20T14:38:04Z | 2026-11-20T14:41:37Z | 3.848 | 5.383 | 21.987 | 24.040 | 37.353 | 38.235 |
| E6 | N3 | 16 | 2026-11-20T14:38:04Z | 2026-11-20T14:41:44Z | 3.743 | 5.219 | 21.755 | 28.001 | 34.878 | 35.212 |
| E7 | N1 | 16 | 2026-11-20T14:38:04Z | 2026-11-20T14:41:49Z | 3.876 | 5.321 | 21.879 | 25.775 | 35.111 | 36.269 |
| E8 | N5 | 15 | 2026-11-20T14:38:04Z | 2026-11-20T14:41:48Z | 3.584 | 5.202 | 22.578 | 32.539 | 34.862 | 36.206 |
| E9 | N4 | 16 | 2026-11-20T14:38:04Z | 2026-11-20T14:41:47Z | 3.517 | 5.137 | 22.175 | 26.864 | 34.886 | 38.183 |
| E11 | N3 | 14 | 2026-11-20T14:38:06Z | 2026-11-20T14:41:37Z | 3.944 | 5.114 | 22.828 | 29.121 | 33.141 | 35.282 |
| E12 | N5 | 14 | 2026-11-20T14:38:07Z | 2026-11-20T14:41:36Z | 4.015 | 5.125 | 22.781 | 25.790 | 35.374 | 37.322 |
| E13 | N1 | 14 | 2026-11-20T14:38:13Z | 2026-11-20T14:41:48Z | 4.110 | 5.259 | 24.190 | 25.534 | 35.384 | 35.549 |
| E14 | N4 | 13 | 2026-11-20T14:38:08Z | 2026-11-20T14:41:44Z | 3.782 | 5.305 | 21.514 | 25.854 | 32.797 | 35.975 |

</details>

<details><summary>Q1: all resource summaries</summary>

| Resource | Node | Samples | First UTC | Last UTC | Mean CPU cores | Peak CPU cores | Mean GiB | P50 GiB | P95 GiB | Peak GiB |
|---|---|---|---|---|---|---|---|---|---|---|
| N1 | N1 | 39 | 2026-11-20T14:11:28Z | 2026-11-20T14:21:00Z | 11.443 | 15.384 | 45.309 | 53.543 | 80.945 | 82.844 |
| N2 | N2 | 39 | 2026-11-20T14:11:27Z | 2026-11-20T14:20:58Z | 9.183 | 12.703 | 33.830 | 35.083 | 57.008 | 59.025 |
| N3 | N3 | 39 | 2026-11-20T14:11:26Z | 2026-11-20T14:20:57Z | 11.096 | 15.254 | 45.478 | 51.579 | 83.356 | 85.025 |
| N4 | N4 | 39 | 2026-11-20T14:11:25Z | 2026-11-20T14:20:56Z | 11.282 | 15.548 | 45.461 | 49.558 | 82.259 | 84.973 |
| N5 | N5 | 39 | 2026-11-20T14:11:28Z | 2026-11-20T14:20:59Z | 11.350 | 15.314 | 43.905 | 47.251 | 75.665 | 76.671 |
| D | N2 | 34 | 2026-11-20T14:12:03Z | 2026-11-20T14:20:54Z | 1.190 | 2.437 | 4.087 | 4.223 | 4.284 | 4.286 |
| E1 | N3 | 33 | 2026-11-20T14:12:04Z | 2026-11-20T14:20:49Z | 3.904 | 5.410 | 16.592 | 17.021 | 28.554 | 29.710 |
| E2 | N2 | 36 | 2026-11-20T14:12:04Z | 2026-11-20T14:20:55Z | 4.367 | 5.913 | 14.864 | 17.793 | 23.910 | 26.614 |
| E3 | N3 | 33 | 2026-11-20T14:12:04Z | 2026-11-20T14:21:01Z | 3.894 | 5.222 | 16.354 | 16.672 | 28.846 | 33.359 |
| E4 | N2 | 34 | 2026-11-20T14:12:04Z | 2026-11-20T14:21:03Z | 4.278 | 6.124 | 16.048 | 16.229 | 27.652 | 28.439 |
| E5 | N3 | 34 | 2026-11-20T14:12:04Z | 2026-11-20T14:21:03Z | 4.028 | 5.593 | 14.829 | 17.610 | 25.479 | 25.580 |
| E10 | N1 | 33 | 2026-11-20T14:12:24Z | 2026-11-20T14:21:00Z | 3.984 | 5.648 | 16.635 | 17.695 | 29.673 | 32.671 |
| E11 | N4 | 33 | 2026-11-20T14:12:25Z | 2026-11-20T14:21:00Z | 4.219 | 5.764 | 16.425 | 18.386 | 24.885 | 28.861 |
| E12 | N5 | 32 | 2026-11-20T14:12:22Z | 2026-11-20T14:20:47Z | 4.113 | 5.238 | 16.924 | 18.128 | 29.784 | 32.032 |
| E13 | N1 | 32 | 2026-11-20T14:12:26Z | 2026-11-20T14:20:55Z | 4.259 | 5.846 | 15.664 | 17.779 | 24.698 | 26.564 |
| E14 | N4 | 34 | 2026-11-20T14:12:27Z | 2026-11-20T14:20:50Z | 4.154 | 5.464 | 16.419 | 16.924 | 27.733 | 29.145 |
| E6 | N5 | 31 | 2026-11-20T14:12:27Z | 2026-11-20T14:21:00Z | 4.209 | 5.526 | 14.970 | 16.320 | 23.824 | 26.642 |
| E7 | N1 | 33 | 2026-11-20T14:12:28Z | 2026-11-20T14:21:01Z | 4.119 | 5.557 | 17.306 | 19.925 | 30.392 | 32.319 |
| E8 | N4 | 33 | 2026-11-20T14:12:22Z | 2026-11-20T14:21:02Z | 3.933 | 5.968 | 16.763 | 18.910 | 27.693 | 35.857 |
| E9 | N5 | 31 | 2026-11-20T14:12:24Z | 2026-11-20T14:20:50Z | 4.087 | 5.760 | 14.734 | 15.691 | 22.239 | 23.381 |

</details>

<details><summary>Q2: all resource summaries</summary>

| Resource | Node | Samples | First UTC | Last UTC | Mean CPU cores | Peak CPU cores | Mean GiB | P50 GiB | P95 GiB | Peak GiB |
|---|---|---|---|---|---|---|---|---|---|---|
| N1 | N1 | 40 | 2026-11-20T14:51:34Z | 2026-11-20T15:01:15Z | 11.035 | 15.385 | 44.477 | 47.234 | 75.925 | 80.527 |
| N2 | N2 | 40 | 2026-11-20T14:51:31Z | 2026-11-20T15:01:12Z | 8.950 | 13.231 | 36.769 | 42.548 | 54.492 | 56.495 |
| N3 | N3 | 40 | 2026-11-20T14:51:30Z | 2026-11-20T15:01:11Z | 11.242 | 15.469 | 43.820 | 50.649 | 68.690 | 75.272 |
| N4 | N4 | 40 | 2026-11-20T14:51:30Z | 2026-11-20T15:01:11Z | 11.024 | 15.687 | 45.516 | 53.435 | 78.183 | 79.132 |
| N5 | N5 | 40 | 2026-11-20T14:51:33Z | 2026-11-20T15:01:15Z | 11.078 | 15.547 | 43.939 | 48.544 | 75.981 | 80.157 |
| D | N2 | 35 | 2026-11-20T14:51:47Z | 2026-11-20T15:00:59Z | 1.164 | 2.496 | 7.662 | 8.348 | 8.406 | 8.415 |
| E1 | N3 | 34 | 2026-11-20T14:51:59Z | 2026-11-20T15:00:58Z | 4.075 | 5.626 | 14.442 | 15.542 | 22.845 | 30.399 |
| E10 | N2 | 35 | 2026-11-20T14:52:01Z | 2026-11-20T15:00:59Z | 4.204 | 6.203 | 14.343 | 15.438 | 23.081 | 25.881 |
| E11 | N3 | 36 | 2026-11-20T14:51:56Z | 2026-11-20T15:00:54Z | 4.121 | 5.759 | 13.622 | 14.780 | 23.048 | 25.627 |
| E12 | N5 | 34 | 2026-11-20T14:51:54Z | 2026-11-20T15:01:03Z | 3.820 | 5.487 | 15.555 | 17.186 | 25.167 | 26.924 |
| E13 | N1 | 32 | 2026-11-20T14:51:56Z | 2026-11-20T15:00:55Z | 3.696 | 5.309 | 16.882 | 18.775 | 27.316 | 31.589 |
| E14 | N4 | 35 | 2026-11-20T14:51:57Z | 2026-11-20T15:00:54Z | 3.969 | 5.655 | 15.107 | 15.654 | 27.196 | 30.204 |
| E2 | N5 | 35 | 2026-11-20T14:52:00Z | 2026-11-20T15:00:55Z | 3.873 | 5.419 | 13.946 | 15.443 | 20.502 | 23.983 |
| E3 | N1 | 35 | 2026-11-20T14:51:55Z | 2026-11-20T15:00:57Z | 3.945 | 5.515 | 16.212 | 18.206 | 24.968 | 28.073 |
| E4 | N4 | 32 | 2026-11-20T14:51:58Z | 2026-11-20T15:01:01Z | 3.722 | 5.293 | 15.559 | 18.273 | 26.045 | 29.400 |
| E5 | N2 | 35 | 2026-11-20T14:52:01Z | 2026-11-20T15:00:58Z | 4.238 | 6.208 | 15.600 | 17.265 | 22.570 | 23.798 |
| E6 | N3 | 34 | 2026-11-20T14:51:58Z | 2026-11-20T15:00:52Z | 3.871 | 5.450 | 15.314 | 15.474 | 26.645 | 31.013 |
| E7 | N5 | 33 | 2026-11-20T14:52:00Z | 2026-11-20T15:00:52Z | 4.049 | 5.949 | 15.783 | 17.631 | 25.432 | 28.502 |
| E8 | N1 | 33 | 2026-11-20T14:51:59Z | 2026-11-20T15:00:56Z | 4.035 | 5.905 | 14.595 | 16.242 | 22.578 | 24.033 |
| E9 | N4 | 35 | 2026-11-20T14:51:55Z | 2026-11-20T15:00:56Z | 4.044 | 5.398 | 15.155 | 16.333 | 29.424 | 30.061 |

</details>

<details><summary>QB: all resource summaries</summary>

| Resource | Node | Samples | First UTC | Last UTC | Mean CPU cores | Peak CPU cores | Mean GiB | P50 GiB | P95 GiB | Peak GiB |
|---|---|---|---|---|---|---|---|---|---|---|
| N1 | N1 | 39 | 2026-11-20T15:40:57Z | 2026-11-20T15:50:38Z | 11.185 | 15.570 | 47.153 | 54.686 | 83.290 | 91.467 |
| N2 | N2 | 39 | 2026-11-20T15:40:57Z | 2026-11-20T15:50:38Z | 11.011 | 15.294 | 48.915 | 57.505 | 87.996 | 94.332 |
| N3 | N3 | 39 | 2026-11-20T15:40:56Z | 2026-11-20T15:50:37Z | 8.434 | 11.858 | 37.578 | 40.659 | 69.824 | 71.721 |
| N4 | N4 | 39 | 2026-11-20T15:40:55Z | 2026-11-20T15:50:36Z | 10.818 | 15.211 | 49.242 | 51.498 | 87.381 | 90.734 |
| N5 | N5 | 39 | 2026-11-20T15:40:57Z | 2026-11-20T15:50:38Z | 11.112 | 15.734 | 48.889 | 54.648 | 87.180 | 93.697 |
| D | N3 | 36 | 2026-11-20T15:41:42Z | 2026-11-20T15:50:45Z | 1.152 | 2.463 | 3.448 | 3.627 | 3.675 | 3.675 |
| E10 | N3 | 32 | 2026-11-20T15:41:57Z | 2026-11-20T15:50:29Z | 4.062 | 5.529 | 18.579 | 19.136 | 30.312 | 34.248 |
| E5 | N3 | 34 | 2026-11-20T15:41:55Z | 2026-11-20T15:50:40Z | 4.047 | 5.540 | 18.810 | 20.335 | 32.746 | 35.067 |
| E1 | N4 | 32 | 2026-11-20T15:42:05Z | 2026-11-20T15:50:34Z | 3.989 | 5.534 | 19.152 | 19.684 | 31.302 | 33.115 |
| E11 | N4 | 32 | 2026-11-20T15:42:09Z | 2026-11-20T15:50:38Z | 4.292 | 5.698 | 17.921 | 18.727 | 26.667 | 30.872 |
| E12 | N5 | 32 | 2026-11-20T15:42:12Z | 2026-11-20T15:50:39Z | 4.181 | 5.408 | 19.250 | 20.788 | 29.951 | 35.048 |
| E13 | N2 | 32 | 2026-11-20T15:42:06Z | 2026-11-20T15:50:36Z | 4.092 | 5.359 | 17.636 | 19.098 | 27.504 | 28.266 |
| E14 | N1 | 34 | 2026-11-20T15:42:06Z | 2026-11-20T15:50:27Z | 4.267 | 5.766 | 18.227 | 18.374 | 29.365 | 32.862 |
| E2 | N2 | 33 | 2026-11-20T15:42:08Z | 2026-11-20T15:50:32Z | 4.129 | 5.736 | 19.106 | 21.012 | 32.525 | 35.269 |
| E3 | N5 | 34 | 2026-11-20T15:42:07Z | 2026-11-20T15:50:35Z | 4.144 | 5.519 | 18.079 | 20.225 | 28.814 | 30.035 |
| E4 | N1 | 32 | 2026-11-20T15:42:09Z | 2026-11-20T15:50:26Z | 4.252 | 5.772 | 16.991 | 18.440 | 25.193 | 28.683 |
| E6 | N4 | 31 | 2026-11-20T15:42:11Z | 2026-11-20T15:50:29Z | 4.087 | 5.367 | 18.562 | 17.731 | 30.151 | 32.098 |
| E7 | N2 | 31 | 2026-11-20T15:42:12Z | 2026-11-20T15:50:31Z | 4.329 | 5.593 | 17.993 | 19.651 | 29.269 | 31.353 |
| E8 | N5 | 33 | 2026-11-20T15:42:10Z | 2026-11-20T15:50:38Z | 4.301 | 5.617 | 18.509 | 18.594 | 28.766 | 31.936 |
| E9 | N1 | 30 | 2026-11-20T15:42:10Z | 2026-11-20T15:50:26Z | 4.272 | 5.541 | 17.794 | 18.458 | 29.506 | 31.180 |

</details>

### CloudWatch network and root-EBS metrics

These are retained CloudWatch snapshots collected after each run. Network samples may have five-minute resolution, and query boundaries include activity outside the exact application interval. Adjacent runs can therefore have overlapping underlying reporting buckets. Network totals are node-wide, combine S3/shuffle/other traffic, and are not exact sort-only traffic volumes. Do not divide them by sort duration to claim measured throughput.

EBS metrics describe attached root volumes. **Shuffle/spill used local NVMe**, so EBS checks do not measure NVMe limits. No ENA allowance counters, dropped-packet counters, local-NVMe throttle counters, CPU-throttling counters, IO-wait sampling, SDK connection-pool metrics or S3 latency metrics were collected. Missing CloudWatch samples mean unavailable, even if a derived `minutesExceeded` field happens to be zero.

| Retained totals (query-window scope) | O1 | O2 | C1 | C2 | Q1 | Q2 | QB |
|---|---|---|---|---|---|---|---|
| Network ingress (GiB) | 994.998 | 786.831 | 587.825 | 368.136 | 396.129 | 369.797 | 414.957 |
| Network egress (GiB) | 561.544 | 463.795 | 368.102 | 303.267 | 390.496 | 382.897 | 388.052 |
| Root EBS read (MiB) | 43.414 | 1.246 | 29.820 | 26.984 | 0.285 | 2.680 | 0.230 |
| Root EBS write (MiB) | 238.281 | 212.656 | 113.746 | 134.176 | 223.934 | 206.441 | 293.609 |
| Root EBS read operations | 834.000 | 53.000 | 777.000 | 590.000 | 4.000 | 110.000 | 5.000 |
| Root EBS write operations | 3,171.000 | 4,993.000 | 3,629.000 | 3,771.000 | 2,461.000 | 6,007.000 | 2,788.000 |
| Root EBS total read time (s) | 0.664 | 0.029 | 0.426 | 0.366 | 0.003 | 0.061 | 0.003 |
| Root EBS total write time (s) | 4.704 | 5.937 | 3.964 | 4.257 | 3.987 | 6.724 | 4.838 |

| Retained network datapoints across all five nodes | O1 | O2 | C1 | C2 | Q1 | Q2 | QB |
|---|---|---|---|---|---|---|---|
| NetworkIn samples | 10 | 10 | 5 | 5 | 10 | 10 | 10 |
| NetworkOut samples | 10 | 10 | 5 | 5 | 10 | 10 | 10 |

<details><summary>O1: all CloudWatch metric series</summary>

Application bounds: 2026-11-20T14:24:27Z to 2026-11-20T14:31:46Z. Query bounds: 2026-11-20T14:24:00+00:00 to 2026-11-20T14:32:00+00:00. EC2-1–5 and EBS-1–5 are independent anonymized resource labels, not a pairing with N1–N5 or each other.

| Resource | Metric | Query statistic | Period (s) | Status | Samples | Maximum reported sample | Sum of samples | Exceedance buckets |
|---|---|---|---|---|---|---|---|---|
| EC2-5 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-5 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-5 | NetworkIn | Sum | 60 | Complete | 2 | 112,801,836,533.000 | 225,175,002,817.000 | N/A |
| EC2-5 | NetworkOut | Sum | 60 | Complete | 2 | 63,982,391,856.000 | 127,129,979,775.000 | N/A |
| EC2-2 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-2 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-2 | NetworkIn | Sum | 60 | Complete | 2 | 89,069,381,820.000 | 167,753,081,985.000 | N/A |
| EC2-2 | NetworkOut | Sum | 60 | Complete | 2 | 49,262,397,191.000 | 94,586,410,334.000 | N/A |
| EC2-3 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-3 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-3 | NetworkIn | Sum | 60 | Complete | 2 | 108,086,696,496.000 | 213,249,291,495.000 | N/A |
| EC2-3 | NetworkOut | Sum | 60 | Complete | 2 | 60,005,374,945.000 | 116,617,171,743.000 | N/A |
| EC2-1 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-1 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-1 | NetworkIn | Sum | 60 | Complete | 2 | 118,134,232,744.000 | 232,648,452,757.000 | N/A |
| EC2-1 | NetworkOut | Sum | 60 | Complete | 2 | 67,727,597,843.000 | 130,512,050,786.000 | N/A |
| EC2-4 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-4 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-4 | NetworkIn | Sum | 60 | Complete | 2 | 118,492,749,247.000 | 229,545,254,184.000 | N/A |
| EC2-4 | NetworkOut | Sum | 60 | Complete | 2 | 70,127,168,808.000 | 134,107,392,744.000 | N/A |
| EBS-1 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeQueueLength | Average | 60 | Complete | 8 | 0.003 | N/A | N/A |
| EBS-1 | VolumeReadBytes | Sum | 60 | Complete | 8 | 2,744,320.000 | 6,230,016.000 | N/A |
| EBS-1 | VolumeWriteBytes | Sum | 60 | Complete | 8 | 11,829,248.000 | 34,193,408.000 | N/A |
| EBS-1 | VolumeReadOps | Sum | 60 | Complete | 8 | 98.000 | 194.000 | N/A |
| EBS-1 | VolumeWriteOps | Sum | 60 | Complete | 8 | 148.000 | 587.000 | N/A |
| EBS-1 | VolumeTotalReadTime | Sum | 60 | Complete | 8 | 0.077 | 0.154 | N/A |
| EBS-1 | VolumeTotalWriteTime | Sum | 60 | Complete | 8 | 0.192 | 0.768 | N/A |
| EBS-2 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeQueueLength | Average | 60 | Complete | 8 | 0.003 | N/A | N/A |
| EBS-2 | VolumeReadBytes | Sum | 60 | Complete | 8 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeWriteBytes | Sum | 60 | Complete | 8 | 14,925,824.000 | 67,264,512.000 | N/A |
| EBS-2 | VolumeReadOps | Sum | 60 | Complete | 8 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeWriteOps | Sum | 60 | Complete | 8 | 123.000 | 680.000 | N/A |
| EBS-2 | VolumeTotalReadTime | Sum | 60 | Complete | 8 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeTotalWriteTime | Sum | 60 | Complete | 8 | 0.228 | 1.125 | N/A |
| EBS-5 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeQueueLength | Average | 60 | Complete | 8 | 0.003 | N/A | N/A |
| EBS-5 | VolumeReadBytes | Sum | 60 | Complete | 8 | 2,441,216.000 | 3,076,096.000 | N/A |
| EBS-5 | VolumeWriteBytes | Sum | 60 | Complete | 8 | 10,625,024.000 | 46,632,960.000 | N/A |
| EBS-5 | VolumeReadOps | Sum | 60 | Complete | 8 | 66.000 | 96.000 | N/A |
| EBS-5 | VolumeWriteOps | Sum | 60 | Complete | 8 | 132.000 | 524.000 | N/A |
| EBS-5 | VolumeTotalReadTime | Sum | 60 | Complete | 8 | 0.025 | 0.036 | N/A |
| EBS-5 | VolumeTotalWriteTime | Sum | 60 | Complete | 8 | 0.194 | 0.821 | N/A |
| EBS-3 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeQueueLength | Average | 60 | Complete | 8 | 0.007 | N/A | N/A |
| EBS-3 | VolumeReadBytes | Sum | 60 | Complete | 8 | 22,548,480.000 | 33,771,520.000 | N/A |
| EBS-3 | VolumeWriteBytes | Sum | 60 | Complete | 8 | 10,444,800.000 | 54,104,064.000 | N/A |
| EBS-3 | VolumeReadOps | Sum | 60 | Complete | 8 | 279.000 | 492.000 | N/A |
| EBS-3 | VolumeWriteOps | Sum | 60 | Complete | 8 | 174.000 | 786.000 | N/A |
| EBS-3 | VolumeTotalReadTime | Sum | 60 | Complete | 8 | 0.262 | 0.448 | N/A |
| EBS-3 | VolumeTotalWriteTime | Sum | 60 | Complete | 8 | 0.231 | 1.098 | N/A |
| EBS-4 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeQueueLength | Average | 60 | Complete | 8 | 0.003 | N/A | N/A |
| EBS-4 | VolumeReadBytes | Sum | 60 | Complete | 8 | 1,269,760.000 | 2,445,312.000 | N/A |
| EBS-4 | VolumeWriteBytes | Sum | 60 | Complete | 8 | 11,952,128.000 | 47,661,056.000 | N/A |
| EBS-4 | VolumeReadOps | Sum | 60 | Complete | 8 | 17.000 | 52.000 | N/A |
| EBS-4 | VolumeWriteOps | Sum | 60 | Complete | 8 | 107.000 | 594.000 | N/A |
| EBS-4 | VolumeTotalReadTime | Sum | 60 | Complete | 8 | 0.010 | 0.026 | N/A |
| EBS-4 | VolumeTotalWriteTime | Sum | 60 | Complete | 8 | 0.180 | 0.891 | N/A |

Counts/bytes/seconds follow the metric name; queue length is an average count and exceeded/stalled checks are binary. “Maximum” is the maximum returned sample of the requested statistic, not necessarily an instantaneous peak. Exceedance buckets are the collector’s count of positive minute samples where provided; they are not allowance-event counts.

</details>

<details><summary>O2: all CloudWatch metric series</summary>

Application bounds: 2026-11-20T14:43:10Z to 2026-11-20T14:50:30Z. Query bounds: 2026-11-20T14:43:00+00:00 to 2026-11-20T14:51:00+00:00. EC2-1–5 and EBS-1–5 are independent anonymized resource labels, not a pairing with N1–N5 or each other.

| Resource | Metric | Query statistic | Period (s) | Status | Samples | Maximum reported sample | Sum of samples | Exceedance buckets |
|---|---|---|---|---|---|---|---|---|
| EC2-5 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-5 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-5 | NetworkIn | Sum | 60 | Complete | 2 | 124,672,070,140.000 | 179,798,647,481.000 | N/A |
| EC2-5 | NetworkOut | Sum | 60 | Complete | 2 | 89,378,997,889.000 | 101,456,780,048.000 | N/A |
| EC2-2 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-2 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-2 | NetworkIn | Sum | 60 | Complete | 2 | 86,868,243,135.000 | 127,414,813,143.000 | N/A |
| EC2-2 | NetworkOut | Sum | 60 | Complete | 2 | 70,715,617,311.000 | 78,681,310,342.000 | N/A |
| EC2-3 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-3 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-3 | NetworkIn | Sum | 60 | Complete | 2 | 126,682,613,103.000 | 181,223,828,326.000 | N/A |
| EC2-3 | NetworkOut | Sum | 60 | Complete | 2 | 84,052,193,099.000 | 100,945,691,372.000 | N/A |
| EC2-1 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-1 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-1 | NetworkIn | Sum | 60 | Complete | 2 | 124,503,798,368.000 | 179,725,835,242.000 | N/A |
| EC2-1 | NetworkOut | Sum | 60 | Complete | 2 | 96,782,565,955.000 | 107,937,385,637.000 | N/A |
| EC2-4 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-4 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 8 | 0.000 | N/A | 0 |
| EC2-4 | NetworkIn | Sum | 60 | Complete | 2 | 120,000,208,930.000 | 176,689,774,677.000 | N/A |
| EC2-4 | NetworkOut | Sum | 60 | Complete | 2 | 97,775,526,026.000 | 108,974,909,788.000 | N/A |
| EBS-1 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeQueueLength | Average | 60 | Complete | 8 | 0.005 | N/A | N/A |
| EBS-1 | VolumeReadBytes | Sum | 60 | Complete | 8 | 176,128.000 | 335,872.000 | N/A |
| EBS-1 | VolumeWriteBytes | Sum | 60 | Complete | 8 | 7,057,408.000 | 28,299,264.000 | N/A |
| EBS-1 | VolumeReadOps | Sum | 60 | Complete | 8 | 2.000 | 7.000 | N/A |
| EBS-1 | VolumeWriteOps | Sum | 60 | Complete | 8 | 291.000 | 1,001.000 | N/A |
| EBS-1 | VolumeTotalReadTime | Sum | 60 | Complete | 8 | 0.002 | 0.006 | N/A |
| EBS-1 | VolumeTotalWriteTime | Sum | 60 | Complete | 8 | 0.294 | 1.051 | N/A |
| EBS-2 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeQueueLength | Average | 60 | Complete | 8 | 0.007 | N/A | N/A |
| EBS-2 | VolumeReadBytes | Sum | 60 | Complete | 8 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeWriteBytes | Sum | 60 | Complete | 8 | 28,786,688.000 | 65,892,352.000 | N/A |
| EBS-2 | VolumeReadOps | Sum | 60 | Complete | 8 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeWriteOps | Sum | 60 | Complete | 8 | 249.000 | 690.000 | N/A |
| EBS-2 | VolumeTotalReadTime | Sum | 60 | Complete | 8 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeTotalWriteTime | Sum | 60 | Complete | 8 | 0.436 | 1.109 | N/A |
| EBS-5 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeQueueLength | Average | 60 | Complete | 8 | 0.008 | N/A | N/A |
| EBS-5 | VolumeReadBytes | Sum | 60 | Complete | 8 | 155,648.000 | 233,472.000 | N/A |
| EBS-5 | VolumeWriteBytes | Sum | 60 | Complete | 8 | 13,398,016.000 | 43,294,720.000 | N/A |
| EBS-5 | VolumeReadOps | Sum | 60 | Complete | 8 | 10.000 | 21.000 | N/A |
| EBS-5 | VolumeWriteOps | Sum | 60 | Complete | 8 | 508.000 | 1,241.000 | N/A |
| EBS-5 | VolumeTotalReadTime | Sum | 60 | Complete | 8 | 0.003 | 0.007 | N/A |
| EBS-5 | VolumeTotalWriteTime | Sum | 60 | Complete | 8 | 0.526 | 1.378 | N/A |
| EBS-3 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeQueueLength | Average | 60 | Complete | 8 | 0.006 | N/A | N/A |
| EBS-3 | VolumeReadBytes | Sum | 60 | Complete | 8 | 335,872.000 | 552,960.000 | N/A |
| EBS-3 | VolumeWriteBytes | Sum | 60 | Complete | 8 | 15,667,200.000 | 47,525,888.000 | N/A |
| EBS-3 | VolumeReadOps | Sum | 60 | Complete | 8 | 13.000 | 15.000 | N/A |
| EBS-3 | VolumeWriteOps | Sum | 60 | Complete | 8 | 277.000 | 881.000 | N/A |
| EBS-3 | VolumeTotalReadTime | Sum | 60 | Complete | 8 | 0.011 | 0.012 | N/A |
| EBS-3 | VolumeTotalWriteTime | Sum | 60 | Complete | 8 | 0.359 | 1.117 | N/A |
| EBS-4 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeQueueLength | Average | 60 | Complete | 8 | 0.009 | N/A | N/A |
| EBS-4 | VolumeReadBytes | Sum | 60 | Complete | 8 | 151,552.000 | 184,320.000 | N/A |
| EBS-4 | VolumeWriteBytes | Sum | 60 | Complete | 8 | 15,671,296.000 | 37,974,016.000 | N/A |
| EBS-4 | VolumeReadOps | Sum | 60 | Complete | 8 | 4.000 | 10.000 | N/A |
| EBS-4 | VolumeWriteOps | Sum | 60 | Complete | 8 | 544.000 | 1,180.000 | N/A |
| EBS-4 | VolumeTotalReadTime | Sum | 60 | Complete | 8 | 0.002 | 0.004 | N/A |
| EBS-4 | VolumeTotalWriteTime | Sum | 60 | Complete | 8 | 0.574 | 1.282 | N/A |

Counts/bytes/seconds follow the metric name; queue length is an average count and exceeded/stalled checks are binary. “Maximum” is the maximum returned sample of the requested statistic, not necessarily an instantaneous peak. Exceedance buckets are the collector’s count of positive minute samples where provided; they are not allowance-event counts.

</details>

<details><summary>C1: all CloudWatch metric series</summary>

Application bounds: 2026-11-20T14:32:43Z to 2026-11-20T14:36:56Z. Query bounds: 2026-11-20T14:32:00+00:00 to 2026-11-20T14:37:00+00:00. EC2-1–5 and EBS-1–5 are independent anonymized resource labels, not a pairing with N1–N5 or each other.

| Resource | Metric | Query statistic | Period (s) | Status | Samples | Maximum reported sample | Sum of samples | Exceedance buckets |
|---|---|---|---|---|---|---|---|---|
| EC2-5 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 5 | 0.000 | N/A | 0 |
| EC2-5 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 5 | 0.000 | N/A | 0 |
| EC2-5 | NetworkIn | Sum | 60 | Complete | 1 | 133,882,264,557.000 | 133,882,264,557.000 | N/A |
| EC2-5 | NetworkOut | Sum | 60 | Complete | 1 | 82,551,337,145.000 | 82,551,337,145.000 | N/A |
| EC2-2 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 5 | 0.000 | N/A | 0 |
| EC2-2 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 5 | 0.000 | N/A | 0 |
| EC2-2 | NetworkIn | Sum | 60 | Complete | 1 | 93,298,520,763.000 | 93,298,520,763.000 | N/A |
| EC2-2 | NetworkOut | Sum | 60 | Complete | 1 | 60,409,375,757.000 | 60,409,375,757.000 | N/A |
| EC2-3 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 5 | 0.000 | N/A | 0 |
| EC2-3 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 5 | 0.000 | N/A | 0 |
| EC2-3 | NetworkIn | Sum | 60 | Complete | 1 | 130,832,340,736.000 | 130,832,340,736.000 | N/A |
| EC2-3 | NetworkOut | Sum | 60 | Complete | 1 | 81,900,370,180.000 | 81,900,370,180.000 | N/A |
| EC2-1 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 5 | 0.000 | N/A | 0 |
| EC2-1 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 5 | 0.000 | N/A | 0 |
| EC2-1 | NetworkIn | Sum | 60 | Complete | 1 | 137,884,936,624.000 | 137,884,936,624.000 | N/A |
| EC2-1 | NetworkOut | Sum | 60 | Complete | 1 | 85,829,240,752.000 | 85,829,240,752.000 | N/A |
| EC2-4 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 5 | 0.000 | N/A | 0 |
| EC2-4 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 5 | 0.000 | N/A | 0 |
| EC2-4 | NetworkIn | Sum | 60 | Complete | 1 | 135,274,551,935.000 | 135,274,551,935.000 | N/A |
| EC2-4 | NetworkOut | Sum | 60 | Complete | 1 | 84,556,212,748.000 | 84,556,212,748.000 | N/A |
| EBS-1 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeQueueLength | Average | 60 | Complete | 5 | 0.014 | N/A | N/A |
| EBS-1 | VolumeReadBytes | Sum | 60 | Complete | 5 | 1,875,968.000 | 2,502,656.000 | N/A |
| EBS-1 | VolumeWriteBytes | Sum | 60 | Complete | 5 | 16,654,336.000 | 24,272,896.000 | N/A |
| EBS-1 | VolumeReadOps | Sum | 60 | Complete | 5 | 75.000 | 89.000 | N/A |
| EBS-1 | VolumeWriteOps | Sum | 60 | Complete | 5 | 821.000 | 1,204.000 | N/A |
| EBS-1 | VolumeTotalReadTime | Sum | 60 | Complete | 5 | 0.053 | 0.065 | N/A |
| EBS-1 | VolumeTotalWriteTime | Sum | 60 | Complete | 5 | 0.808 | 1.185 | N/A |
| EBS-2 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeQueueLength | Average | 60 | Complete | 5 | 0.004 | N/A | N/A |
| EBS-2 | VolumeReadBytes | Sum | 60 | Complete | 5 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeWriteBytes | Sum | 60 | Complete | 5 | 18,092,032.000 | 27,070,464.000 | N/A |
| EBS-2 | VolumeReadOps | Sum | 60 | Complete | 5 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeWriteOps | Sum | 60 | Complete | 5 | 163.000 | 302.000 | N/A |
| EBS-2 | VolumeTotalReadTime | Sum | 60 | Complete | 5 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeTotalWriteTime | Sum | 60 | Complete | 5 | 0.285 | 0.476 | N/A |
| EBS-5 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeQueueLength | Average | 60 | Complete | 5 | 0.009 | N/A | N/A |
| EBS-5 | VolumeReadBytes | Sum | 60 | Complete | 5 | 9,150,464.000 | 10,043,392.000 | N/A |
| EBS-5 | VolumeWriteBytes | Sum | 60 | Complete | 5 | 13,758,464.000 | 19,984,384.000 | N/A |
| EBS-5 | VolumeReadOps | Sum | 60 | Complete | 5 | 260.000 | 282.000 | N/A |
| EBS-5 | VolumeWriteOps | Sum | 60 | Complete | 5 | 531.000 | 824.000 | N/A |
| EBS-5 | VolumeTotalReadTime | Sum | 60 | Complete | 5 | 0.092 | 0.101 | N/A |
| EBS-5 | VolumeTotalWriteTime | Sum | 60 | Complete | 5 | 0.549 | 0.841 | N/A |
| EBS-3 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeQueueLength | Average | 60 | Complete | 5 | 0.005 | N/A | N/A |
| EBS-3 | VolumeReadBytes | Sum | 60 | Complete | 5 | 11,866,112.000 | 13,299,712.000 | N/A |
| EBS-3 | VolumeWriteBytes | Sum | 60 | Complete | 5 | 15,802,368.000 | 27,422,720.000 | N/A |
| EBS-3 | VolumeReadOps | Sum | 60 | Complete | 5 | 223.000 | 269.000 | N/A |
| EBS-3 | VolumeWriteOps | Sum | 60 | Complete | 5 | 253.000 | 481.000 | N/A |
| EBS-3 | VolumeTotalReadTime | Sum | 60 | Complete | 5 | 0.172 | 0.204 | N/A |
| EBS-3 | VolumeTotalWriteTime | Sum | 60 | Complete | 5 | 0.341 | 0.622 | N/A |
| EBS-4 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeQueueLength | Average | 60 | Complete | 5 | 0.009 | N/A | N/A |
| EBS-4 | VolumeReadBytes | Sum | 60 | Complete | 5 | 5,144,576.000 | 5,423,104.000 | N/A |
| EBS-4 | VolumeWriteBytes | Sum | 60 | Complete | 5 | 12,304,384.000 | 20,520,960.000 | N/A |
| EBS-4 | VolumeReadOps | Sum | 60 | Complete | 5 | 127.000 | 137.000 | N/A |
| EBS-4 | VolumeWriteOps | Sum | 60 | Complete | 5 | 501.000 | 818.000 | N/A |
| EBS-4 | VolumeTotalReadTime | Sum | 60 | Complete | 5 | 0.053 | 0.057 | N/A |
| EBS-4 | VolumeTotalWriteTime | Sum | 60 | Complete | 5 | 0.511 | 0.840 | N/A |

Counts/bytes/seconds follow the metric name; queue length is an average count and exceeded/stalled checks are binary. “Maximum” is the maximum returned sample of the requested statistic, not necessarily an instantaneous peak. Exceedance buckets are the collector’s count of positive minute samples where provided; they are not allowance-event counts.

</details>

<details><summary>C2: all CloudWatch metric series</summary>

Application bounds: 2026-11-20T14:37:46Z to 2026-11-20T14:42:12Z. Query bounds: 2026-11-20T14:37:00+00:00 to 2026-11-20T14:43:00+00:00. EC2-1–5 and EBS-1–5 are independent anonymized resource labels, not a pairing with N1–N5 or each other.

| Resource | Metric | Query statistic | Period (s) | Status | Samples | Maximum reported sample | Sum of samples | Exceedance buckets |
|---|---|---|---|---|---|---|---|---|
| EC2-5 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 6 | 0.000 | N/A | 0 |
| EC2-5 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 6 | 0.000 | N/A | 0 |
| EC2-5 | NetworkIn | Sum | 60 | Complete | 1 | 82,898,495,796.000 | 82,898,495,796.000 | N/A |
| EC2-5 | NetworkOut | Sum | 60 | Complete | 1 | 69,638,335,349.000 | 69,638,335,349.000 | N/A |
| EC2-2 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 6 | 0.000 | N/A | 0 |
| EC2-2 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 6 | 0.000 | N/A | 0 |
| EC2-2 | NetworkIn | Sum | 60 | Complete | 1 | 58,778,531,827.000 | 58,778,531,827.000 | N/A |
| EC2-2 | NetworkOut | Sum | 60 | Complete | 1 | 44,741,407,446.000 | 44,741,407,446.000 | N/A |
| EC2-3 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 6 | 0.000 | N/A | 0 |
| EC2-3 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 6 | 0.000 | N/A | 0 |
| EC2-3 | NetworkIn | Sum | 60 | Complete | 1 | 86,098,871,985.000 | 86,098,871,985.000 | N/A |
| EC2-3 | NetworkOut | Sum | 60 | Complete | 1 | 81,005,237,853.000 | 81,005,237,853.000 | N/A |
| EC2-1 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 6 | 0.000 | N/A | 0 |
| EC2-1 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 6 | 0.000 | N/A | 0 |
| EC2-1 | NetworkIn | Sum | 60 | Complete | 1 | 84,564,085,702.000 | 84,564,085,702.000 | N/A |
| EC2-1 | NetworkOut | Sum | 60 | Complete | 1 | 68,100,900,925.000 | 68,100,900,925.000 | N/A |
| EC2-4 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 6 | 0.000 | N/A | 0 |
| EC2-4 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 6 | 0.000 | N/A | 0 |
| EC2-4 | NetworkIn | Sum | 60 | Complete | 1 | 82,942,717,610.000 | 82,942,717,610.000 | N/A |
| EC2-4 | NetworkOut | Sum | 60 | Complete | 1 | 62,144,666,013.000 | 62,144,666,013.000 | N/A |
| EBS-1 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeQueueLength | Average | 60 | Complete | 6 | 0.006 | N/A | N/A |
| EBS-1 | VolumeReadBytes | Sum | 60 | Complete | 6 | 5,517,312.000 | 6,090,752.000 | N/A |
| EBS-1 | VolumeWriteBytes | Sum | 60 | Complete | 6 | 10,031,104.000 | 24,363,008.000 | N/A |
| EBS-1 | VolumeReadOps | Sum | 60 | Complete | 6 | 79.000 | 111.000 | N/A |
| EBS-1 | VolumeWriteOps | Sum | 60 | Complete | 6 | 367.000 | 991.000 | N/A |
| EBS-1 | VolumeTotalReadTime | Sum | 60 | Complete | 6 | 0.071 | 0.094 | N/A |
| EBS-1 | VolumeTotalWriteTime | Sum | 60 | Complete | 6 | 0.386 | 1.016 | N/A |
| EBS-2 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeQueueLength | Average | 60 | Complete | 6 | 0.005 | N/A | N/A |
| EBS-2 | VolumeReadBytes | Sum | 60 | Complete | 6 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeWriteBytes | Sum | 60 | Complete | 6 | 19,144,704.000 | 34,148,352.000 | N/A |
| EBS-2 | VolumeReadOps | Sum | 60 | Complete | 6 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeWriteOps | Sum | 60 | Complete | 6 | 172.000 | 382.000 | N/A |
| EBS-2 | VolumeTotalReadTime | Sum | 60 | Complete | 6 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeTotalWriteTime | Sum | 60 | Complete | 6 | 0.302 | 0.603 | N/A |
| EBS-5 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeQueueLength | Average | 60 | Complete | 6 | 0.012 | N/A | N/A |
| EBS-5 | VolumeReadBytes | Sum | 60 | Complete | 6 | 5,816,320.000 | 6,385,664.000 | N/A |
| EBS-5 | VolumeWriteBytes | Sum | 60 | Complete | 6 | 18,944,000.000 | 31,367,168.000 | N/A |
| EBS-5 | VolumeReadOps | Sum | 60 | Complete | 6 | 89.000 | 123.000 | N/A |
| EBS-5 | VolumeWriteOps | Sum | 60 | Complete | 6 | 662.000 | 1,045.000 | N/A |
| EBS-5 | VolumeTotalReadTime | Sum | 60 | Complete | 6 | 0.038 | 0.049 | N/A |
| EBS-5 | VolumeTotalWriteTime | Sum | 60 | Complete | 6 | 0.700 | 1.112 | N/A |
| EBS-3 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeQueueLength | Average | 60 | Complete | 6 | 0.006 | N/A | N/A |
| EBS-3 | VolumeReadBytes | Sum | 60 | Complete | 6 | 7,626,752.000 | 9,777,152.000 | N/A |
| EBS-3 | VolumeWriteBytes | Sum | 60 | Complete | 6 | 17,195,008.000 | 24,322,048.000 | N/A |
| EBS-3 | VolumeReadOps | Sum | 60 | Complete | 6 | 126.000 | 208.000 | N/A |
| EBS-3 | VolumeWriteOps | Sum | 60 | Complete | 6 | 273.000 | 455.000 | N/A |
| EBS-3 | VolumeTotalReadTime | Sum | 60 | Complete | 6 | 0.103 | 0.160 | N/A |
| EBS-3 | VolumeTotalWriteTime | Sum | 60 | Complete | 6 | 0.367 | 0.575 | N/A |
| EBS-4 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeQueueLength | Average | 60 | Complete | 6 | 0.005 | N/A | N/A |
| EBS-4 | VolumeReadBytes | Sum | 60 | Complete | 6 | 4,448,256.000 | 6,041,600.000 | N/A |
| EBS-4 | VolumeWriteBytes | Sum | 60 | Complete | 6 | 9,633,792.000 | 26,492,928.000 | N/A |
| EBS-4 | VolumeReadOps | Sum | 60 | Complete | 6 | 76.000 | 148.000 | N/A |
| EBS-4 | VolumeWriteOps | Sum | 60 | Complete | 6 | 298.000 | 898.000 | N/A |
| EBS-4 | VolumeTotalReadTime | Sum | 60 | Complete | 6 | 0.038 | 0.065 | N/A |
| EBS-4 | VolumeTotalWriteTime | Sum | 60 | Complete | 6 | 0.321 | 0.952 | N/A |

Counts/bytes/seconds follow the metric name; queue length is an average count and exceeded/stalled checks are binary. “Maximum” is the maximum returned sample of the requested statistic, not necessarily an instantaneous peak. Exceedance buckets are the collector’s count of positive minute samples where provided; they are not allowance-event counts.

</details>

<details><summary>Q1: all CloudWatch metric series</summary>

Application bounds: 2026-11-20T14:11:45Z to 2026-11-20T14:21:28Z. Query bounds: 2026-11-20T14:11:00+00:00 to 2026-11-20T14:22:00+00:00. EC2-1–5 and EBS-1–5 are independent anonymized resource labels, not a pairing with N1–N5 or each other.

| Resource | Metric | Query statistic | Period (s) | Status | Samples | Maximum reported sample | Sum of samples | Exceedance buckets |
|---|---|---|---|---|---|---|---|---|
| EC2-5 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-5 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-5 | NetworkIn | Sum | 60 | Complete | 2 | 77,271,157,030.000 | 92,488,288,304.000 | N/A |
| EC2-5 | NetworkOut | Sum | 60 | Complete | 2 | 70,726,151,663.000 | 89,250,314,811.000 | N/A |
| EC2-2 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-2 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-2 | NetworkIn | Sum | 60 | Complete | 2 | 57,765,857,202.000 | 64,369,738,230.000 | N/A |
| EC2-2 | NetworkOut | Sum | 60 | Complete | 2 | 54,145,592,122.000 | 64,035,602,781.000 | N/A |
| EC2-3 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-3 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-3 | NetworkIn | Sum | 60 | Complete | 2 | 78,959,970,640.000 | 96,698,028,898.000 | N/A |
| EC2-3 | NetworkOut | Sum | 60 | Complete | 2 | 65,831,355,656.000 | 89,600,296,761.000 | N/A |
| EC2-1 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-1 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-1 | NetworkIn | Sum | 60 | Complete | 2 | 76,793,702,536.000 | 87,527,751,287.000 | N/A |
| EC2-1 | NetworkOut | Sum | 60 | Complete | 2 | 72,589,643,999.000 | 89,182,929,991.000 | N/A |
| EC2-4 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-4 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-4 | NetworkIn | Sum | 60 | Complete | 2 | 76,466,216,108.000 | 84,256,329,573.000 | N/A |
| EC2-4 | NetworkOut | Sum | 60 | Complete | 2 | 73,430,585,890.000 | 87,222,634,574.000 | N/A |
| EBS-1 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeQueueLength | Average | 60 | Complete | 11 | 0.003 | N/A | N/A |
| EBS-1 | VolumeReadBytes | Sum | 60 | Complete | 11 | 90,112.000 | 90,112.000 | N/A |
| EBS-1 | VolumeWriteBytes | Sum | 60 | Complete | 11 | 12,865,536.000 | 41,885,696.000 | N/A |
| EBS-1 | VolumeReadOps | Sum | 60 | Complete | 11 | 1.000 | 1.000 | N/A |
| EBS-1 | VolumeWriteOps | Sum | 60 | Complete | 11 | 124.000 | 473.000 | N/A |
| EBS-1 | VolumeTotalReadTime | Sum | 60 | Complete | 11 | 0.001 | 0.001 | N/A |
| EBS-1 | VolumeTotalWriteTime | Sum | 60 | Complete | 11 | 0.238 | 0.737 | N/A |
| EBS-2 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeQueueLength | Average | 60 | Complete | 11 | 0.004 | N/A | N/A |
| EBS-2 | VolumeReadBytes | Sum | 60 | Complete | 11 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeWriteBytes | Sum | 60 | Complete | 11 | 14,454,784.000 | 65,568,768.000 | N/A |
| EBS-2 | VolumeReadOps | Sum | 60 | Complete | 11 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeWriteOps | Sum | 60 | Complete | 11 | 144.000 | 628.000 | N/A |
| EBS-2 | VolumeTotalReadTime | Sum | 60 | Complete | 11 | 0.000 | 0.000 | N/A |
| EBS-2 | VolumeTotalWriteTime | Sum | 60 | Complete | 11 | 0.245 | 1.067 | N/A |
| EBS-5 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeQueueLength | Average | 60 | Complete | 11 | 0.003 | N/A | N/A |
| EBS-5 | VolumeReadBytes | Sum | 60 | Complete | 11 | 126,976.000 | 126,976.000 | N/A |
| EBS-5 | VolumeWriteBytes | Sum | 60 | Complete | 11 | 13,828,096.000 | 45,010,944.000 | N/A |
| EBS-5 | VolumeReadOps | Sum | 60 | Complete | 11 | 2.000 | 2.000 | N/A |
| EBS-5 | VolumeWriteOps | Sum | 60 | Complete | 11 | 128.000 | 445.000 | N/A |
| EBS-5 | VolumeTotalReadTime | Sum | 60 | Complete | 11 | 0.0008 | 0.0008 | N/A |
| EBS-5 | VolumeTotalWriteTime | Sum | 60 | Complete | 11 | 0.223 | 0.740 | N/A |
| EBS-3 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeQueueLength | Average | 60 | Complete | 11 | 0.003 | N/A | N/A |
| EBS-3 | VolumeReadBytes | Sum | 60 | Complete | 11 | 81,920.000 | 81,920.000 | N/A |
| EBS-3 | VolumeWriteBytes | Sum | 60 | Complete | 11 | 13,869,056.000 | 38,072,320.000 | N/A |
| EBS-3 | VolumeReadOps | Sum | 60 | Complete | 11 | 1.000 | 1.000 | N/A |
| EBS-3 | VolumeWriteOps | Sum | 60 | Complete | 11 | 136.000 | 445.000 | N/A |
| EBS-3 | VolumeTotalReadTime | Sum | 60 | Complete | 11 | 0.001 | 0.001 | N/A |
| EBS-3 | VolumeTotalWriteTime | Sum | 60 | Complete | 11 | 0.224 | 0.685 | N/A |
| EBS-4 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeQueueLength | Average | 60 | Complete | 11 | 0.003 | N/A | N/A |
| EBS-4 | VolumeReadBytes | Sum | 60 | Complete | 11 | 0.000 | 0.000 | N/A |
| EBS-4 | VolumeWriteBytes | Sum | 60 | Complete | 11 | 14,606,336.000 | 44,273,664.000 | N/A |
| EBS-4 | VolumeReadOps | Sum | 60 | Complete | 11 | 0.000 | 0.000 | N/A |
| EBS-4 | VolumeWriteOps | Sum | 60 | Complete | 11 | 99.000 | 470.000 | N/A |
| EBS-4 | VolumeTotalReadTime | Sum | 60 | Complete | 11 | 0.000 | 0.000 | N/A |
| EBS-4 | VolumeTotalWriteTime | Sum | 60 | Complete | 11 | 0.196 | 0.757 | N/A |

Counts/bytes/seconds follow the metric name; queue length is an average count and exceeded/stalled checks are binary. “Maximum” is the maximum returned sample of the requested statistic, not necessarily an instantaneous peak. Exceedance buckets are the collector’s count of positive minute samples where provided; they are not allowance-event counts.

</details>

<details><summary>Q2: all CloudWatch metric series</summary>

Application bounds: 2026-11-20T14:51:32Z to 2026-11-20T15:01:16Z. Query bounds: 2026-11-20T14:51:00+00:00 to 2026-11-20T15:02:00+00:00. EC2-1–5 and EBS-1–5 are independent anonymized resource labels, not a pairing with N1–N5 or each other.

| Resource | Metric | Query statistic | Period (s) | Status | Samples | Maximum reported sample | Sum of samples | Exceedance buckets |
|---|---|---|---|---|---|---|---|---|
| EC2-5 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-5 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 10 | 0.000 | N/A | 0 |
| EC2-5 | NetworkIn | Sum | 60 | Complete | 2 | 78,485,475,310.000 | 85,284,351,660.000 | N/A |
| EC2-5 | NetworkOut | Sum | 60 | Complete | 2 | 76,283,139,243.000 | 90,250,657,167.000 | N/A |
| EC2-2 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-2 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-2 | NetworkIn | Sum | 60 | Complete | 2 | 57,882,752,463.000 | 60,032,721,590.000 | N/A |
| EC2-2 | NetworkOut | Sum | 60 | Complete | 2 | 53,614,136,180.000 | 60,896,120,229.000 | N/A |
| EC2-3 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-3 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-3 | NetworkIn | Sum | 60 | Complete | 2 | 81,059,653,676.000 | 93,017,764,388.000 | N/A |
| EC2-3 | NetworkOut | Sum | 60 | Complete | 2 | 69,837,749,402.000 | 88,170,855,548.000 | N/A |
| EC2-1 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-1 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-1 | NetworkIn | Sum | 60 | Complete | 2 | 76,110,777,254.000 | 81,657,236,877.000 | N/A |
| EC2-1 | NetworkOut | Sum | 60 | Complete | 2 | 74,356,049,301.000 | 87,452,935,635.000 | N/A |
| EC2-4 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-4 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 11 | 0.000 | N/A | 0 |
| EC2-4 | NetworkIn | Sum | 60 | Complete | 2 | 74,888,281,683.000 | 77,074,861,541.000 | N/A |
| EC2-4 | NetworkOut | Sum | 60 | Complete | 2 | 75,985,055,484.000 | 84,361,565,104.000 | N/A |
| EBS-1 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeQueueLength | Average | 60 | Complete | 10 | 0.011 | N/A | N/A |
| EBS-1 | VolumeReadBytes | Sum | 60 | Complete | 11 | 151,552.000 | 180,224.000 | N/A |
| EBS-1 | VolumeWriteBytes | Sum | 60 | Complete | 11 | 16,039,936.000 | 47,755,264.000 | N/A |
| EBS-1 | VolumeReadOps | Sum | 60 | Complete | 11 | 6.000 | 8.000 | N/A |
| EBS-1 | VolumeWriteOps | Sum | 60 | Complete | 11 | 637.000 | 1,806.000 | N/A |
| EBS-1 | VolumeTotalReadTime | Sum | 60 | Complete | 11 | 0.004 | 0.006 | N/A |
| EBS-1 | VolumeTotalWriteTime | Sum | 60 | Complete | 11 | 0.668 | 1.875 | N/A |
| EBS-2 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeQueueLength | Average | 60 | Complete | 11 | 0.004 | N/A | N/A |
| EBS-2 | VolumeReadBytes | Sum | 60 | Complete | 11 | 8,192.000 | 8,192.000 | N/A |
| EBS-2 | VolumeWriteBytes | Sum | 60 | Complete | 11 | 18,505,728.000 | 51,519,488.000 | N/A |
| EBS-2 | VolumeReadOps | Sum | 60 | Complete | 11 | 1.000 | 1.000 | N/A |
| EBS-2 | VolumeWriteOps | Sum | 60 | Complete | 11 | 164.000 | 638.000 | N/A |
| EBS-2 | VolumeTotalReadTime | Sum | 60 | Complete | 11 | 0.000613 | 0.000613 | N/A |
| EBS-2 | VolumeTotalWriteTime | Sum | 60 | Complete | 11 | 0.288 | 0.954 | N/A |
| EBS-5 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeQueueLength | Average | 60 | Complete | 11 | 0.010 | N/A | N/A |
| EBS-5 | VolumeReadBytes | Sum | 60 | Complete | 11 | 368,640.000 | 606,208.000 | N/A |
| EBS-5 | VolumeWriteBytes | Sum | 60 | Complete | 11 | 15,970,304.000 | 39,297,024.000 | N/A |
| EBS-5 | VolumeReadOps | Sum | 60 | Complete | 11 | 18.000 | 27.000 | N/A |
| EBS-5 | VolumeWriteOps | Sum | 60 | Complete | 11 | 568.000 | 1,356.000 | N/A |
| EBS-5 | VolumeTotalReadTime | Sum | 60 | Complete | 11 | 0.007 | 0.010 | N/A |
| EBS-5 | VolumeTotalWriteTime | Sum | 60 | Complete | 11 | 0.596 | 1.437 | N/A |
| EBS-3 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeQueueLength | Average | 60 | Complete | 11 | 0.006 | N/A | N/A |
| EBS-3 | VolumeReadBytes | Sum | 60 | Complete | 11 | 708,608.000 | 1,417,216.000 | N/A |
| EBS-3 | VolumeWriteBytes | Sum | 60 | Complete | 11 | 14,868,480.000 | 40,218,624.000 | N/A |
| EBS-3 | VolumeReadOps | Sum | 60 | Complete | 11 | 18.000 | 43.000 | N/A |
| EBS-3 | VolumeWriteOps | Sum | 60 | Complete | 11 | 312.000 | 844.000 | N/A |
| EBS-3 | VolumeTotalReadTime | Sum | 60 | Complete | 11 | 0.012 | 0.033 | N/A |
| EBS-3 | VolumeTotalWriteTime | Sum | 60 | Complete | 11 | 0.379 | 1.027 | N/A |
| EBS-4 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeQueueLength | Average | 60 | Complete | 11 | 0.011 | N/A | N/A |
| EBS-4 | VolumeReadBytes | Sum | 60 | Complete | 11 | 315,392.000 | 598,016.000 | N/A |
| EBS-4 | VolumeWriteBytes | Sum | 60 | Complete | 11 | 17,100,800.000 | 37,679,104.000 | N/A |
| EBS-4 | VolumeReadOps | Sum | 60 | Complete | 11 | 17.000 | 31.000 | N/A |
| EBS-4 | VolumeWriteOps | Sum | 60 | Complete | 11 | 624.000 | 1,363.000 | N/A |
| EBS-4 | VolumeTotalReadTime | Sum | 60 | Complete | 11 | 0.007 | 0.012 | N/A |
| EBS-4 | VolumeTotalWriteTime | Sum | 60 | Complete | 11 | 0.651 | 1.431 | N/A |

Counts/bytes/seconds follow the metric name; queue length is an average count and exceeded/stalled checks are binary. “Maximum” is the maximum returned sample of the requested statistic, not necessarily an instantaneous peak. Exceedance buckets are the collector’s count of positive minute samples where provided; they are not allowance-event counts.

</details>

<details><summary>QB: all CloudWatch metric series</summary>

Application bounds: 2026-11-20T15:41:10Z to 2026-11-20T15:50:59Z. Query bounds: 2026-11-20T15:41:00+00:00 to 2026-11-20T15:51:00+00:00. EC2-1–5 and EBS-1–5 are independent anonymized resource labels, not a pairing with N1–N5 or each other.

| Resource | Metric | Query statistic | Period (s) | Status | Samples | Maximum reported sample | Sum of samples | Exceedance buckets |
|---|---|---|---|---|---|---|---|---|
| EC2-2 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 10 | 0.000 | N/A | 0 |
| EC2-2 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 10 | 0.000 | N/A | 0 |
| EC2-2 | NetworkIn | Sum | 60 | Complete | 2 | 79,502,461,642.000 | 93,961,830,866.000 | N/A |
| EC2-2 | NetworkOut | Sum | 60 | Complete | 2 | 65,468,194,629.000 | 86,332,176,993.000 | N/A |
| EC2-4 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 10 | 0.000 | N/A | 0 |
| EC2-4 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 10 | 0.000 | N/A | 0 |
| EC2-4 | NetworkIn | Sum | 60 | Complete | 2 | 79,846,362,425.000 | 97,851,661,820.000 | N/A |
| EC2-4 | NetworkOut | Sum | 60 | Complete | 2 | 65,101,717,978.000 | 89,555,166,658.000 | N/A |
| EC2-3 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 10 | 0.000 | N/A | 0 |
| EC2-3 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 10 | 0.000 | N/A | 0 |
| EC2-3 | NetworkIn | Sum | 60 | Complete | 2 | 56,290,656,032.000 | 67,388,379,786.000 | N/A |
| EC2-3 | NetworkOut | Sum | 60 | Complete | 2 | 49,920,866,884.000 | 65,103,620,808.000 | N/A |
| EC2-1 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 10 | 0.000 | N/A | 0 |
| EC2-1 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 10 | 0.000 | N/A | 0 |
| EC2-1 | NetworkIn | Sum | 60 | Complete | 2 | 80,096,861,924.000 | 96,215,280,827.000 | N/A |
| EC2-1 | NetworkOut | Sum | 60 | Complete | 2 | 66,111,911,567.000 | 88,883,689,549.000 | N/A |
| EC2-5 | InstanceEBSIOPSExceededCheck | Maximum | 60 | Complete | 10 | 0.000 | N/A | 0 |
| EC2-5 | InstanceEBSThroughputExceededCheck | Maximum | 60 | Complete | 10 | 0.000 | N/A | 0 |
| EC2-5 | NetworkIn | Sum | 60 | Complete | 2 | 78,894,880,303.000 | 90,139,046,611.000 | N/A |
| EC2-5 | NetworkOut | Sum | 60 | Complete | 2 | 72,978,329,317.000 | 86,793,301,838.000 | N/A |
| EBS-1 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-1 | VolumeQueueLength | Average | 60 | Complete | 10 | 0.005 | N/A | N/A |
| EBS-1 | VolumeReadBytes | Sum | 60 | Complete | 10 | 0.000 | 0.000 | N/A |
| EBS-1 | VolumeWriteBytes | Sum | 60 | Complete | 10 | 21,741,568.000 | 63,569,920.000 | N/A |
| EBS-1 | VolumeReadOps | Sum | 60 | Complete | 10 | 0.000 | 0.000 | N/A |
| EBS-1 | VolumeWriteOps | Sum | 60 | Complete | 10 | 165.000 | 542.000 | N/A |
| EBS-1 | VolumeTotalReadTime | Sum | 60 | Complete | 10 | 0.000 | 0.000 | N/A |
| EBS-1 | VolumeTotalWriteTime | Sum | 60 | Complete | 10 | 0.314 | 0.979 | N/A |
| EBS-3 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-3 | VolumeQueueLength | Average | 60 | Complete | 10 | 0.005 | N/A | N/A |
| EBS-3 | VolumeReadBytes | Sum | 60 | Complete | 10 | 0.000 | 0.000 | N/A |
| EBS-3 | VolumeWriteBytes | Sum | 60 | Complete | 10 | 21,139,456.000 | 53,846,016.000 | N/A |
| EBS-3 | VolumeReadOps | Sum | 60 | Complete | 10 | 0.000 | 0.000 | N/A |
| EBS-3 | VolumeWriteOps | Sum | 60 | Complete | 10 | 166.000 | 528.000 | N/A |
| EBS-3 | VolumeTotalReadTime | Sum | 60 | Complete | 10 | 0.000 | 0.000 | N/A |
| EBS-3 | VolumeTotalWriteTime | Sum | 60 | Complete | 10 | 0.311 | 0.885 | N/A |
| EBS-4 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-4 | VolumeQueueLength | Average | 60 | Complete | 10 | 0.004 | N/A | N/A |
| EBS-4 | VolumeReadBytes | Sum | 60 | Complete | 10 | 110,592.000 | 110,592.000 | N/A |
| EBS-4 | VolumeWriteBytes | Sum | 60 | Complete | 10 | 18,145,280.000 | 67,653,632.000 | N/A |
| EBS-4 | VolumeReadOps | Sum | 60 | Complete | 10 | 2.000 | 2.000 | N/A |
| EBS-4 | VolumeWriteOps | Sum | 60 | Complete | 10 | 145.000 | 559.000 | N/A |
| EBS-4 | VolumeTotalReadTime | Sum | 60 | Complete | 10 | 0.000908 | 0.000908 | N/A |
| EBS-4 | VolumeTotalWriteTime | Sum | 60 | Complete | 10 | 0.272 | 1.031 | N/A |
| EBS-5 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-5 | VolumeQueueLength | Average | 60 | Complete | 10 | 0.004 | N/A | N/A |
| EBS-5 | VolumeReadBytes | Sum | 60 | Complete | 10 | 0.000 | 0.000 | N/A |
| EBS-5 | VolumeWriteBytes | Sum | 60 | Complete | 10 | 18,751,488.000 | 64,122,880.000 | N/A |
| EBS-5 | VolumeReadOps | Sum | 60 | Complete | 10 | 0.000 | 0.000 | N/A |
| EBS-5 | VolumeWriteOps | Sum | 60 | Complete | 10 | 144.000 | 561.000 | N/A |
| EBS-5 | VolumeTotalReadTime | Sum | 60 | Complete | 10 | 0.000 | 0.000 | N/A |
| EBS-5 | VolumeTotalWriteTime | Sum | 60 | Complete | 10 | 0.271 | 1.003 | N/A |
| EBS-2 | VolumeIOPSExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeThroughputExceededCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeStalledIOCheck | Maximum | 60 | Complete | 0 | N/A | N/A | N/A |
| EBS-2 | VolumeQueueLength | Average | 60 | Complete | 10 | 0.003 | N/A | N/A |
| EBS-2 | VolumeReadBytes | Sum | 60 | Complete | 10 | 81,920.000 | 131,072.000 | N/A |
| EBS-2 | VolumeWriteBytes | Sum | 60 | Complete | 10 | 12,656,640.000 | 58,679,296.000 | N/A |
| EBS-2 | VolumeReadOps | Sum | 60 | Complete | 10 | 2.000 | 3.000 | N/A |
| EBS-2 | VolumeWriteOps | Sum | 60 | Complete | 10 | 123.000 | 598.000 | N/A |
| EBS-2 | VolumeTotalReadTime | Sum | 60 | Complete | 10 | 0.002 | 0.003 | N/A |
| EBS-2 | VolumeTotalWriteTime | Sum | 60 | Complete | 10 | 0.207 | 0.940 | N/A |

Counts/bytes/seconds follow the metric name; queue length is an average count and exceeded/stalled checks are binary. “Maximum” is the maximum returned sample of the requested statistic, not necessarily an instantaneous peak. Exceedance buckets are the collector’s count of positive minute samples where provided; they are not allowance-event counts.

</details>

### Driver S3 error observations

Counts below are matching driver log lines, not unique requests, SDK attempts or executor-wide counts. Zero matches do not rule out S3 throttling, latency, connection-pool waits or native retries. No S3 request/latency monitoring was enabled for these runs.

| Matching log lines | O1 | O2 | C1 | C2 | Q1 | Q2 | QB |
|---|---|---|---|---|---|---|---|
| SlowDown | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| HTTP 503 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| S3Exception | 0 | 0 | 0 | 0 | 0 | 0 | 0 |

### Diagnostic-only one-time JVM and Spark executor snapshot

One Spark UI snapshot was captured early in QB, approximately 45 seconds after the application was observed running. These are **partial-run** observations and cannot be compared with full-run totals above. All retained numeric snapshot fields are included below; the anonymized JSON preserves each executor separately. Driver and executor values are separated.

Spark `memoryUsed`, `maxMemory`, `rddBlocks` and `memoryMetrics.*` describe Spark-managed storage/capacity, not total process usage. `peakMemoryMetrics.JVMOffHeapMemory` is JVM non-heap usage, not all native engine memory. `ProcessTree*` zeros are not evidence that process RSS/virtual memory was zero; process-tree monitoring was not enabled. Other reported zeros are retained without interpreting them as supported measurements. Spark peak metrics are peaks reported up to the snapshot and are not guaranteed full-run maxima. Duration/GC fields are milliseconds; memory fields are bytes; `addTime` is an epoch-millisecond timestamp, not a duration. GC count fields and task/block/core fields are counts.

| Reported snapshot field | Driver | Executor coverage | Executor minimum | Executor mean | Executor maximum |
|---|---|---|---|---|---|
| activeTasks | 0 | 14 | 6 | 6.500 | 7 |
| completedTasks | 0 | 14 | 6 | 11.643 | 14 |
| diskUsed | 0 | 14 | 0 | 0 | 0 |
| failedTasks | 0 | 14 | 0 | 0 | 0 |
| isActive | true | 14/14 true | — | — | — |
| isBlacklisted | false | 0/14 true | — | — | — |
| isExcluded | false | 0/14 true | — | — | — |
| maxMemory | 36,318,478,336 | 14 | 31,808,762,675 | 31,808,762,675 | 31,808,762,675 |
| maxTasks | 0 | 14 | 6 | 6 | 6 |
| memoryMetrics.totalOffHeapStorageMemory | 26,843,545,600 | 14 | 26,843,545,600 | 26,843,545,600 | 26,843,545,600 |
| memoryMetrics.totalOnHeapStorageMemory | 9,474,932,736 | 14 | 4,965,217,075 | 4,965,217,075 | 4,965,217,075 |
| memoryMetrics.usedOffHeapStorageMemory | 0 | 14 | 0 | 0 | 0 |
| memoryMetrics.usedOnHeapStorageMemory | 2,925,899 | 14 | 130,062 | 204,119.786 | 267,884 |
| memoryUsed | 2,925,899 | 14 | 130,062 | 204,119.786 | 267,884 |
| peakMemoryMetrics.DirectPoolMemory | 34,684,475 | 14 | 147,460 | 201,047.357 | 264,672 |
| peakMemoryMetrics.JVMHeapMemory | 1,524,899,328 | 14 | 1,595,092,472 | 3,375,725,561.143 | 6,763,917,992 |
| peakMemoryMetrics.JVMOffHeapMemory | 272,284,280 | 14 | 171,872,384 | 186,214,622.286 | 196,568,256 |
| peakMemoryMetrics.MajorGCCount | 0 | 14 | 0 | 0 | 0 |
| peakMemoryMetrics.MajorGCTime | 0 | 14 | 0 | 0 | 0 |
| peakMemoryMetrics.MappedPoolMemory | 0 | 14 | 0 | 0 | 0 |
| peakMemoryMetrics.MinorGCCount | 35 | 14 | 11 | 13.500 | 16 |
| peakMemoryMetrics.MinorGCTime | 187 | 14 | 104 | 164.071 | 210 |
| peakMemoryMetrics.OffHeapExecutionMemory | 0 | 14 | 1,241,513,984 | 1,369,140,662.857 | 1,610,612,736 |
| peakMemoryMetrics.OffHeapStorageMemory | 8,388,608 | 14 | 0 | 0 | 0 |
| peakMemoryMetrics.OffHeapUnifiedMemory | 8,388,608 | 14 | 1,241,513,984 | 1,369,140,662.857 | 1,610,612,736 |
| peakMemoryMetrics.OnHeapExecutionMemory | 0 | 14 | 0 | 0 | 0 |
| peakMemoryMetrics.OnHeapStorageMemory | 16,436,029 | 14 | 442,112 | 919,783.571 | 1,480,286 |
| peakMemoryMetrics.OnHeapUnifiedMemory | 16,436,029 | 14 | 442,112 | 919,783.571 | 1,480,286 |
| peakMemoryMetrics.ProcessTreeJVMRSSMemory | 0 | 14 | 0 | 0 | 0 |
| peakMemoryMetrics.ProcessTreeJVMVMemory | 0 | 14 | 0 | 0 | 0 |
| peakMemoryMetrics.ProcessTreeOtherRSSMemory | 0 | 14 | 0 | 0 | 0 |
| peakMemoryMetrics.ProcessTreeOtherVMemory | 0 | 14 | 0 | 0 | 0 |
| peakMemoryMetrics.ProcessTreePythonRSSMemory | 0 | 14 | 0 | 0 | 0 |
| peakMemoryMetrics.ProcessTreePythonVMemory | 0 | 14 | 0 | 0 | 0 |
| peakMemoryMetrics.TotalGCTime | 187 | 14 | 104 | 164.071 | 210 |
| rddBlocks | 0 | 14 | 0 | 0 | 0 |
| resourceProfileId | 0 | 14 | 0 | 0 | 0 |
| totalCores | 0 | 14 | 6 | 6 | 6 |
| totalDuration | 51,789 | 14 | 59,841 | 84,040.500 | 97,268 |
| totalGCTime | 187 | 14 | 605 | 843.071 | 1,058 |
| totalInputBytes | 0 | 14 | 744,318,404 | 1,371,776,962.143 | 1,596,894,569 |
| totalShuffleRead | 0 | 14 | 0 | 41,113.143 | 575,584 |
| totalShuffleWrite | 0 | 14 | 0 | 48,318,145.571 | 140,870,217 |
| totalTasks | 0 | 14 | 13 | 18.143 | 20 |

`failedTasksByException` was empty for the driver and all executors in this early snapshot. Arrays/resource labels and log URLs are operational metadata rather than metrics and are omitted from the public export. The runtime probe independently confirmed `-Xms8192m`, `-Xmx8192m`, the ARM64 Velox library and bundled Iceberg version. All 82 captured diagnostic rewrite plans contained native sort and shuffle.

### Collection limits

No JVM heap-occupancy time series, allocation rates, GC pause distribution, full-run per-executor JVM GC totals, detailed network allowances, local-NVMe throughput limits, CPU throttling, or end-to-end S3 latency data exists for this suite. The diagnostic’s early JVM snapshot does not replace those missing full-run measurements. Basic utilization and task counters support comparisons of observed resource use; they cannot establish the dominant bottleneck or explain causation by themselves.

All seven measurements completed successfully and their input snapshots were restored. Benchmark compute/network teardown was verified after both suites; input data and results were retained.

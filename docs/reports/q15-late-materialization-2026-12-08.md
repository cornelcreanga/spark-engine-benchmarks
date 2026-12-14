# Q15: zero-match late materialization — 8 December 2026

**Purpose:** test whether an engine avoids reading a large MAP payload when a
filter on a separate scalar column rejects every row.

The input was a retained Iceberg snapshot: **70,074,037 synthetic OCSF events,
474 Parquet files, 198.99 GiB**, sorted by `eventtype,cid,sid`. `attributes` is
`MAP<STRING,STRING>`. All engines used the same files and snapshot.

```sql
SELECT eventid,
       to_json(map_from_entries(array_sort(map_entries(attributes)))) AS attributes
FROM bench.events.events_map_processmix_ps5_200g_v1
VERSION AS OF 1363041459370585475
WHERE eventid = '80000000-0000-4000-8000-000000000000';
```

An untimed COUNT confirmed that this event ID is absent. **All 474 files survived
Iceberg event-ID min/max bounds**, preventing metadata-only whole-table rejection.
Trino used equivalent SQL. A distributed fingerprint sink consumed the projected
payload, preventing its elimination as unused output.

**Setup:** GKE, two `c4a-highmem-16-lssd` ARM nodes (16 cores/128 GiB each);
five workers limited to five CPUs and 38 GiB each. Spark: six task slots/worker;
Trino: six maximum worker execution threads, `task.concurrency=8`.
Spark **4.1.4**, Comet **1.2.0**, Trino **484**, Iceberg **1.12.0**; ZSTD.
One warm-up, then two measured runs per engine.

| Engine | Run 1 | Run 2 | Median | Reported input per run |
|---|---:|---:|---:|---:|
| OSS Spark | 81.27 s | 71.81 s | **76.54 s** | **161.02 GiB** |
| Comet | 4.66 s | 4.47 s | **4.56 s** | **2.52 GiB** |
| Trino | 14.51 s | 13.34 s | **13.92 s** | **1.85 GiB** |

**All executions returned zero rows and matching fingerprints.** Comet was
**16.8× faster** than OSS, with **64× less reported input**. Trino was **5.5×
faster** by server elapsed time. Trino client wall times were 18.50/17.24 s,
including HTTP/port-forward overhead; the table uses server time. Spark uses
driver wall time, including the sink.

**How late materialization helps:** a reader evaluates `eventid` first, then reads
and decodes `attributes` only for surviving rows. With no survivors, most payload
work can be skipped. Reading the predicate column, Parquet metadata and read-ahead
buffers still costs I/O, so an empty result does not imply near-zero reads.

**Observed behavior:** OSS Spark's large input is consistent with reading the MAP
payload before rejecting rows. Comet and Trino avoided most of that input.
Comet's native scan was confirmed by runtime counters: **2,703,089,388 bytes and
2,114 processed splits** per execution. This supports payload avoidance, but
row-group, dictionary or page pruning may contribute. Without page-level counters,
we cannot attribute every skipped byte specifically to late materialization.

**Limits:** reader bytes are not identical GCS wire-byte measurements. Trino data
and cross-query metadata caches were disabled and checked live; Spark had no
explicit DataFrame cache. OS/provider caches were not flushed. Compute was removed;
the dataset was retained.

-- Public calibration statistics from LANL "Comprehensive, Multi-Source Cyber-Security Events"
-- (https://csr.lanl.gov/data/cyber1/, CC0). Run from the work directory holding proc.parquet and
-- dns.parquet (scripts/data/lanl/build-public-stats.sh creates them):
--   duckdb -json -c ".read scripts/data/lanl/public-stats.sql" > lanl-stats.json
-- Times are seconds from the dataset start; hour = t // 3600. Process names, users, and
-- computers are de-identified (P16, U12@DOM1, C586), so only shapes are used, never names.
SET threads = 10;
SET memory_limit = '12GB';

-- S1. Process starts per active computer-hour (heavy tail of per-machine launch rates).
WITH h AS (
  SELECT comp, t // 3600 AS hr, count(*) AS starts
  FROM 'proc.parquet' WHERE act = 'Start' GROUP BY ALL
)
SELECT 'S1_starts_per_computer_hour' AS stat, count(*) AS computer_hours,
       quantile_cont(starts, 0.5) AS p50, quantile_cont(starts, 0.9) AS p90,
       quantile_cont(starts, 0.99) AS p99, max(starts) AS max
FROM h;

-- S2. Diurnal and weekly shape: starts per hour of day and per day of week, relative to the mean.
--     The dataset does not state its wall-clock start, so offsets are relative to t = 0.
SELECT 'S2_hour_of_day' AS stat, (t // 3600) % 24 AS hour_offset, count(*) AS starts
FROM 'proc.parquet' WHERE act = 'Start' GROUP BY ALL ORDER BY hour_offset;
SELECT 'S2_day_of_week' AS stat, (t // 86400) % 7 AS day_offset, count(*) AS starts
FROM 'proc.parquet' WHERE act = 'Start' GROUP BY ALL ORDER BY day_offset;

-- S3. Process-name concentration within one hour (busiest hour) and over the full dataset.
WITH busiest AS (
  SELECT t // 3600 AS hr FROM 'proc.parquet' WHERE act = 'Start'
  GROUP BY ALL ORDER BY count(*) DESC LIMIT 1
), names AS (
  SELECT proc, count(*) AS n FROM 'proc.parquet'
  WHERE act = 'Start' AND t // 3600 = (SELECT hr FROM busiest) GROUP BY ALL
), ranked AS (
  SELECT n, row_number() OVER (ORDER BY n DESC) AS rnk, sum(n) OVER () AS total FROM names
)
SELECT 'S3_names_busiest_hour' AS stat, max(total) AS starts, count(*) AS distinct_names,
       sum(n) FILTER (rnk <= 10) / max(total) AS top10_share,
       sum(n) FILTER (rnk <= 100) / max(total) AS top100_share,
       sum(n) FILTER (rnk <= 1000) / max(total) AS top1000_share,
       count(*) FILTER (n = 1) AS singleton_names
FROM ranked;
WITH names AS (
  SELECT proc, count(*) AS n FROM 'proc.parquet' WHERE act = 'Start' GROUP BY ALL
), ranked AS (
  SELECT n, row_number() OVER (ORDER BY n DESC) AS rnk, sum(n) OVER () AS total FROM names
)
SELECT 'S3_names_all' AS stat, max(total) AS starts, count(*) AS distinct_names,
       sum(n) FILTER (rnk <= 10) / max(total) AS top10_share,
       sum(n) FILTER (rnk <= 100) / max(total) AS top100_share,
       sum(n) FILTER (rnk <= 1000) / max(total) AS top1000_share,
       count(*) FILTER (n = 1) AS singleton_names
FROM ranked;

-- S4. Distinct process names per computer-hour (per-machine vocabulary).
WITH h AS (
  SELECT comp, t // 3600 AS hr, count(DISTINCT proc) AS names
  FROM 'proc.parquet' WHERE act = 'Start' GROUP BY ALL
)
SELECT 'S4_names_per_computer_hour' AS stat, quantile_cont(names, 0.5) AS p50,
       quantile_cont(names, 0.9) AS p90, quantile_cont(names, 0.99) AS p99, avg(names) AS mean
FROM h;

-- S5. Lifetimes. LANL has no process IDs, so each End is paired with the latest earlier Start of
--     the same (computer, user, process). Repeated launches make this an estimate (1 s resolution).
WITH s AS (SELECT comp, usr, proc, t FROM 'proc.parquet' WHERE act = 'Start'),
     e AS (SELECT comp, usr, proc, t FROM 'proc.parquet' WHERE act = 'End'),
     paired AS (
       SELECT e.t - s.t AS lifetime
       FROM e ASOF JOIN s ON e.comp = s.comp AND e.usr = s.usr AND e.proc = s.proc AND e.t >= s.t
     )
SELECT 'S5_lifetime_seconds' AS stat, count(*) AS paired_ends,
       (SELECT count(*) FROM e) AS ends, (SELECT count(*) FROM s) AS starts,
       quantile_cont(lifetime, 0.5) AS p50, quantile_cont(lifetime, 0.9) AS p90,
       quantile_cont(lifetime, 0.99) AS p99, avg((lifetime < 3600)::INT) AS ended_within_hour
FROM paired;

-- S6. Users per computer-hour and computers per user (identity reuse).
WITH h AS (
  SELECT comp, t // 3600 AS hr, count(DISTINCT usr) AS users
  FROM 'proc.parquet' WHERE act = 'Start' GROUP BY ALL
)
SELECT 'S6_users_per_computer_hour' AS stat, quantile_cont(users, 0.5) AS p50,
       quantile_cont(users, 0.99) AS p99, avg(users) AS mean
FROM h;

-- S7. DNS: lookups and distinct resolved names per source computer-hour; name concentration.
WITH h AS (
  SELECT src, t // 3600 AS hr, count(*) AS lookups, count(DISTINCT resolved) AS names
  FROM 'dns.parquet' GROUP BY ALL
)
SELECT 'S7_dns_per_computer_hour' AS stat, count(*) AS computer_hours,
       quantile_cont(lookups, 0.5) AS lookups_p50, quantile_cont(lookups, 0.99) AS lookups_p99,
       quantile_cont(names, 0.5) AS names_p50, quantile_cont(names, 0.99) AS names_p99,
       avg(names) AS names_mean
FROM h;
WITH names AS (SELECT resolved, count(*) AS n FROM 'dns.parquet' GROUP BY ALL),
     ranked AS (SELECT n, row_number() OVER (ORDER BY n DESC) AS rnk, sum(n) OVER () AS total FROM names)
SELECT 'S7_dns_names_all' AS stat, max(total) AS lookups, count(*) AS distinct_names,
       sum(n) FILTER (rnk <= 10) / max(total) AS top10_share,
       sum(n) FILTER (rnk <= 100) / max(total) AS top100_share
FROM ranked;

-- S8. Totals for event-mix context.
SELECT 'S8_totals' AS stat,
       (SELECT count(*) FILTER (act = 'Start') FROM 'proc.parquet') AS proc_starts,
       (SELECT count(*) FILTER (act = 'End') FROM 'proc.parquet') AS proc_ends,
       (SELECT count(DISTINCT comp) FROM 'proc.parquet') AS computers,
       (SELECT max(t) FROM 'proc.parquet') AS last_second,
       (SELECT count(*) FROM 'dns.parquet') AS dns_lookups;

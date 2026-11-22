-- Public calibration statistics from DARPA OpTC benign eCAR data (public domain).
-- Run in the work dir after scripts/data/optc/build-public-stats.sh converts the downloaded
-- *.ecar*.json.gz files to ecar.parquet:
--   duckdb -json -c ".read scripts/data/optc/public-stats.sql" > optc-stats.json
-- Only aggregate shapes are used; host, user, and path values are lab artefacts and are never
-- copied into the profile verbatim except for generic Windows system binaries (see O4b).
SET threads = 10;
SET memory_limit = '12GB';

CREATE TEMP VIEW e AS SELECT * FROM 'ecar.parquet';

-- O1. Event mix by object/action, and the per-host-hour rate of each.
SELECT 'O1_mix' AS stat, object, action, count(*) AS events,
       count(*) / sum(count(*)) OVER () AS share,
       count(DISTINCT hostname) AS hosts
FROM e GROUP BY ALL ORDER BY events DESC;

-- O2. Process creates per host-hour (rate tail).
WITH h AS (
  SELECT hostname, date_trunc('hour', ts) AS hr, count(*) AS n
  FROM e WHERE object = 'PROCESS' AND action = 'CREATE' GROUP BY ALL
)
SELECT 'O2_creates_per_host_hour' AS stat, count(*) AS host_hours,
       quantile_cont(n, 0.5) AS p50, quantile_cont(n, 0.9) AS p90,
       quantile_cont(n, 0.99) AS p99, max(n) AS max
FROM h;

-- O3. Command lines: cardinality and length.
SELECT 'O3_cmdline' AS stat, count(*) AS creates,
       approx_count_distinct(cmd) AS distinct_cmdlines,
       approx_count_distinct(cmd) / count(*) AS distinct_rate,
       quantile_cont(length(cmd), 0.5) AS len_p50, quantile_cont(length(cmd), 0.99) AS len_p99,
       avg((cmd IS NULL OR cmd = '')::INT) AS empty_rate
FROM e WHERE object = 'PROCESS' AND action = 'CREATE';

-- O4. Image (executable basename) concentration.
WITH names AS (
  SELECT lower(regexp_extract(image, '[^\\\\/]+$')) AS name, count(*) AS n
  FROM e WHERE object = 'PROCESS' AND action = 'CREATE' GROUP BY ALL
), ranked AS (
  SELECT n, row_number() OVER (ORDER BY n DESC) AS rnk, sum(n) OVER () AS total FROM names
)
SELECT 'O4_images' AS stat, max(total) AS creates, count(*) AS distinct_images,
       sum(n) FILTER (rnk <= 10) / max(total) AS top10_share,
       sum(n) FILTER (rnk <= 100) / max(total) AS top100_share,
       count(*) FILTER (n = 1) AS singleton_images
FROM ranked;
-- O4b. Top 100 executable basenames (a standard Windows 10 image: generic system binaries).
SELECT 'O4b_top_images' AS stat, lower(regexp_extract(image, '[^\\\\/]+$')) AS name, count(*) AS n
FROM e WHERE object = 'PROCESS' AND action = 'CREATE' GROUP BY ALL ORDER BY n DESC LIMIT 100;

-- O5. Process tree: children per parent (hostname, ppid) and lifetime create -> terminate by pid.
WITH c AS (
  SELECT hostname, ppid, count(*) AS kids
  FROM e WHERE object = 'PROCESS' AND action = 'CREATE' AND ppid IS NOT NULL GROUP BY ALL
)
SELECT 'O5_kids_per_parent' AS stat, count(*) AS parents, quantile_cont(kids, 0.5) AS p50,
       quantile_cont(kids, 0.9) AS p90, quantile_cont(kids, 0.99) AS p99, max(kids) AS max
FROM c;
WITH s AS (SELECT hostname, pid, ts FROM e WHERE object = 'PROCESS' AND action = 'CREATE'),
     t AS (SELECT hostname, pid, ts FROM e WHERE object = 'PROCESS' AND action = 'TERMINATE'),
     p AS (
       SELECT epoch_ms(t.ts) - epoch_ms(s.ts) AS ms
       FROM t ASOF JOIN s ON t.hostname = s.hostname AND t.pid = s.pid AND t.ts >= s.ts
     )
SELECT 'O5_lifetime_ms' AS stat, count(*) AS paired, (SELECT count(*) FROM t) AS terminates,
       quantile_cont(ms, 0.5) AS p50, quantile_cont(ms, 0.9) AS p90, quantile_cont(ms, 0.99) AS p99,
       avg((ms < 3600000)::INT) AS ended_within_hour
FROM p;

-- O6. Linkage: FLOW START / FILE CREATE+WRITE / MODULE LOAD events per actor process (hostname, pid)
--     per hour.
SELECT 'O6_per_process' AS stat, object, count(*) AS processes,
       quantile_cont(n, 0.5) AS p50, quantile_cont(n, 0.99) AS p99
FROM (
  SELECT object, hostname, pid, date_trunc('hour', ts) AS hr, count(*) AS n
  FROM e
  WHERE (object = 'FLOW' AND action = 'START')
     OR (object = 'FILE' AND action IN ('CREATE', 'WRITE'))
     OR (object = 'MODULE' AND action = 'LOAD')
  GROUP BY ALL
) GROUP BY ALL;

-- O7. Network: protocol, direction, destination-port mix, remote IP diversity per host-hour.
SELECT 'O7_flows' AS stat, l4protocol, direction, count(*) AS flows,
       count(*) / sum(count(*)) OVER () AS share,
       approx_count_distinct(dest_ip) AS distinct_dest_ips,
       approx_count_distinct(dest_port) AS distinct_dest_ports
FROM e WHERE object = 'FLOW' AND action = 'START' GROUP BY ALL ORDER BY flows DESC;
SELECT 'O7_top_ports' AS stat, l4protocol, dest_port, count(*) AS flows
FROM e WHERE object = 'FLOW' AND action = 'START' AND direction = 'outbound'
GROUP BY ALL ORDER BY flows DESC LIMIT 40;
WITH h AS (
  SELECT hostname, date_trunc('hour', ts) AS hr, count(DISTINCT dest_ip) AS ips
  FROM e WHERE object = 'FLOW' AND action = 'START' AND direction = 'outbound' GROUP BY ALL
)
SELECT 'O7_dest_ips_per_host_hour' AS stat, quantile_cont(ips, 0.5) AS p50,
       quantile_cont(ips, 0.99) AS p99 FROM h;

-- O8. File writes: extension mix and path diversity.
SELECT 'O8_file_ext' AS stat,
       lower(regexp_extract(file_path, '\.([A-Za-z0-9]{1,8})$', 1)) AS extension,
       count(*) AS events, approx_count_distinct(file_path) AS distinct_paths,
       quantile_cont(length(file_path), 0.5) AS path_len_p50
FROM e WHERE object = 'FILE' AND action IN ('CREATE', 'WRITE') AND file_path IS NOT NULL
GROUP BY ALL ORDER BY events DESC LIMIT 60;

-- O9. Scale context.
SELECT 'O9_totals' AS stat, count(*) AS events, count(DISTINCT hostname) AS hosts,
       min(ts) AS first_ts, max(ts) AS last_ts
FROM e;

-- O6x / O7x. As O6 and O1, excluding the testbed's inbound UDP multicast heartbeat (95% of
-- FLOW START in the 19 Sep sample, one stream to 225.0.0.1:5000), which is not user activity.
WITH e AS (SELECT * FROM 'ecar.parquet' WHERE NOT (object = 'FLOW' AND l4protocol = '17' AND direction = 'inbound')),
c AS (
  SELECT CASE WHEN object = 'FLOW' AND action = 'START' THEN 'FLOW'
              WHEN object = 'FILE' AND action IN ('CREATE', 'WRITE', 'MODIFY', 'DELETE', 'RENAME') THEN 'FILE'
              WHEN object = 'MODULE' AND action = 'LOAD' THEN 'MODULE' END AS kind,
         hostname, pid, date_trunc('hour', ts) AS hr, count(*) AS n
  FROM e GROUP BY ALL HAVING kind IS NOT NULL
)
SELECT 'O6x_per_process' AS stat, kind, count(*) AS processes, quantile_cont(n, 0.5) AS p50,
       quantile_cont(n, 0.9) AS p90, quantile_cont(n, 0.99) AS p99, max(n) AS max
FROM c GROUP BY ALL;
SELECT 'O7x_heartbeat_excluded' AS stat, count(*) AS flows FROM 'ecar.parquet'
WHERE object = 'FLOW' AND action = 'START' AND NOT (l4protocol = '17' AND direction = 'inbound');

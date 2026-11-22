-- Logon-type mix and logons per destination computer-hour from LANL auth.txt.gz (streamed; 7.2 GB).
--   duckdb -json -c ".read scripts/data/lanl/auth-stats.sql" > lanl-auth-stats.json   (in the work dir)
SET threads = 10;
SET memory_limit = '12GB';

CREATE TEMP TABLE logons AS
SELECT t, dst_comp, logon_type, auth_type, success
FROM read_csv('~/auth.txt.gz', header = false, columns = {
  't': 'BIGINT', 'src_usr': 'VARCHAR', 'dst_usr': 'VARCHAR', 'src_comp': 'VARCHAR',
  'dst_comp': 'VARCHAR', 'auth_type': 'VARCHAR', 'logon_type': 'VARCHAR',
  'orientation': 'VARCHAR', 'success': 'VARCHAR'})
WHERE orientation = 'LogOn';

-- A1. Logon-type mix (Network, Service, Interactive, Batch, Unlock, RemoteInteractive, ...).
SELECT 'A1_logon_type' AS stat, logon_type, count(*) AS logons,
       count(*) / sum(count(*)) OVER () AS share,
       avg((success = 'Success')::INT) AS success_rate
FROM logons GROUP BY ALL ORDER BY logons DESC;

-- A2. Logons per destination computer-hour.
WITH h AS (SELECT dst_comp, t // 3600 AS hr, count(*) AS n FROM logons GROUP BY ALL)
SELECT 'A2_logons_per_computer_hour' AS stat, quantile_cont(n, 0.5) AS p50,
       quantile_cont(n, 0.9) AS p90, quantile_cont(n, 0.99) AS p99, max(n) AS max
FROM h;

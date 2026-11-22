#!/usr/bin/env bash
# Computes the public calibration statistics from the LANL 2015 dataset with DuckDB.
# Usage: scripts/data/lanl/build-public-stats.sh DOWNLOAD_DIR WORK_DIR
#   DOWNLOAD_DIR holds proc.txt.gz, dns.txt.gz, and auth.txt.gz from https://csr.lanl.gov/data/cyber1/
#   WORK_DIR receives proc.parquet, dns.parquet, lanl-stats.json, and lanl-auth-stats.json.
# Only aggregate statistics leave WORK_DIR; the raw data stays outside the repository.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
downloads="$(cd "$1" && pwd)"
mkdir -p "$2" && cd "$2"
if [[ ! -f proc.parquet || ! -f dns.parquet ]]; then
  duckdb -c "
    SET threads=10; SET memory_limit='12GB';
    COPY (SELECT * FROM read_csv('$downloads/proc.txt.gz', header=false,
      columns={'t':'BIGINT','usr':'VARCHAR','comp':'VARCHAR','proc':'VARCHAR','act':'VARCHAR'}))
      TO 'proc.parquet' (FORMAT parquet, COMPRESSION zstd);
    COPY (SELECT * FROM read_csv('$downloads/dns.txt.gz', header=false,
      columns={'t':'BIGINT','src':'VARCHAR','resolved':'VARCHAR'}))
      TO 'dns.parquet' (FORMAT parquet, COMPRESSION zstd);"
fi
duckdb -json -c ".read $here/public-stats.sql" > lanl-stats.json
sed "s|~/auth.txt.gz|$downloads/auth.txt.gz|" "$here/auth-stats.sql" > auth-stats.sql
duckdb -json -c ".read auth-stats.sql" > lanl-auth-stats.json
echo "Statistics: $PWD/lanl-stats.json $PWD/lanl-auth-stats.json"

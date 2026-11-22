#!/usr/bin/env bash
# Converts downloaded OpTC eCAR files to one Parquet file, then computes the public statistics.
# Usage: scripts/data/optc/build-public-stats.sh DOWNLOAD_DIR WORK_DIR
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
downloads="$(cd "$1" && pwd)"
mkdir -p "$2" && cd "$2"
if [[ ! -f ecar.parquet ]]; then
  duckdb -c "
    SET threads=10; SET memory_limit='12GB'; SET preserve_insertion_order=false;
    COPY (
      SELECT hostname, object, action, pid, ppid,
             CAST(timestamp AS TIMESTAMPTZ) AS ts,
             properties->>'command_line' AS cmd,
             properties->>'image_path' AS image,
             properties->>'parent_image_path' AS parent_image,
             properties->>'file_path' AS file_path,
             properties->>'dest_ip' AS dest_ip,
             properties->>'dest_port' AS dest_port,
             properties->>'l4protocol' AS l4protocol,
             properties->>'direction' AS direction
      FROM read_json('$downloads/*.json.gz', format='newline_delimited',
                     columns={'hostname':'VARCHAR','object':'VARCHAR','action':'VARCHAR',
                              'pid':'BIGINT','ppid':'BIGINT','timestamp':'VARCHAR','properties':'JSON'},
                     ignore_errors=true)
    ) TO 'ecar.parquet' (FORMAT parquet, COMPRESSION zstd);"
fi
duckdb -json -c ".read $here/public-stats.sql" > optc-stats.json
echo "Statistics: $PWD/optc-stats.json"

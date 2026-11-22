#!/usr/bin/env bash
# Downloads one OpTC benign eCAR day folder (public domain, DARPA) from its public Google Drive share.
# Usage: scripts/data/optc/download-day.sh DAY_FOLDER_ID OUT_DIR
#   19Sep19 benign: 1Qp3iIo2Hn3MrmN09Io4hA1loNEd7MAuR (top-level folder 1n3kkS3KR31KUegn42yk3-e6JkZvf0Caa)
# Each host-range file (25 hosts) is ~1.7 GB of gzipped JSON lines. Existing complete files are skipped.
set -euo pipefail
day="$1"; out="$2"; mkdir -p "$out"
list() {
  curl -sS -L --max-time 60 "https://drive.google.com/embeddedfolderview?id=$1" | python3 -c '
import sys, re, html
for m in re.finditer(r"<a href=\"([^\"]+)\"[^>]*>.*?flip-entry-title\">([^<]+)<", sys.stdin.read(), re.S):
    print(html.unescape(m.group(2)) + "\t" + re.sub(r".*(?:folders/|id=|/d/)([A-Za-z0-9_-]+).*", r"\1", m.group(1)))'
}
list "$day" | head -n "${OPTC_RANGES:-1000}" | while IFS=$'\t' read -r range folder; do
  list "$folder" | while IFS=$'\t' read -r name id; do
    target="$out/$name"
    if [[ -f "$target" ]] && gzip -t "$target" 2>/dev/null; then echo "skip $name"; continue; fi
    page=$(curl -sS -L --max-time 60 "https://drive.usercontent.google.com/download?id=$id&export=download")
    uuid=$(grep -oE 'name="uuid" value="[^"]*"' <<<"$page" | cut -d'"' -f4)
    echo "download $name"
    curl -sS -L --retry 5 --retry-delay 10 -C - -o "$target.part" \
      "https://drive.usercontent.google.com/download?id=$id&export=download&confirm=t&uuid=$uuid"
    if ! gzip -t "$target.part" 2>/dev/null; then
      # Drive serves an HTML page (often "Quota exceeded") instead of the file when its anonymous
      # download quota for a shared file is used up; retry later, or download it in a browser.
      echo "FAILED $name: $(grep -o '<title>[^<]*' "$target.part" | head -1 | sed 's/<title>//')" >&2
      rm -f "$target.part"
      continue
    fi
    mv "$target.part" "$target"
  done
done

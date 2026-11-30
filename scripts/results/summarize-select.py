#!/usr/bin/env python3
"""Summarize paired SELECT runs; select the latest complete run for each query/table."""
import argparse
import csv
import json
from pathlib import Path
import statistics


def summarize(paths):
    executions = []
    for path in paths:
        source = Path(path) / 'executions.jsonl'
        if source.exists():
            status = Path(path) / 'status.json'
            if not status.exists() or json.loads(status.read_text()).get('status') != 'success':
                raise ValueError(f'Run is incomplete or failed: {path}')
            executions.extend(dict(json.loads(line), source=str(path)) for line in source.read_text().splitlines())
    selected = {}
    for item in executions:
        if item.get('query') and not item.get('warmup') and item['status'] == 'success':
            selected[(item['query'], item['table'], item['repetition'])] = item
    rows = []
    for query, table in sorted({(key[0],key[1]) for key in selected}):
        records = [r for (q,t,_),r in sorted(selected.items()) if q == query and t == table]
        times = [r['wallSeconds'] for r in records]
        row = dict(query=query, table=table, repetitions=len(times), seconds=times,
                   medianSeconds=statistics.median(times), minSeconds=min(times), maxSeconds=max(times))
        for name, scale in [('executorCpuNs',1e9), ('executorRunMs',1000), ('jvmGcMs',1000),
                            ('shuffleReadBytes',1), ('shuffleWriteBytes',1), ('inputBytes',1),
                            ('memoryBytesSpilled',1), ('diskBytesSpilled',1), ('taskAttempts',1),
                            ('maxTaskPeakExecutionMemoryBytes',1)]:
            display = {'executorCpuNs':'executorCpuSeconds', 'executorRunMs':'executorRunSeconds', 'jvmGcMs':'jvmGcSeconds'}.get(name, name)
            row['mean_' + display] = statistics.mean(r['taskMetrics'][name] / scale for r in records)
        rows.append(row)
    return rows


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('runs', nargs='+', type=Path)
    p.add_argument('--output', required=True, type=Path)
    args = p.parse_args()
    rows = summarize(args.runs)
    if not rows:
        p.error('No successful measured SELECT executions found')
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / 'select-summary.json').write_text(json.dumps(rows, indent=2))
    with (args.output / 'select-summary.csv').open('w') as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    lines = ['# SELECT timing summary', '',
             'Measured repetitions only. Wall time includes distributed result consumption.',
             'MAP / VARIANT above 1 means VARIANT is faster; below 1 means MAP is faster.', '',
             '| Query | MAP median (s) | VARIANT median (s) | MAP / VARIANT |',
             '|---|---:|---:|---:|']
    by_key = {(r['query'],r['table']):r for r in rows}
    for query in sorted({r['query'] for r in rows}):
        if (query,'map') not in by_key or (query,'variant') not in by_key:
            continue
        m,v = by_key[query,'map']['medianSeconds'],by_key[query,'variant']['medianSeconds']
        lines.append(f'| {query} | {m:.3f} | {v:.3f} | {m/v:.2f} |')
    lines.extend(['', 'CPU/run/GC means in the JSON/CSV are seconds. Byte counters remain bytes.',
                  'See the run manifests, key-selection evidence and plans before interpreting ratios.', ''])
    (args.output / 'select-summary.md').write_text('\n'.join(lines))
    print(args.output / 'select-summary.md')


if __name__ == '__main__':
    main()

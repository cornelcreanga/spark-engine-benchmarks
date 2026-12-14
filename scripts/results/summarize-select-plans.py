#!/usr/bin/env python3
"""Audit SELECT execution plans from existing Spark event logs; no live instrumentation."""
import argparse
from collections import Counter
from contextlib import contextmanager
import gzip
import json
from pathlib import Path
import re
import subprocess


@contextmanager
def lines(path):
    if path.suffix in ['.zstd', '.zst']:
        process = subprocess.Popen(['zstd', '-dc', str(path)], stdout=subprocess.PIPE, text=True)
        try:
            yield process.stdout
        finally:
            process.stdout.close()
            if process.wait() != 0:
                raise RuntimeError('Cannot decompress event log: ' + str(path))
    else:
        with (gzip.open(path, 'rt') if path.suffix == '.gz' else path.open()) as stream:
            yield stream


def audit(events):
    executions, accumulators, jobs = {}, {}, {}
    application_id = None
    for event in events:
        name = event['Event'].rsplit('.', 1)[-1]
        if name == 'SparkListenerApplicationStart':
            if application_id is not None and application_id != event.get('App ID'):
                raise ValueError('Audit one Spark application at a time')
            application_id = event.get('App ID')
        elif name == 'SparkListenerSQLExecutionStart':
            executions[event['executionId']] = dict(label=event.get('jobGroupId'),
                plan=event.get('sparkPlanInfo'), description=event.get('physicalPlanDescription', ''),
                adaptiveUpdated=False, ended=False)
        elif name == 'SparkListenerSQLAdaptiveExecutionUpdate' and event['executionId'] in executions:
            executions[event['executionId']].update(plan=event['sparkPlanInfo'],
                description=event.get('physicalPlanDescription', ''), adaptiveUpdated=True)
        elif name == 'SparkListenerSQLExecutionEnd' and event['executionId'] in executions:
            executions[event['executionId']].update(ended=True, error=event.get('errorMessage'))
        elif name == 'SparkListenerJobStart':
            props = event.get('Properties') or {}
            if props.get('spark.sql.execution.id') and props.get('spark.jobGroup.id'):
                jobs[int(props['spark.sql.execution.id'])] = props['spark.jobGroup.id']
        elif name == 'SparkListenerStageCompleted':
            for metric in event['Stage Info'].get('Accumulables', []):
                if 'Value' in metric: accumulators[metric['ID']] = metric['Value']
        elif name == 'SparkListenerDriverAccumUpdates':
            for key, value in event.get('accumUpdates', []): accumulators[key] = value
    results = []
    for execution_id, execution in executions.items():
        label = execution['label'] or jobs.get(execution_id, '')
        match = re.fullmatch(r'(Q\d+)-(map|variant)-(warmup|\d+)', label)
        if not match: continue
        nodes = []
        def walk(node):
            if not node: return
            metrics = [dict(m, rawValue=accumulators.get(m['accumulatorId'])) for m in node.get('metrics', [])]
            nodes.append(dict(name=node['nodeName'], metrics=metrics))
            for child in node.get('children', []): walk(child)
        walk(execution['plan'])
        counts = Counter(n['name'] for n in nodes)
        native_rows, native_bytes, native_splits = [], [], []
        for node in nodes:
            if node['name'] == 'CometIcebergNativeScan':
                for metric in node['metrics']:
                    if metric['name'] == 'number of output rows' and metric['rawValue'] is not None:
                        native_rows.append(int(metric['rawValue']))
                    if metric['name'] == 'number of bytes scanned' and metric['rawValue'] is not None:
                        native_bytes.append(int(metric['rawValue']))
                    if metric['name'] == 'number of file splits processed' and metric['rawValue'] is not None:
                        native_splits.append(int(metric['rawValue']))
        results.append(dict(executionId=execution_id, label=label, query=match[1], table=match[2],
            warmup=match[3]=='warmup', ended=execution['ended'], error=execution.get('error'),
            adaptiveUpdated=execution['adaptiveUpdated'],
            finalAdaptivePlan='== Final Plan ==' in execution['description'],
            operators=dict(counts), nativeScanOutputRows=native_rows,
            nativeScanReadBytes=native_bytes, nativeScanProcessedSplits=native_splits,
            nativeScanExecuted=any(value>0 for value in native_rows+native_bytes+native_splits), nodes=nodes,
            actualPlan=execution['description']))
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('logs', nargs='+', type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    def events():
        for path in sorted(args.logs, key=lambda p: int(re.match(r'events_(\d+)',p.name)[1]) if re.match(r'events_(\d+)',p.name) else 0):
            with lines(path) as stream:
                for line in stream:
                    if line.strip(): yield json.loads(line)
    result = dict(executions=audit(events()),
        notes='Latest adaptive plan for each actual SQL execution, including the RDD result sink. Raw SQL accumulator values are retained with metric types; they are not normalized or summed into task CPU/spill counters. A missing value is not zero. Node presence alone is not a native-time percentage.')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2)+'\n')
    print(f"Audited {len(result['executions'])} SELECT SQL executions: {args.output}")


if __name__ == '__main__':
    main()

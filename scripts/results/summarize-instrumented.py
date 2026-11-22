#!/usr/bin/env python3
"""Summarize instrumented comparison artifacts; never replace missing values with zero."""
import argparse
import json
from pathlib import Path
import statistics
import re


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('status',type=Path);a=p.parse_args()
    state=json.loads(a.status.read_text());cases=[]
    for case in state['cases']:
        for folder in case['benchmarkJobs']:
            root=Path(folder)
            rows=[json.loads(l) for l in (root/'results.jsonl').read_text().splitlines() if l.strip()] if (root/'results.jsonl').exists() else []
            result=next((x for x in reversed(rows) if 'durationSeconds' in x),{})
            def load(relative):
                path=root/relative
                return json.loads(path.read_text()) if path.exists() else {}
            util=load('utilization/summary.json');detail=load('utilization/detailed/summary.json');report=load('utilization/detailed/report.json')
            executors=[x for x in util.get('resources',[]) if x.get('role')=='executor']
            cpu=[x for x in detail.get('metrics',[]) if x['metric']=='container_cpu_usage_seconds_total' and x['labels'].get('container')=='spark-kubernetes-executor' and x['labels'].get('cpu','total')=='total' and x.get('coveredSeconds')]
            caseSummary=dict(artifacts=folder,engine=result.get('engine'),status=result.get('status'),durationSeconds=result.get('durationSeconds'),taskMetrics=result.get('taskMetrics'),before=result.get('before'),after=result.get('after'),verification=load('verification.json'),utilizationStatus=util.get('status'),detailedStatus=detail.get('status'),detailedErrors=detail.get('errors'),averageClusterCpuCores=sum(x['averageCpuCores'] for x in util.get('resources',[]) if x['kind']=='node') if util else None,executorCpuSecondsObserved=sum(x['counterDelta'] for x in cpu) if cpu else None,executorPeakWorkingSetGiB=max(x['maxMemoryWorkingSetBytes'] for x in executors)/2**30 if executors else None,executorPodsObserved=len(executors),executorCpuByPod=[dict(pod=x['labels']['pod'],cpuSeconds=x['counterDelta'],coveredSeconds=x['coveredSeconds']) for x in cpu],nodes=report.get('nodes'),cpuThrottling=report.get('containers'),coverage=load('utilization/detailed/coverage.json'),cloudwatch=load('cloudwatch-io/summary.json'))
            caseSummary['planCoverage'] = load('plan-coverage.json')
            caseSummary['engineProfile'] = case.get('profile')
            manifest = load('application.json').get('spec', {})
            manifest = manifest.get('sparkApplicationSpec', manifest)
            caseSummary['executorConfiguration'] = manifest.get('executor')
            caseSummary['executorSampling'] = load('utilization/executor-sampling/summary.json')
            finished = {}
            driver = root / 'driver.log'
            if driver.exists():
                for task, milliseconds, executor in re.findall(r'Finished task .*?\(TID (\d+)\) in (\d+) ms on .*?\(executor (\d+)\)', driver.read_text()):
                    finished[int(task)] = (executor, int(milliseconds))
            by_executor = {}
            for executor, milliseconds in finished.values():
                by_executor.setdefault(executor, []).append(milliseconds)
            caseSummary['applicationCompletedTaskDurationsByExecutor'] = [dict(executor=executor, completedAttempts=len(values), totalSeconds=sum(values)/1000, medianMilliseconds=statistics.median(values), maxMilliseconds=max(values)) for executor,values in sorted(by_executor.items(), key=lambda item: int(item[0]))]
            caseSummary['taskDurationScope'] = 'Completed attempts from full application driver log, including metadata tasks outside the measured sort; failed attempts without completion messages are excluded. Parallel task durations are summed and are not wall time.'
            cases.append(caseSummary)
    output=a.status.parent/'summary.json';output.write_text(json.dumps(dict(cases=cases,notes='CPU counter deltas include native threads but cover observed intervals only; failed-container tails can be missing. Spark task CPU time may omit native worker threads. Host disk/network metrics include other workloads. Missing metrics are unavailable, not zero. Parallel waits/times are not additive job wall time.'),indent=2)+'\n')
    print(output)
    for case in cases:print(case['engine'],case['status'],case['durationSeconds'],'seconds; diagnostics',case['detailedStatus'])

if __name__=='__main__':main()

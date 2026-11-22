#!/usr/bin/env python3
"""Prepare one input, run engines sequentially, and retain diagnostics for each attempt."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import sys


def now(): return datetime.now(timezone.utc).isoformat()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config',required=True)
    parser.add_argument('--engine',action='append',required=True,help='Engine profile (repeat in desired order)')
    parser.add_argument('--context',required=True)
    parser.add_argument('--region',required=True)
    parser.add_argument('--profile',default='benchmark')
    parser.add_argument('--s3-bucket', help='Collect enabled S3 request metrics for this bucket')
    parser.add_argument('--s3-filter-id', default='benchmark-warehouse')
    parser.add_argument('--output',required=True,type=Path)
    parser.add_argument('--resume',action='store_true',help='Continue a saved schedule after confirming every prior baseline was restored')
    args=parser.parse_args();args.output.mkdir(parents=True,exist_ok=True)
    state=dict(started=now(),config=args.config,engines=args.engine,cases=[],
               s3RequestMetrics=dict(bucket=args.s3_bucket,filterId=args.s3_filter_id) if args.s3_bucket else None)
    if args.resume:
        previous=json.loads((args.output/'status.json').read_text())
        for key in ['config','engines','s3RequestMetrics']:
            if previous.get(key)!=state[key]:
                parser.error('Resume settings differ from saved '+key)
        if previous.get('finished'):
            parser.error('This schedule has already finished')
        for case in previous['cases']:
            jobs=case.get('benchmarkJobs',[])
            if not jobs or not all((Path(job)/'verification.json').exists() and json.loads((Path(job)/'verification.json').read_text()).get('baselineRestored') for job in jobs):
                parser.error('Cannot resume: a previous baseline restoration is unconfirmed')
        state=previous
        state.pop('error',None)
        state['resumed']=now()
    def save(): (args.output/'status.json').write_text(json.dumps(state,indent=2)+'\n')
    def bench(action,engines,label):
        log=args.output/(label+'.log')
        print(now(),label,flush=True)
        with log.open('w') as output:
            code=subprocess.run(['scripts/bench',action,args.config,*engines],stdout=output,stderr=subprocess.STDOUT).returncode
        text=log.read_text()
        paths=[Path(x) for x in re.findall(r'artifacts: (build/results/\S+)',text)]
        return code,paths
    save()
    if not args.resume:
        code,paths=bench('prepare',[],'generation');state['generation']=dict(exitCode=code,artifacts=list(map(str,paths)));save()
        if code: sys.exit(code)
    completed=len(state['cases'])
    for index,engine in enumerate(args.engine[completed:],completed+1):
        code,paths=bench('run',[engine],f'engine-{index}')
        case=dict(profile=engine,exitCode=code,artifacts=list(map(str,paths)))
        roots={p.parent for p in paths}
        jobs=sorted({p for root in roots for p in root.iterdir() if re.match(r'sb-(?:oss|comet|quanton|gluten)-r\d+-',p.name)})
        case['benchmarkJobs']=list(map(str,jobs));state['cases'].append(case);save()
        for job in jobs:
            log=job/'driver.log'
            if log.exists():
                body=log.read_text(errors='replace')
                # Count matching log lines, not unique requests or retries. SDK/native retries
                # can be silent, and executor-only messages are not covered by this artifact.
                patterns={'slowDown':r'\bSlowDown\b','http503':r'(?i)(?:status(?: code)?\s*[:=]?\s*503|503\s+Service Unavailable)',
                          's3Exception':r'\bS3Exception\b'}
                observations=dict(matchingDriverLogLines={k:sum(bool(re.search(v,line)) for line in body.splitlines()) for k,v in patterns.items()},
                                  notes='Driver log observations only; counts are not unique requests. Zero matches does not rule out SDK/native retries, S3 throttling, or executor-only errors.')
                (job/'s3-client-log-observations.json').write_text(json.dumps(observations,indent=2)+'\n')
        if code:
            # A failed case may proceed only after the runner proves baseline restoration.
            roots={p.parent for p in paths}
            verifications=[p for root in roots for p in root.glob('sb-*-r*/verification.json')]
            if not verifications or not all(json.loads(p.read_text()).get('baselineRestored') for p in verifications):
                state['error']='Baseline restoration not confirmed; stopped before next engine';save();sys.exit(code)
    # Read AWS metrics after all runs, allowing earlier series time to arrive.
    for case in state['cases']:
        for job in map(Path,case['benchmarkJobs']):
            status=json.loads((job/'status.json').read_text())['status']
            start=status.get('lastSubmissionAttemptTime') or status.get('submissionTime')
            end=status.get('terminationTime')
            if not start or not end:
                case['cloudwatchError']='Missing application time bounds';save();continue
            output=job/'cloudwatch-io'
            with (args.output/(job.name+'-cloudwatch.log')).open('w') as log:
                s3args=['--s3-bucket',args.s3_bucket,'--s3-filter-id',args.s3_filter_id] if args.s3_bucket else []
                result=subprocess.run([sys.executable,'scripts/monitoring/collect-aws-io.py','--context',args.context,'--region',args.region,'--profile',args.profile,'--start',start,'--end',end,'--output',str(output),*s3args],stdout=log,stderr=subprocess.STDOUT)
            case['cloudwatchExitCode']=result.returncode
            save()
    state['finished']=now();save()
    print(now(),'All attempts finished; status:',args.output/'status.json',flush=True)

if __name__=='__main__': main()

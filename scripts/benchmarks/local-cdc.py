#!/usr/bin/env python3
"""Run the OSS Structured Streaming CDC smoke in a disposable local Spark container."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
IMAGE = 'apache/spark@sha256:847f91f8bb2f28d632064dfe632d423020f8fd60b27c7704c0e5bf5b0c6432c7'
PUBLIC_CONFIG = ['base.properties','resources/default/common.properties',
                 'workloads/ocsf-default.properties','workloads/ocsf-10g-select.properties',
                 'workloads/ocsf-cdc-local.properties','calibration/public-profile.json',
                 'calibration/public-process-profile.json']


def command(args, runtime, image=IMAGE):
    root = args.output.resolve()
    return ['docker','run','--rm','--name',args.container_name,'--user',f'{os.getuid()}:{os.getgid()}',
            '--cpus',str(args.cores),'--memory',str(args.container_gib)+'g',
            '-e','SPARK_LOCAL_IP=127.0.0.1','-e','SPARK_DRIVER_BIND_ADDRESS=127.0.0.1','-e','TZ=UTC','-e','HOME=/tmp',
            '-v',str(root)+':/data',
            '-v',str(root/'runtime/passwd')+':/etc/passwd:ro',
            '-v',str(root/'runtime/group')+':/etc/group:ro',image,'driver',
            '--master',f'local[{args.cores}]','--driver-memory',str(args.heap_gib)+'g',
            '--jars','/data/runtime/iceberg.jar,/data/runtime/jobs.jar',
            '--conf','spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions',
            '--conf','spark.sql.catalog.bench=org.apache.iceberg.spark.SparkCatalog',
            '--conf','spark.sql.catalog.bench.type=hadoop',
            '--conf','spark.sql.catalog.bench.warehouse=file:///data/warehouse',
            '--conf','spark.sql.session.timeZone=UTC',
            '--conf','spark.sql.shuffle.partitions='+str(args.cores*2),
            '--conf','spark.sql.adaptive.enabled=true',
            '--conf','spark.sql.streaming.metricsEnabled=true',
            '--conf','spark.sql.streaming.numRecentProgressUpdates=1000',
            '--conf','spark.io.compression.codec=zstd',
            '--conf','spark.sql.parquet.compression.codec=zstd',
            '--conf','spark.eventLog.enabled=true',
            '--conf','spark.eventLog.dir=file:///data/events',
            '--conf','spark.eventLog.compress=true',
            '--conf','spark.eventLog.compression.codec=zstd',
            '/data/runtime/run-streaming-cdc.py','--phase',args.phase,
            '--properties','/data/runtime/job.properties','--output','/data',
            '--batches',str(args.batches),'--changes',str(args.changes),'--key-pool',str(args.key_pool),
            '--trigger-seconds',str(args.trigger_seconds),'--fail-batch',str(args.fail_batch),
            '--timeout-seconds',str(args.timeout_seconds)]


def artifact():
    path = ROOT/'build/cdc-runtime/iceberg-spark-runtime-4.1_2.13-1.12.0.jar'
    path.parent.mkdir(parents=True,exist_ok=True)
    url = 'https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/'+path.name
    previous = ROOT/'build/minikube-prototype/image/iceberg-spark-runtime.jar'
    if not path.exists():
        if previous.exists():
            shutil.copyfile(previous,path)
        else:
            urllib.request.urlretrieve(url,path)
    expected = urllib.request.urlopen(url+'.sha512',timeout=30).read().decode().strip().split()[0]
    if hashlib.sha512(path.read_bytes()).hexdigest() != expected:
        raise RuntimeError('Iceberg runtime checksum mismatch')
    return path


def validate_args(args):
    if not 3 <= args.batches <= 100 or not 100 <= args.changes <= 10000:
        raise ValueError('Local smoke requires 3..100 batches and 100..10000 distinct changes per batch')
    if not args.changes <= args.key_pool <= 20000:
        raise ValueError('Key pool must cover a full batch and be <=20000 for the local producer')
    if args.fail_batch not in range(args.batches) and args.fail_batch != -1:
        raise ValueError('--fail-batch must name a source batch, or -1 to disable injection')
    if args.trigger_seconds < 1 or args.timeout_seconds <= args.trigger_seconds*(args.batches-1):
        raise ValueError('Invalid interval or timeout does not cover the publication schedule')
    if args.container_gib < args.heap_gib+2 or args.heap_gib < 2:
        raise ValueError('Container needs at least heap + 2 GiB; heap must be >=2 GiB')
    if args.baseline_bytes < 16*1024**2 or not 1 <= args.cores <= 16:
        raise ValueError('Baseline must be >=16 MiB and cores between 1 and 16')
    if not args.output.resolve().is_relative_to(ROOT/'build'):
        raise ValueError('Local CDC artifacts must live under build/')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--phase',choices=['prepare','run','all'],default='all')
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--baseline-bytes',type=int,default=1024**3)
    parser.add_argument('--batches',type=int,default=4)
    parser.add_argument('--changes',type=int,default=500)
    parser.add_argument('--key-pool',type=int,default=1000)
    parser.add_argument('--trigger-seconds',type=int,default=60)
    parser.add_argument('--fail-batch',type=int,default=1)
    parser.add_argument('--timeout-seconds',type=int,default=1800)
    parser.add_argument('--cores',type=int,default=5)
    parser.add_argument('--heap-gib',type=int,default=8)
    parser.add_argument('--container-gib',type=int,default=12)
    parser.add_argument('--container-name',default='sparkbench-cdc-local')
    args = parser.parse_args()
    validate_args(args)
    contract = {k:v for k,v in vars(args).items() if k not in ('phase','output','container_name')}
    root = args.output.resolve()
    if args.phase == 'run':
        saved = json.loads((root/'local-plan.json').read_text())
        if saved['contract'] != contract:
            raise RuntimeError('Resume settings differ from prepared campaign')
        if (root/'summary.json').exists():
            raise RuntimeError('Completed campaign is immutable; choose a fresh output directory')
        for name,expected in saved['runtimeSha256'].items():
            if hashlib.sha256((root/'runtime'/name).read_bytes()).hexdigest() != expected:
                raise RuntimeError('Prepared runtime changed; do not resume with modified code/config: '+name)
        image = saved['imageId']
    else:
        root.mkdir(parents=True,exist_ok=False)
        if shutil.disk_usage(root).free < max(4*1024**3,args.baseline_bytes*4):
            raise RuntimeError('Insufficient local free space for source, target and retained changes')
        runtime = root/'runtime'
        runtime.mkdir()
        for name in PUBLIC_CONFIG:
            destination = runtime/'config'/name
            destination.parent.mkdir(parents=True,exist_ok=True)
            shutil.copyfile(ROOT/'config'/name,destination)
        for name in ['run-streaming-cdc.py','cdc_model.py']:
            shutil.copyfile(ROOT/'scripts/benchmarks'/name,runtime/name)
        subprocess.run(['./gradlew',':jobs-spark40:jar'],check=True,cwd=ROOT)
        shutil.copyfile(ROOT/'jobs/spark40/build/libs/spark-bench-jobs-spark40.jar',runtime/'jobs.jar')
        shutil.copyfile(artifact(),runtime/'iceberg.jar')
        # Give the caller's UID a real image-local identity, preserving ownership
        # without root or world-writable output directories. No host passwd data.
        for name,identifier,entry in [
            ('passwd',os.getuid(),f'sparkbench:x:{os.getuid()}:{os.getgid()}:Local benchmark:/tmp:/bin/bash'),
            ('group',os.getgid(),f'sparkbench:x:{os.getgid()}:')]:
            content = subprocess.check_output(['docker','run','--rm','--entrypoint','cat',IMAGE,'/etc/'+name],text=True)
            if not any(line.split(':')[2] == str(identifier) for line in content.splitlines() if ':' in line):
                content += entry+'\n'
            (runtime/name).write_text(content)
        (runtime/'job.properties').write_text('config.parent=/data/runtime/config/base.properties\n'
            'config.workload=/data/runtime/config/workloads/ocsf-cdc-local.properties\n'
            'catalog.warehouse=file:///data/warehouse\nstorage.backend=local\n'
            f'dataset.targetBytes={args.baseline_bytes}\nvalidation.enabled=false\n')
        image = subprocess.check_output(['docker','image','inspect',IMAGE,'--format','{{.Id}}'],text=True).strip()
        (root/'local-plan.json').write_text(json.dumps(dict(contract=contract,image=IMAGE,imageId=image,
            runtimeSha256={str(p.relative_to(runtime)):hashlib.sha256(p.read_bytes()).hexdigest()
                           for p in runtime.rglob('*') if p.is_file()},
            notes='Local Spark JVM shares driver/tasks, CPU quota applies to whole container; no Kubernetes or cloud calls.'),indent=2)+'\n')
    (root/'events').mkdir(exist_ok=True)
    log = root/('driver-'+args.phase+'.log')
    print(f'Local CDC: {args.cores} CPU quota, {args.heap_gib} GiB heap, {args.container_gib} GiB container; log={log}',flush=True)
    with log.open('w') as stream:
        result = subprocess.run(command(args,root/'runtime',image),stdout=stream,stderr=subprocess.STDOUT)
    if result.returncode:
        raise SystemExit('Local CDC failed; see '+str(log))
    if (root/'summary.json').exists():
        report = json.loads((root/'summary.json').read_text())
        print(json.dumps({k:report[k] for k in ['status','sourceBatches','sinkAttempts','medianApplySeconds','finalRows','independentFingerprintMatched']}))


if __name__ == '__main__':
    main()

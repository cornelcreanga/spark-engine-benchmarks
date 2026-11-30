#!/usr/bin/env python3
"""Local single-threaded Hardwood / parquet-mr writer benchmark; no cluster required."""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import time

ROOT = Path(__file__).resolve().parents[2]
BINARY = ROOT / 'hardwoodsinglewriter/build/install/hardwoodsinglewriter/bin/hardwoodsinglewriter'


def sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def contract(target):
    paths = [ROOT/'hardwoodsinglewriter/build.gradle', *sorted((ROOT/'hardwoodsinglewriter/src').rglob('*.java')),
             *sorted((ROOT/'dataset-generator/src/main').rglob('*')),
             *sorted((ROOT/'core/src/main').rglob('*.java')),
             ROOT/'config/workloads/ocsf-10g-select.properties', ROOT/'config/workloads/ocsf-default.properties',
             ROOT/'config/calibration/public-process-profile.json']
    return dict(targetBytes=target, sourceHashes={str(p.relative_to(ROOT)):sha(p) for p in paths if p.is_file()})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, default=Path('build/hardwoodsinglewriter/input/ocsf-map.parquet'))
    parser.add_argument('--target-bytes', type=int, default=1073741824)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--repetitions', type=int, default=2)
    parser.add_argument('--warmups', type=int, default=1, help='Filesystem warm-ups; each run starts a fresh JVM')
    parser.add_argument('--skip-validation', action='store_true')
    parser.add_argument('--generate-only', action='store_true')
    parser.add_argument('--cpu', type=int)
    args = parser.parse_args()
    if args.target_bytes <= 0 or args.repetitions <= 0 or args.warmups < 0:
        parser.error('Positive target/repetitions and nonnegative warmups required')
    cpu = args.cpu if args.cpu is not None else min(os.sched_getaffinity(0))
    if cpu not in os.sched_getaffinity(0):
        parser.error('Selected CPU is outside the allowed affinity set')
    input_file = (ROOT/args.input).resolve()
    output = (ROOT/(args.output or Path('build/hardwoodsinglewriter/runs')/datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S%fZ'))).resolve()
    output.mkdir(parents=True, exist_ok=False)
    subprocess.run([str(ROOT/'gradlew'), ':hardwoodsinglewriter:installDist'],cwd=ROOT,check=True,
                   stdout=(output/'build.log').open('w'),stderr=subprocess.STDOUT)
    def java(label, *arguments):
        log=output/(label+'.log')
        started=time.monotonic()
        with log.open('w') as stream:
            subprocess.run(['taskset','-c',str(cpu),str(BINARY),*map(str,arguments)],cwd=ROOT,
                           stdout=stream,stderr=subprocess.STDOUT,check=True)
        print(label, 'completed in',round(time.monotonic()-started,2),'seconds',flush=True)
        return log.read_text()
    expected=contract(args.target_bytes)
    stamp=Path(str(input_file)+'.contract.json')
    if input_file.exists():
        if not stamp.exists():
            raise RuntimeError('Existing input has no contract; select a new path')
        saved=json.loads(stamp.read_text())
        if saved['contract'] != expected or saved['sha256'] != sha(input_file):
            raise RuntimeError('Input contract/content changed; select a new path')
    else:
        if stamp.exists():
            raise RuntimeError('Orphan input contract; select a new path')
        java('generate','generate',input_file,args.target_bytes)
        stamp.write_text(json.dumps(dict(contract=expected,sha256=sha(input_file)),indent=2)+'\n')
    input_sha=sha(input_file)
    manifest=dict(benchmark='hardwoodsinglewriter',input=str(input_file),inputBytes=input_file.stat().st_size,
                  inputSha256=input_sha,cliSha256=sha(Path(__file__)),
                  fileIO={'parquet-mr':'Hadoop RawLocalFileSystem; no checksum sidecars',
                          'hardwood':'native local OutputFile'},
                  inputMetadata=json.loads(Path(str(input_file)+'.json').read_text()),hardwood='1.1.0.CR1',parquetMr='1.18.2',cpuAffinity=[cpu],
                  hardwoodPoolThreads=0,callingThreads=1,heap='6g',gc='SerialGC',zstdLevel=3,
                  encoding='PLAIN',dictionary=False,pageBytes=1048576,rowGroupBufferTargetBytes={'hardwood':536870912,'parquet-mr':134217728},
                  rowGroupRowCountLimit=10000000,
                  writerTiming='Open + batch serialization/submission + close; excludes common MR input decoding',
                  pipelineTiming='Common parquet-mr input read/decode + writing/finalization; excludes validation',
                  validation=not args.skip_validation,warmups=args.warmups,repetitions=args.repetitions,
                  inputContract=expected)
    (output/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    if args.generate_only:
        print('Input ready:',input_file,flush=True)
        return
    def digest(label, file, engine):
        text=java(label,'digest',file,engine)
        return next(line[7:] for line in text.splitlines() if line.startswith('DIGEST '))
    baseline=None
    if not args.skip_validation:
        baseline=digest('input-mr-check',input_file,'parquet-mr')
        if digest('input-hardwood-check',input_file,'hardwood') != baseline:
            raise RuntimeError('Input readers disagree')
    measurements=[]
    for rep in range(args.warmups+args.repetitions):
        engines=['hardwood','parquet-mr'] if rep%2==0 else ['parquet-mr','hardwood']
        for engine in engines:
            label=f'{rep:02d}-{engine}'
            dest=output/(label+'.parquet')
            text=java(label,'write',input_file,dest,engine)
            record=json.loads(next(line[7:] for line in text.splitlines() if line.startswith('RESULT ')))
            record.update(warmup=rep<args.warmups,repetition=rep-args.warmups+1,output=dest.name)
            if baseline is not None:
                for reader in ['parquet-mr','hardwood']:
                    actual=digest(label+'-check-'+reader,dest,reader)
                    if actual != baseline:
                        raise RuntimeError('Output differs from input: '+label+'/'+reader)
                record['fingerprint']=baseline
            measurements.append(record)
            (output/'measurements.json').write_text(json.dumps(measurements,indent=2)+'\n')
    if sha(input_file) != input_sha:
        raise RuntimeError('Input mutated during benchmark')
    summary={engine:{metric:statistics.median(r[metric] for r in measurements if r['engine']==engine and not r['warmup'])
                     for metric in ['writerSeconds','pipelineSeconds','outputBytes']} for engine in ['hardwood','parquet-mr']}
    (output/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
    (output/'status.json').write_text(json.dumps(dict(status='success',correctness='cross-reader full ordered SHA256' if baseline else 'skipped'))+'\n')
    print(json.dumps(summary,indent=2),flush=True)
    print('Results:',output,flush=True)


if __name__ == '__main__':
    main()

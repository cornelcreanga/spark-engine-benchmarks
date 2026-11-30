#!/usr/bin/env python3
"""Compare independent single-thread writers in one memory-bounded local JVM."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

ROOT = Path(__file__).resolve().parents[2]


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + '\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, required=True)
    parser.add_argument('--reference', type=Path, required=True,
                        help='Successful single-writer run for this registered input')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--writers', type=int, default=16)
    parser.add_argument('--heap', default='22g')
    parser.add_argument('--validation-workers', type=int, default=4)
    args = parser.parse_args()
    os.chdir(ROOT)
    if args.writers < 1 or args.validation_workers < 1:
        parser.error('Worker counts must be positive')
    source = args.input.resolve()
    contract = json.loads(Path(str(source) + '.contract.json').read_text())
    for name, expected in contract['contract']['sourceHashes'].items():
        if digest(ROOT / name) != expected:
            raise ValueError(f'Registered input source changed: {name}; choose a new input')
    if digest(source) != contract['sha256']:
        raise ValueError('Input SHA mismatch')
    reference = args.reference.resolve()
    if json.loads((reference / 'status.json').read_text())['status'] != 'success':
        raise ValueError('Reference run was not successful')
    manifest = json.loads((reference / 'manifest.json').read_text())
    if manifest['inputSha256'] != contract['sha256']:
        raise ValueError('Reference run used another input')
    fingerprints = {r['fingerprint'] for r in json.loads((reference / 'measurements.json').read_text())}
    if len(fingerprints) != 1:
        raise ValueError('Reference fingerprints disagree')
    fingerprint = fingerprints.pop()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    cp = str(ROOT / 'hardwoodsinglewriter/build/install/hardwoodsinglewriter/lib/*')
    cpus = sorted(os.sched_getaffinity(0))
    save(output / 'manifest.json', dict(
        input=str(source), inputSha256=contract['sha256'], fingerprint=fingerprint,
        reference=str(reference), writers=args.writers, heap=args.heap, gc='G1GC',
        cpus=cpus, hardwood='1.1.0.CR1', parquetMr='1.18.2', zstdLevel=3,
        rowGroupBufferBytes={'hardwood': 512 << 20, 'parquet-mr': 128 << 20},
        rowGroupRowLimit=10_000_000, hardwoodPoolThreadsPerWriter=0,
        protocol='One batch per engine, shared input decode, bounded immutable batch queues; no warmup',
        timing='Batch open/read/decode/write/close wall time; excludes footer inspection and validation',
        cleanup='Delete only this run\'s output Parquet files after both readers validate every field',
        sourceHashes={str(p.relative_to(ROOT)): digest(p) for p in [
            ROOT / 'hardwoodsinglewriter/src/main/java/dev/sparkbench/hardwood/ParallelMain.java',
            Path(__file__).resolve()]}))
    save(output / 'status.json', {'status': 'running'})

    def java(name, heap, *arguments):
        with (output / f'{name}.log').open('w') as log:
            subprocess.run(['taskset', '-c', ','.join(map(str, cpus)), 'java', f'-Xmx{heap}',
                            f'-XX:ActiveProcessorCount={len(cpus)}', '-XX:+UseG1GC',
                            '-XX:ParallelGCThreads=2', '-XX:ConcGCThreads=1', '-cp', cp,
                            'dev.sparkbench.hardwood.ParallelMain', *map(str, arguments)],
                           stdout=log, stderr=subprocess.STDOUT, check=True)
    try:
        subprocess.run(['./gradlew', ':hardwoodsinglewriter:installDist'], check=True,
                       stdout=(output / 'build.log').open('w'), stderr=subprocess.STDOUT)
        summaries = []
        for engine in ['hardwood', 'parquet-mr']:
            needed = source.stat().st_size * args.writers * 1.15 + (3 << 30)
            if shutil.disk_usage(output).free < needed:
                raise OSError('Insufficient disk headroom for a complete batch')
            print(f'{engine}: starting {args.writers} concurrent writes', flush=True)
            directory = output / engine
            java(engine, args.heap, 'write', source, directory, engine, args.writers,
                 output / f'{engine}.json')
            result = json.loads((output / f'{engine}.json').read_text())
            if len(result['files']) != args.writers:
                raise ValueError('Incomplete writer batch')
            print(f'{engine}: {result["pipelineSeconds"]:.2f}s, '
                  f'{result["aggregateOutputMiBPerSecond"]:.2f} MiB/s; validating', flush=True)
            java(engine + '-validation', '4g', 'validate', directory, fingerprint,
                 args.validation_workers, output / f'{engine}-validation.json')
            checked = json.loads((output / f'{engine}-validation.json').read_text())
            if len(checked) != args.writers:
                raise ValueError('Incomplete validation')
            if digest(source) != contract['sha256']:
                raise ValueError('Input changed during run')
            for record in result['files']:
                (directory / record['output']).unlink()
            result['validation'] = 'all fields matched with parquet-mr and Hardwood readers'
            result['outputsRetained'] = False
            save(output / f'{engine}.json', result)
            summaries.append(result)
            save(output / 'summary.json', summaries)
            print(f'{engine}: all {args.writers} files validated; derivative outputs removed', flush=True)
        save(output / 'status.json', {'status': 'success', 'finishedAtEpoch': time.time()})
    except BaseException as error:
        save(output / 'status.json', {'status': 'failed', 'error': str(error)})
        raise


if __name__ == '__main__':
    main()

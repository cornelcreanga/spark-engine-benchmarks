#!/usr/bin/env python3
"""Stage public inputs and run the analytics suite on local Spark 4.1."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import urllib.request
from datetime import datetime, timezone

from analytics_pages import PAGE_IDS
from analytics_tables import LAYOUTS, LOCAL_SIZES
from analytics_suites import SUITES, selection
from analytics_timing import add_sampling_options, sampling_policy

ROOT = Path(__file__).resolve().parents[2]
IMAGE = 'apache/spark@sha256:847f91f8bb2f28d632064dfe632d423020f8fd60b27c7704c0e5bf5b0c6432c7'
ICEBERG = 'iceberg-spark-runtime-4.1_2.13-1.12.0.jar'
SHA512 = ('ac1e2cb00970309f0c6bf241fabf334aef373c1f3e3b443181d429d5f2c0903a'
          'ce47df9cfc1d55c95807a096cf405ae0a8868831b9e9eb5696dfdb6380587f38')
COMET = 'comet-spark-spark4.1_2.13-1.2.0.jar'
COMET_SHA512 = ('53b6fefff731bdb5d5e95e7428197d3ff611153bfa9850432643a5872082f1e4'
                '04ba8f330b24c8c02c7f625fb1ccb548d7c7144060d8080321522f2d8f5204ee')
CONFIGS = ['base.properties', 'resources/default/common.properties', 'calibration/public-profile.json',
           'calibration/public-process-profile.json', 'workloads/ocsf-default.properties',
           'workloads/ocsf-10g-select.properties', 'workloads/ocsf-200g-select.properties',
           'workloads/ocsf-analytics-v1.properties',
           *(f'workloads/ocsf-analytics-{size}.properties' for size in LOCAL_SIZES)]


def stage_comet(runtime):
    cache = ROOT/'build/analytics-runtime'/COMET
    for path in (cache, ROOT/'build/minikube-prototype'/COMET):
        if path.is_file():
            data = path.read_bytes()
            break
    else:
        url = 'https://repo.maven.apache.org/maven2/org/apache/datafusion/comet-spark-spark4.1_2.13/1.2.0/'
        with urllib.request.urlopen(url + COMET, timeout=120) as response:
            data = response.read()
    if hashlib.sha512(data).hexdigest() != COMET_SHA512:
        raise RuntimeError('Comet artifact checksum mismatch')
    if not cache.exists():
        cache.parent.mkdir(parents=True, exist_ok=True)
        cache.write_bytes(data)
    shutil.copyfile(cache, runtime/'comet.jar')


def comet_options(scaled):
    return {'spark.plugins':'org.apache.spark.CometPlugin',
            'spark.driver.extraClassPath':'/opt/spark/bench/comet.jar',
            'spark.shuffle.manager':'org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager',
            'spark.comet.enabled':'true', 'spark.comet.scan.icebergNative.enabled':'true',
            'spark.comet.explain.fallback.enabled':'true',
            'spark.comet.scan.icebergNative.dataFileConcurrencyLimit':'2',
            'spark.comet.shuffle.compression.codec':'zstd',
            'spark.comet.exec.spill.compression.codec':'zstd',
            'spark.memory.offHeap.enabled':'true', 'spark.memory.offHeap.size':'8g' if scaled else '3g'}


def stage_jars(runtime, bundled_iceberg=False):
    subprocess.run(['./gradlew', '--offline', ':jobs-spark40:jar'], cwd=ROOT, check=True)
    runtime.mkdir()
    shutil.copyfile(ROOT/'jobs/spark40/build/libs/spark-bench-jobs-spark40.jar', runtime/'jobs.jar')
    if bundled_iceberg:
        return
    cached = ROOT/'build/cdc-runtime'/ICEBERG
    if not cached.exists():
        cached = ROOT/'build/analytics-runtime'/ICEBERG
        if not cached.exists():
            cached.parent.mkdir(parents=True, exist_ok=True)
            url = 'https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/'
            with urllib.request.urlopen(url + ICEBERG, timeout=60) as response:
                data = response.read()
            if hashlib.sha512(data).hexdigest() != SHA512:
                raise RuntimeError('Invalid Iceberg artifact')
            cached.write_bytes(data)
    if hashlib.sha512(cached.read_bytes()).hexdigest() != SHA512:
        raise RuntimeError('Iceberg artifact checksum mismatch')
    shutil.copyfile(cached, runtime/'iceberg.jar')


def stage(runtime, size):
    stage_jars(runtime)
    for name in CONFIGS:
        dest = runtime/'config'/name
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT/'config'/name, dest)
    for name in ('run-select.py', 'run-analytics.py', 'analytics_tables.py', 'analytics_queries.py', 'analytics_extended.py',
                 'analytics_reference.py', 'analytics_extended_reference.py', 'analytics_scaled.py',
                 'analytics_pages.py', 'analytics_planning.py', 'analytics_suites.py',
                 'analytics_diagnostics.py', 'analytics_timing.py', 'analytics_storage.py', 'cdc_model.py', 'trino_pages.py', 'trino-select.py'):
        shutil.copyfile(ROOT/'scripts/benchmarks'/name, runtime/name)
    (runtime/'sql').mkdir()
    for name in ('queries.json', 'powershell-hunt.json', 'regex-rules.json', 'analytics-v1.json', 'analytics-extended.json'):
        shutil.copyfile(ROOT/'sql/select'/name, runtime/'sql'/name)
    (runtime/'local.properties').write_text(
        f'config.parent=config/base.properties\nconfig.workload=config/workloads/ocsf-analytics-{size}.properties\n'
        'catalog.warehouse=file:///data/warehouse\nspark.version=4.1.4\n')
    for filename, number, entry in [
            ('passwd', os.getuid(), f'bench:x:{os.getuid()}:{os.getgid()}:Local Spark:/tmp:/bin/bash'),
            ('group', os.getgid(), f'bench:x:{os.getgid()}:')]:
        contents = subprocess.check_output(['docker','run','--rm','--network=none','--entrypoint','cat',
                                            IMAGE,'/etc/'+filename], text=True)
        if all(line.split(':')[2] != str(number) for line in contents.splitlines() if ':' in line):
            contents += entry + '\n'
        (runtime/filename).write_text(contents)


def spark_settings(vectorized):
    return {'spark.sql.extensions':'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions',
            'spark.sql.catalog.bench':'org.apache.iceberg.spark.SparkCatalog',
            'spark.sql.catalog.bench.type':'hadoop', 'spark.sql.catalog.bench.warehouse':'file:///data/warehouse',
            'spark.sql.session.timeZone':'UTC', 'spark.sql.shuffle.partitions':'8',
            'spark.sql.sources.v2.bucketing.enabled':'true',
            'spark.sql.sources.v2.bucketing.pushPartValues.enabled':'true',
            'spark.sql.iceberg.planning.preserve-data-grouping':'true',
            # javaRDD consumption uses a separate execution. Keep physical plans
            # static so the saved plan cannot be a pre-adaptive approximation.
            'spark.sql.adaptive.enabled':'false',
            'spark.sql.debug.maxToStringFields':'512',
            'spark.sql.iceberg.vectorization.enabled':str(vectorized).lower(), 'spark.ui.enabled':'false',
            'spark.io.compression.codec':'zstd', 'spark.sql.parquet.compression.codec':'zstd',
            'spark.driver.extraJavaOptions':'-XX:ActiveProcessorCount=5'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--size', choices=LOCAL_SIZES, default='smoke',
                        help='Source MAP size (smoke: 10,000 events, s: 50 GiB, m: 100 GiB)')
    parser.add_argument('--engine', choices=['oss','comet'], default='oss',
                        help='Use Comet for measured SELECTs on prepared inputs')
    parser.add_argument('--phase', choices=['all','generate','prepare','queries','export'], default='all')
    parser.add_argument('--skip-verification', action='store_true',
                        help='Prepare for a timing-only comparison without data verification scans')
    parser.add_argument('--skip-sort-fingerprint', action='store_true',
                        help='Skip full-row MAP hashes around the Iceberg sort during rotating preparation')
    parser.add_argument('--only-layout', choices=LAYOUTS[1:],
                        help='Retry the selected queries that use this temporary layout')
    parser.add_argument('--rotate-layouts', action='store_true',
                        help='Keep MAP and the six join tables. Validate and query temporary layouts one at a time.')
    parser.add_argument('--warmups', type=int, choices=[0,1], default=0)
    parser.add_argument('--repetitions', type=int, choices=range(1,11),
                        help='Initial measured runs per case (S and M: 2, smoke: 1)')
    add_sampling_options(parser)
    parser.add_argument('--query-ids', default='')
    parser.add_argument('--suite', action='append', choices=SUITES,
                        help='Repeat to combine suites. The default runs the full query registry.')
    parser.add_argument('--vectorized', action='store_true',
                        help='Request vectorized Iceberg reads. Check scan evidence for each case.')
    parser.add_argument('--trace-reads', action='store_true',
                        help='Record local Hadoop Parquet stream ranges for diagnostic runs')
    parser.add_argument('--trino-page-index', action='store_true',
                        help='Also compare Q49–Q53 with Trino Parquet column indexes off and on')
    args = parser.parse_args()
    scaled = args.size != 'smoke'
    if args.repetitions is None:
        args.repetitions = 2 if scaled else 1
    try:
        sampling = sampling_policy(args, scaled)
        chosen = selection(args.suite, args.query_ids)
    except ValueError as exc:
        parser.error(str(exc))
    if args.phase in ('prepare', 'generate') and (args.suite or args.query_ids or args.trace_reads):
        parser.error('Query selections require --phase queries or --phase all')
    rotate = scaled or args.rotate_layouts
    if args.skip_sort_fingerprint and (args.phase != 'prepare' or not rotate or args.skip_verification):
        parser.error('--skip-sort-fingerprint requires rotating --phase prepare without --skip-verification')
    if args.skip_verification and args.phase != 'prepare':
        parser.error('--skip-verification applies to --phase prepare. Use export for a timing-only replay.')
    if args.phase == 'export' and (args.trace_reads or args.trino_page_index or chosen['diagnostics']):
        parser.error('Export supports standard query cases only')
    if args.engine == 'comet' and (args.phase != 'queries' or args.trace_reads or args.trino_page_index):
        parser.error('Comet requires --phase queries without local stream tracing or Trino')
    if args.only_layout:
        if not rotate or args.phase != 'queries':
            parser.error('--only-layout requires rotating layouts and --phase queries')
        from analytics_queries import restrict_layout, suite
        try:
            chosen = restrict_layout(suite(ROOT/'sql/select', chosen['ids']), chosen, args.only_layout)
        except ValueError as exc:
            parser.error(str(exc))
    if rotate and (args.trace_reads or args.trino_page_index or chosen['diagnostics']):
        parser.error('Local tracing, Trino and optional diagnostics require the smoke profile')
    if args.trino_page_index and (args.phase in ('prepare', 'generate') or not set(PAGE_IDS).issubset(chosen['ids'])):
        parser.error('--trino-page-index requires a query run including Q49 through Q53')
    root = args.output.resolve()
    if not root.is_relative_to(ROOT/'build') or root == ROOT/'build':
        parser.error('Choose an output directory under build/')
    if args.phase in ('queries', 'export'):
        if not (root/'prepared.json').is_file():
            parser.error('No completed input in this directory')
    elif args.phase == 'prepare' and (root/'generated.json').is_file():
        if (root/'prepared.json').exists():
            parser.error('Preparation already completed')
    else:
        root.mkdir(parents=True, exist_ok=False)
    run = datetime.now(timezone.utc).strftime('run-%Y%m%d-%H%M%S-%f')
    dest = root/run
    dest.mkdir()
    runtime = dest/'runtime'
    stage(runtime, args.size)
    opts = spark_settings(args.vectorized)
    cores, memory, heap = (8, '18g', '14g') if scaled else (5, '12g', '8g')
    if scaled:
        opts.update({'spark.sql.shuffle.partitions':'100',
                     'spark.driver.extraJavaOptions':f'-XX:ActiveProcessorCount={cores}',
                     'spark.task.cpus':'2' if args.phase != 'queries' else '1',
                     'spark.local.dir':'/data/'+run+'/scratch'})
    if args.trace_reads:
        opts.update({'spark.driver.extraClassPath':'/opt/spark/bench/jobs.jar',
                     'spark.hadoop.fs.file.impl':'dev.sparkbench.benchmarks.LocalReadTrace',
                     'spark.hadoop.fs.file.impl.disable.cache':'true'})
    if args.engine == 'comet':
        stage_comet(runtime)
        heap = '6g' if scaled else '5g'
        opts.update(comet_options(scaled))
    command = ['docker','run','--rm','--network=none','--hostname=localhost','--user',f'{os.getuid()}:{os.getgid()}',
               '--cpus',str(cores),'--memory',memory,'-e','SPARK_LOCAL_IP=127.0.0.1','-e','HOME=/tmp','-e','TZ=UTC',
               '-v',f'{root}:/data','-v',f'{runtime}:/opt/spark/bench:ro',
               '-v',f'{runtime}/passwd:/etc/passwd:ro','-v',f'{runtime}/group:/etc/group:ro',
               IMAGE,'driver','--master',f'local[{cores}]','--driver-memory',heap,'--jars',
               '/opt/spark/bench/iceberg.jar,/opt/spark/bench/jobs.jar']
    for key, value in opts.items():
        command.extend(['--conf', key+'='+value])
    command.extend(['/opt/spark/bench/run-analytics.py','--output','/data/'+run,'--phase',args.phase,'--size',args.size,
                    '--engine',args.engine,'--repetitions',str(args.repetitions)])
    if rotate:
        command.append('--rotate-layouts')
    if args.only_layout:
        command.extend(['--only-layout', args.only_layout])
    command.extend(['--warmups',str(args.warmups)])
    if args.short_query_seconds is not None:
        command.extend(['--short-query-seconds', str(args.short_query_seconds)])
    if args.short_repetitions is not None:
        command.extend(['--short-repetitions', str(args.short_repetitions)])
    for name in args.suite or []:
        command.extend(['--suite',name])
    if args.trace_reads:
        command.append('--trace-reads')
    if args.skip_verification:
        command.append('--skip-verification')
    if args.skip_sort_fingerprint:
        command.append('--skip-sort-fingerprint')
    if args.query_ids:
        command.extend(['--query-ids',args.query_ids])
    (dest/'plan.json').write_text(json.dumps(dict(engine=args.engine, image=IMAGE, config=opts, selection=chosen, sampling=sampling, size=args.size, cores=cores, memory=memory, heap=heap,
        artifacts={str(p.relative_to(runtime)):hashlib.sha256(p.read_bytes()).hexdigest()
                   for p in runtime.rglob('*') if p.is_file()}),indent=2))
    print('Local Spark diagnostics:', dest, flush=True)
    with (dest/'driver.log').open('w') as stream:
        subprocess.run(command,stdout=stream,stderr=subprocess.STDOUT,check=True)
    if json.loads((dest/'status.json').read_text())['status'] != 'success':
        raise RuntimeError('Incomplete analytics run')
    if args.trino_page_index:
        from trino_pages import launch
        launch(dest, IMAGE)


if __name__ == '__main__':
    main()

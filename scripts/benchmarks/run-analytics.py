#!/usr/bin/env python3
"""Spark 4.1 Iceberg analytics fixture and SELECT smoke."""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path

from analytics_tables import Tables, LAYOUTS, LOCAL_SIZES
from analytics_queries import Queries
from analytics_timing import add_sampling_options, sampling_policy

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('paired', HERE/'run-select.py')
shared = importlib.util.module_from_spec(spec)
spec.loader.exec_module(shared)


class Experiment(Tables, Queries, shared.Experiment):
    def __init__(self, args):
        from pyspark.sql import SparkSession
        self.args = args
        self.rotating = args.rotate_layouts
        self.distributed = self.rotating
        self.root = Path(args.output)
        self.records = self.root/'executions.jsonl'
        self.spark = SparkSession.builder.appName('analytics-v1').getOrCreate()
        self.spark.sparkContext.setLogLevel('WARN')
        self.jvm = self.spark._jvm
        self.lib = self.jvm.dev.sparkbench
        self.c = self.lib.core.Config.load(self.jvm.java.io.File(str(HERE/'local.properties')).toPath())
        self.c.validateWorkload()
        self.map = str(self.c.table())
        self.shared = shared
        self.lib.jobs.OcsfVariant.register(self.spark._jsparkSession)
        self.configure_sessions()
        self.assets = HERE/'sql'
        self.prepared = self.root.parent/'prepared.json'
        self.versions = dict(spark=self.spark.version, iceberg=str(self.jvm.org.apache.iceberg.IcebergBuild.version()))
        if not self.spark.version.startswith('4.1.') or self.versions['iceberg'] != '1.12.0':
            raise RuntimeError('Expected Spark 4.1 and Iceberg 1.12.0')
        self.save('manifest.json', dict(**self.versions, phase=args.phase, mode='local '+args.size,
                  engine=args.engine, comet='1.2.0' if args.engine=='comet' else None,
                  traceReads=args.trace_reads, rotateLayouts=self.rotating, warmups=args.warmups,
                  skipSortFingerprint=args.skip_sort_fingerprint,
                  vectorization=self.spark.conf.get('spark.sql.iceberg.vectorization.enabled'),
                  repetitions=args.repetitions, sampling=args.sampling, compression='zstd', profiling=False))

    def configure_sessions(self):
        if self.args.engine == 'comet':
            if self.args.phase != 'queries' or self.spark.conf.get('spark.comet.enabled') != 'true':
                raise RuntimeError('Expected Comet on a queries-only job')
            # Keep controls, calibration, temporary writes and checks on Spark.
            self.reader = self.spark.newSession()
            self.lib.jobs.OcsfVariant.register(self.reader._jsparkSession)
            self.spark.conf.set('spark.comet.enabled', 'false')
            if self.reader.conf.get('spark.comet.enabled') != 'true':
                raise RuntimeError('Comet is disabled for the query session')

    def write_layout(self, key, statement):
        # The local scheduler reads spark.task.cpus at context creation.
        # Limit overlapping external sorts only while writing wide layouts.
        # Keep the JVM, heap, catalog, SQL settings and container limits unchanged.
        conf = self.spark.sparkContext.getConf()
        original = int(conf.get('spark.task.cpus', '1'))
        writer = max(original, 2)

        def restart(cpus):
            from pyspark.sql import SparkSession
            self.spark.stop()
            self.spark = SparkSession.builder.config('spark.task.cpus', str(cpus)).getOrCreate()
            self.spark.sparkContext.setLogLevel('WARN')
            self.lib.jobs.OcsfVariant.register(self.spark._jsparkSession)
            self.configure_sessions()
            actual = self.spark.sparkContext.getConf()
            if actual.get('spark.task.cpus') != str(cpus):
                raise RuntimeError('Unexpected Spark task CPU setting')
            for k,v in conf.getAll():
                if (k.startswith('spark.sql.') or k=='spark.master') and actual.get(k) != v:
                    raise RuntimeError('Spark configuration drift: '+k)

        if writer != original:
            restart(writer)
        try:
            self.measured('prepare-'+key, lambda: self.sql(statement).collect(), taskCpus=writer)
        finally:
            if writer != original:
                restart(original)

    def run(self):
        if self.args.phase == 'generate':
            self.generate_source()
            return
        if self.args.phase not in ('queries', 'export'):
            self.prepare_tables()
        state = json.loads(self.prepared.read_text())
        self.verify_pins(state)
        if self.args.phase == 'export':
            queries = self.selected()
            self.calibration(queries, state)
            self.verify_pins(state)
            self.save('comparison.json', dict(
                sourceFingerprint=state['sourceFingerprint'], selection=self.choice,
                parametersSha256=hashlib.sha256((self.root/'parameters.json').read_bytes()).hexdigest(),
                snapshots={k:v['snapshot'] for k,v in state['tables'].items()},
                verification='skipped', size=self.args.size))
        elif self.args.phase != 'prepare':
            if state.get('verification') == 'skipped':
                raise ValueError('Timing-only preparation requires export and scripts/benchmarks/local-comparison')
            self.run_queries(state)
            self.verify_pins(state)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', required=True)
    parser.add_argument('--phase', choices=['generate','prepare','queries','all','export'], default='all')
    parser.add_argument('--skip-verification', action='store_true')
    parser.add_argument('--skip-sort-fingerprint', action='store_true')
    parser.add_argument('--size', choices=LOCAL_SIZES, default='smoke',
                        help='Source MAP size (smoke: 10,000 events, s: 50 GiB, m: 100 GiB)')
    parser.add_argument('--engine', choices=['oss','comet'], default='oss')
    parser.add_argument('--query-ids', default='')
    parser.add_argument('--suite', action='append')
    parser.add_argument('--trace-reads', action='store_true')
    parser.add_argument('--only-layout', choices=LAYOUTS[1:])
    parser.add_argument('--rotate-layouts', action='store_true')
    parser.add_argument('--warmups', type=int, choices=[0,1], default=0)
    parser.add_argument('--repetitions', type=int, choices=range(1,11),
                        help='Initial measured runs per case (S and M: 2, smoke: 1)')
    add_sampling_options(parser)
    args = parser.parse_args()
    if args.skip_sort_fingerprint and (args.phase != 'prepare' or not args.rotate_layouts or args.skip_verification):
        parser.error('--skip-sort-fingerprint requires rotating --phase prepare without --skip-verification')
    scaled = args.size != 'smoke'
    if args.repetitions is None:
        args.repetitions = 2 if scaled else 1
    args.sampling = sampling_policy(args, scaled)
    args.reference_run = None
    experiment = Experiment(args)
    try:
        experiment.run()
        experiment.save('status.json',dict(status='success'))
    except Exception as error:
        experiment.save('status.json',dict(status='failed', reason=str(error)[:1500]))
        raise
    finally:
        experiment.spark.stop()


if __name__ == '__main__':
    main()

#!/usr/bin/env python3
"""Spark 4.1 Iceberg analytics fixture and SELECT smoke."""
import argparse
import importlib.util
import json
from pathlib import Path

from analytics_tables import Tables
from analytics_queries import Queries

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
        self.assets = HERE/'sql'
        self.prepared = self.root.parent/'prepared.json'
        self.versions = dict(spark=self.spark.version, iceberg=str(self.jvm.org.apache.iceberg.IcebergBuild.version()))
        if not self.spark.version.startswith('4.1.') or self.versions['iceberg'] != '1.12.0':
            raise RuntimeError('Expected Spark 4.1 and Iceberg 1.12.0')
        self.save('manifest.json', dict(**self.versions, phase=args.phase, mode='local '+args.size,
                  traceReads=args.trace_reads, rotateLayouts=self.rotating, warmups=args.warmups,
                  vectorization=self.spark.conf.get('spark.sql.iceberg.vectorization.enabled'),
                  repetitions=args.repetitions, compression='zstd', profiling=False))

    def run(self):
        if self.args.phase == 'generate':
            self.generate_source()
            return
        if self.args.phase != 'queries':
            self.prepare_tables()
        state = json.loads(self.prepared.read_text())
        self.verify_pins(state)
        if self.args.phase != 'prepare':
            self.run_queries(state)
            self.verify_pins(state)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', required=True)
    parser.add_argument('--phase', choices=['generate','prepare','queries','all'], default='all')
    parser.add_argument('--size', choices=['s','smoke'], default='smoke')
    parser.add_argument('--query-ids', default='')
    parser.add_argument('--suite', action='append')
    parser.add_argument('--trace-reads', action='store_true')
    parser.add_argument('--rotate-layouts', action='store_true')
    parser.add_argument('--warmups', type=int, choices=[0,1], default=0)
    parser.add_argument('--repetitions', type=int, default=1)
    args = parser.parse_args()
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

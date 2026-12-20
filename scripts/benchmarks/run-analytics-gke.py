"""Distributed Spark analytics on a dedicated, retained Iceberg namespace."""
import argparse
import importlib.util
import json
from pathlib import Path

from analytics_queries import Queries
from analytics_timing import add_sampling_options, sampling_policy
from analytics_tables import Tables

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('map_runner', HERE / 'run-map-select.py')
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class Analytics(Tables, Queries, runner.MapExperiment):
    distributed = True

    def __init__(self, args):
        super().__init__(args)
        self.lib = self.jvm.dev.sparkbench
        self.shared = runner.shared
        self.assets = HERE / 'sql'
        self.lib.jobs.OcsfVariant.register(self.spark._jsparkSession)
        self.prepared = self.root / 'prepared.json'
        self.manifest.update(phase=args.phase, mode='distributed analytics', compression='zstd',
                             sampling=args.sampling, cache='No explicit DataFrame cache',
                             fileIO='GCSFileIO', validation='Pinned inputs and distributed fingerprints')
        self.save('manifest.json', self.manifest)

    def run(self):
        if self.args.phase == 'prepare':
            self.prepare_tables()
        else:
            self.prepared = HERE / 'prepared.json'
        state = json.loads(self.prepared.read_text())
        self.verify_pins(state)
        if self.args.phase == 'queries':
            self.run_queries(state)
            self.verify_pins(state)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--properties', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--results-uri', required=True)
    parser.add_argument('--phase', choices=['prepare', 'queries'], required=True)
    parser.add_argument('--engine', choices=['oss'], required=True)
    parser.add_argument('--query-ids', default='')
    parser.add_argument('--warmups', type=int, choices=[0, 1], default=1)
    parser.add_argument('--repetitions', type=int, choices=range(1, 11), default=2)
    add_sampling_options(parser)
    parser.set_defaults(trace_reads=False, reference_run=None)
    args = parser.parse_args()
    args.sampling = sampling_policy(args, True)
    experiment = Analytics(args)
    try:
        experiment.run()
        experiment.save('status.json', dict(status='success'))
    except BaseException as error:
        experiment.save('status.json', dict(status='failed', reason=str(error)[:1500]))
        raise
    finally:
        try:
            experiment.spark.stop()
        finally:
            experiment.sync_results()


if __name__ == '__main__':
    main()

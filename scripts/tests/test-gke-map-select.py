#!/usr/bin/env python3
"""Offline submission contract: fixed CPU/task budgets, GCS identity and MAP-only input."""
import argparse
import importlib.util
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

ROOT=Path(__file__).resolve().parents[2]
spec=importlib.util.spec_from_file_location('gke_map',ROOT/'scripts/benchmarks/gke-map-select.py')
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)


class Submission(unittest.TestCase):
    def test_retention_rejects_changed_snapshot_or_extra_references_before_mutation(self):
        spec=importlib.util.spec_from_file_location('map_runner',ROOT/'scripts/benchmarks/run-map-select.py')
        runner=importlib.util.module_from_spec(spec);spec.loader.exec_module(runner)
        for expected,refs in [(100,{'main':101,'select_sorted':101}),
                              (101,{'main':101,'select_sorted':100}),
                              (101,{'main':101,'select_sorted':101,'keep-me':99})]:
            app=object.__new__(runner.MapExperiment)
            app.map='bench.events.example'
            app.args=SimpleNamespace(engine='oss',expected_snapshot=expected)
            # Any attempt to use this table for a mutation fails the test.
            loader=SimpleNamespace(loadIcebergTable=lambda *args:object())
            app.jvm=SimpleNamespace(org=SimpleNamespace(apache=SimpleNamespace(iceberg=SimpleNamespace(spark=SimpleNamespace(Spark3Util=loader)))))
            app.spark=SimpleNamespace(_jsparkSession=None)
            app.snapshot=lambda _:101
            app.sql=lambda _:SimpleNamespace(collect=lambda:[SimpleNamespace(name=k,snapshot_id=v) for k,v in refs.items()])
            with self.assertRaisesRegex(RuntimeError,'expected current sorted snapshot'):app.retain_sorted()

    def test_retention_requires_expected_snapshot_and_oss(self):
        app=object.__new__(m.Gke);app.c={}
        for engine,snapshot in [('oss',None),('comet',123)]:
            app.args=argparse.Namespace(phase='retain-sorted',engine=engine,expected_snapshot=snapshot)
            with self.assertRaisesRegex(ValueError,'expected-snapshot'):app.submit()

    def test_smoke_purge_requires_retention_phase(self):
        app=object.__new__(m.Gke);app.c={}
        app.args=argparse.Namespace(phase='queries',engine='oss',drop_smoke=True)
        with self.assertRaisesRegex(ValueError,'only valid'):app.submit()

    def test_comet_full_submission(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp=Path(tmp);m.STATE=tmp/'runs'
            connection=tmp/'connection.json'
            connection.write_text(json.dumps(dict(context='example-context',project='example-project',region='europe-west4',
                zone='europe-west4-a',cluster='example-cluster',bucket='example-bucket',registry='example.registry/images',
                workload_service_account='jobs@example-project.iam.gserviceaccount.com',catalog_disk='example-catalog')))
            args=argparse.Namespace(connection=connection,engine='comet',size='full',phase='queries',reference=None)
            app=m.Gke(args);m.write(m.STATE/'images.json',dict(oss='example/oss@sha256:example',comet='example/comet@sha256:example',init='example/python@sha256:example'))
            m.write(m.STATE/'runtime-base.json',dict(files={},application={'uri':'gs://example-bucket/app.jar','sha256':'example'},artifacts=dict(oss=[],comet=[])))
            app.kubectl=lambda *a,**kw:json.dumps({'items':[]})
            applied=[];app.apply=applied.append
            app.submit()
            pod=applied[-1];container=pod['spec']['containers'][0];command=container['command']
            conf=dict(value.split('=',1) for i,value in enumerate(command) if i and command[i-1]=='--conf')
            self.assertEqual(conf['spark.executor.instances'],'14')
            self.assertEqual(pod['spec']['initContainers'][0]['name'],'benchmark-runtime')
            self.assertEqual(conf['spark.executor.extraClassPath'],'/opt/spark/bench/jars/*:/opt/spark/bench/spark-bench-jobs.jar')
            self.assertEqual(conf['spark.kubernetes.executor.request.cores'],'5')
            self.assertEqual(conf['spark.kubernetes.executor.limit.cores'],'5')
            self.assertEqual(command[command.index('--executor-cores')+1],'6')
            self.assertEqual(conf['spark.memory.offHeap.size'],'30g')
            self.assertEqual(container['resources']['requests']['memory'],'18Gi')
            self.assertEqual(conf['spark.sql.catalog.bench.type'],'rest')
            self.assertEqual(conf['spark.sql.catalog.bench.io-impl'],'org.apache.iceberg.gcp.gcs.GCSFileIO')
            self.assertIn('/opt/spark/bench/run-map-select.py',command)
            self.assertNotIn('variant',applied[0]['data']['effective.properties'])
            self.assertEqual(conf['spark.sql.iceberg.vectorization.enabled'],'true')
            self.assertNotIn('spark.comet.metrics.enabled',conf)
            self.assertTrue(all('credentialsSecret' not in str(obj) for obj in applied))


if __name__=='__main__':unittest.main()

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
    def test_standalone_q15_calibrates_once_and_reuses_exact_oss_sql(self):
        from unittest.mock import patch
        spec=importlib.util.spec_from_file_location('map_q15',ROOT/'scripts/benchmarks/run-map-select.py')
        runner=importlib.util.module_from_spec(spec);spec.loader.exec_module(runner)
        with tempfile.TemporaryDirectory() as temp:
            reference=None
            for engine in ['oss','comet']:
                app=object.__new__(runner.MapExperiment)
                app.root=Path(temp)/engine;app.root.mkdir()
                app.records=app.root/'executions.jsonl'
                app.map='bench.events.fixture'
                app.args=SimpleNamespace(engine=engine,query_ids='Q15',reference_run=reference,warmups=1,repetitions=2)
                app.snapshot=lambda _:123
                app.stats=lambda _:dict(rows=100,files=2)
                schema=SimpleNamespace(json=lambda:'{}',fields=[SimpleNamespace(name='eventid'),SimpleNamespace(name='attributes')])
                app.spark=SimpleNamespace(table=lambda _:SimpleNamespace(schema=schema))
                seen=[]
                frame=SimpleNamespace(_jdf=SimpleNamespace(queryExecution=lambda:SimpleNamespace(executedPlan=lambda:SimpleNamespace(toString=lambda:'scan'))))
                def sql(text):
                    if 'snapshot_id FROM' in text:return SimpleNamespace(collect=lambda:[[123]])
                    seen.append(text)
                    return frame
                app.sql=sql
                app.consume=lambda _:dict(fingerprint=['0','0','0'],samples=[])
                app.save=lambda name,value:(app.root/name).write_text(json.dumps(value))
                def measured(label,action,**extra):
                    action()
                    with app.records.open('a') as stream:stream.write(json.dumps(dict(wallSeconds=1,**extra))+'\n')
                app.measured=measured
                def forbidden(*args):raise AssertionError('Unrelated or repeated calibration')
                app.choose_keys=app.choose_late_filter=app.powershell_population=app.parameters=app.check_regex_fixtures=forbidden
                calibrations=[]
                def calibrate():
                    calibrations.append(True)
                    return dict(predicate="eventid='80000000-0000-4000-8000-000000000000'",expectedMatches=0,candidateDataFiles=2,snapshot=123)
                app.choose_zero_match=calibrate if engine=='oss' else forbidden
                with patch.object(runner,'Path',side_effect=lambda value:ROOT/'sql/select/queries.json' if str(value)=='/opt/spark/bench/sql/queries.json' else Path(value)):
                    app.queries()
                self.assertEqual(len(seen),3)
                self.assertEqual(len(set(seen)),1)
                self.assertIn('VERSION AS OF 123',seen[0])
                self.assertIn('to_json(map_from_entries',seen[0])
                self.assertEqual(len(calibrations),1 if engine=='oss' else 0)
                rows=json.loads((app.root/'query-validation.json').read_text())
                self.assertEqual(rows,[dict(query='Q15',table='map',fingerprint=['0','0','0'])])
                if reference:
                    self.assertEqual((app.root/'Q15-map.sql').read_text(),(Path(reference)/'Q15-map.sql').read_text())
                app.save('status.json',dict(status='success'))
                reference=str(app.root)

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

    def test_stale_query_runtime_is_rejected_before_cloud_calls(self):
        previous=m.STATE
        try:
            with tempfile.TemporaryDirectory() as temp:
                m.STATE=Path(temp)
                m.write(m.STATE/'runtime-base.json',dict(files={'sql/queries.json':'obsolete suite'}))
                app=object.__new__(m.Gke);app.c={}
                app.args=argparse.Namespace(phase='queries',engine='oss')
                app.kubectl=lambda *a,**kw:self.fail('Stale runtime must not contact Kubernetes')
                with self.assertRaisesRegex(RuntimeError,'Stale query runtime'):app.submit()
        finally:m.STATE=previous

    def test_analytics_s_assets_and_manifest(self):
        args = argparse.Namespace(size='analytics-s', engine='oss', phase='prepare',
                                  query_ids=None, prepared=None, reference=None)
        files = m.analytics_files(args)
        self.assertIn('dataset.targetBytes=53687091200', files['config/workloads/ocsf-analytics-s.properties'])
        self.assertIn('analytics_scaled.py',files)
        self.assertIn('analytics_timing.py',files)
        self.assertIn('analytics_planning.py',files)
        self.assertNotIn('prepared.json',files)
        args.phase = 'queries'
        with self.assertRaisesRegex(ValueError, 'prepared'):
            m.analytics_files(args)
        with tempfile.TemporaryDirectory() as tmp:
            args.prepared = Path(tmp)/'prepared.json'
            tables = {'map':dict(table='bench.analytics_s_v1.events_map')}
            tables.update({str(i):{} for i in range(9)})
            args.prepared.write_text(json.dumps(dict(version='analytics-v1',tables=tables)))
            self.assertEqual(json.loads(m.analytics_files(args)['prepared.json'])['tables'],tables)
            args.engine = 'comet'
            with self.assertRaisesRegex(ValueError, 'OSS'):
                m.analytics_files(args)

    def test_comet_and_analytics_submissions(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp=Path(tmp);m.STATE=tmp/'runs'
            connection=tmp/'connection.json'
            connection.write_text(json.dumps(dict(context='example-context',project='example-project',region='europe-west4',
                zone='europe-west4-a',cluster='example-cluster',bucket='example-bucket',registry='example.registry/images',
                workload_service_account='jobs@example-project.iam.gserviceaccount.com',catalog_disk='example-catalog')))
            args=argparse.Namespace(connection=connection,engine='comet',size='full',phase='queries',reference=None)
            app=m.Gke(args);m.write(m.STATE/'images.json',dict(oss='example/oss@sha256:example',comet='example/comet@sha256:example',init='example/python@sha256:example'))
            files={name:(ROOT/'scripts/benchmarks'/name).read_text() for name in ['run-select.py','run-map-select.py']}
            files.update({'sql/'+p.name:p.read_text() for p in (ROOT/'sql/select').glob('*.json')})
            m.write(m.STATE/'runtime-base.json',dict(files=files,application={'uri':'gs://example-bucket/app.jar','sha256':'example'},artifacts=dict(oss=[],comet=[])))
            app.kubectl=lambda *a,**kw:json.dumps({'items':[]})
            applied=[];app.apply=applied.append
            def check_memory(heap, offheap, overhead, total):
                command = applied[-1]['spec']['containers'][0]['command']
                conf = dict(value.split('=',1) for i,value in enumerate(command) if i and command[i-1]=='--conf')
                config = next(item for item in reversed(applied) if item['metadata']['name'].endswith('-config'))
                props = dict(line.split('=',1) for line in config['data']['effective.properties'].splitlines())
                self.assertEqual(command[command.index('--executor-memory')+1], f'{heap}g')
                self.assertEqual(props['spark.executor.memory'], f'{heap}g')
                self.assertEqual(conf['spark.executor.memoryOverhead'], f'{overhead}g')
                self.assertEqual(props['spark.executor.memoryOverhead'], f'{overhead}g')
                self.assertEqual(conf.get('spark.memory.offHeap.size','0g'), f'{offheap}g')
                self.assertEqual(props.get('spark.conf.spark.memory.offHeap.size','0g'), f'{offheap}g')
                self.assertEqual(conf.get('spark.memory.offHeap.enabled','false'), 'true' if offheap else 'false')
                self.assertEqual(heap+offheap+overhead, total)
            app.submit()
            check_memory(6,28,4,38)
            pod=applied[-1];container=pod['spec']['containers'][0];command=container['command']
            conf=dict(value.split('=',1) for i,value in enumerate(command) if i and command[i-1]=='--conf')
            self.assertEqual(conf['spark.executor.instances'],'14')
            self.assertEqual(pod['spec']['initContainers'][0]['name'],'benchmark-runtime')
            self.assertEqual(conf['spark.executor.extraClassPath'],'/opt/spark/bench/jars/*:/opt/spark/bench/spark-bench-jobs.jar')
            self.assertEqual(conf['spark.kubernetes.executor.request.cores'],'5')
            self.assertEqual(conf['spark.kubernetes.executor.limit.cores'],'5')
            self.assertEqual(command[command.index('--executor-cores')+1],'6')
            self.assertEqual(conf['spark.comet.expression.RLike.allowIncompatible'],'true')
            payload=json.loads(next(obj for obj in applied if obj['metadata']['name'].endswith('-runtime'))['data']['runtime.json'])
            template=json.loads(payload['files']['executor-template.json'])
            self.assertEqual(template['spec']['topologySpreadConstraints'][0]['maxSkew'],1)
            self.assertEqual(pod['spec']['affinity']['podAffinity']['requiredDuringSchedulingIgnoredDuringExecution'][0]['labelSelector']['matchLabels'],{'app':'iceberg-rest'})
            self.assertEqual(container['resources']['requests']['memory'],'18Gi')
            self.assertEqual(conf['spark.sql.catalog.bench.type'],'rest')
            self.assertEqual(conf['spark.sql.catalog.bench.io-impl'],'org.apache.iceberg.gcp.gcs.GCSFileIO')
            self.assertIn('/opt/spark/bench/run-map-select.py',command)
            self.assertNotIn('variant',applied[0]['data']['effective.properties'])
            self.assertEqual(conf['spark.sql.iceberg.vectorization.enabled'],'true')
            self.assertNotIn('spark.comet.metrics.enabled',conf)
            self.assertTrue(all('credentialsSecret' not in str(obj) for obj in applied))
            args.task_slots=10;args.query_ids='Q06';args.warmups=0;args.repetitions=1
            args.executor_budget=36
            # Keep fake submissions distinct without touching real generated state.
            from unittest.mock import patch
            with patch.object(m.datetime,'datetime') as clock:
                clock.now.return_value.strftime.return_value='custom-slots'
                clock.now.return_value.isoformat.return_value='2026-01-01T00:00:00Z'
                app.submit()
            check_memory(6,26,4,36)
            command=applied[-1]['spec']['containers'][0]['command']
            self.assertEqual(command[command.index('--executor-cores')+1],'10')
            self.assertEqual(command[command.index('--query-ids')+1],'Q06')
            self.assertEqual(command[command.index('--warmups')+1],'0')
            self.assertEqual(command[command.index('--repetitions')+1],'1')
            self.assertNotIn('--short-query-seconds', command)
            args.executor_budget=38
            args.engine, args.size = 'oss', 'analytics-s'
            args.prepared = tmp/'prepared.json'
            tables = {'map':dict(table='bench.analytics_s_v1.events_map')}
            tables.update({str(i):{} for i in range(9)})
            m.write(args.prepared, dict(version='analytics-v1', tables=tables))
            args.short_query_seconds, args.short_repetitions = 2.5, 7
            with patch.object(m.datetime,'datetime') as clock:
                clock.now.return_value.strftime.return_value='adaptive'
                clock.now.return_value.isoformat.return_value='2026-01-01T00:01:00Z'
                app.submit()
            check_memory(32,0,6,38)
            command = applied[-1]['spec']['containers'][0]['command']
            self.assertIn('/opt/spark/bench/run-analytics-gke.py', command)
            self.assertEqual(command[command.index('--short-query-seconds')+1], '2.5')
            self.assertEqual(command[command.index('--short-repetitions')+1], '7')


if __name__=='__main__':unittest.main()

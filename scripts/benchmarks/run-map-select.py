#!/usr/bin/env python3
"""MAP-only OCSF query suite for a configured Spark session, independent of deployment."""
import argparse
import importlib.util
import json
from pathlib import Path
import re
import statistics

# Reuse the versioned SQL helpers, distributed sink and lightweight measurement boundary.
spec = importlib.util.spec_from_file_location('paired_select', Path(__file__).with_name('run-select.py'))
shared = importlib.util.module_from_spec(spec)
spec.loader.exec_module(shared)
literal, ident, attr_expr = shared.literal, shared.ident, shared.attr_expr


class MapExperiment(shared.Experiment):
    def __init__(self, args):
        import hashlib
        from pyspark.sql import SparkSession
        self.spark = SparkSession.builder.appName('ocsf-map-select-' + args.engine).getOrCreate()
        self.spark.sparkContext.setLogLevel('WARN')
        self.args = args
        self.root = Path(args.output)
        self.root.mkdir(parents=True, exist_ok=True)
        self.records = self.root / 'executions.jsonl'
        self.jvm = self.spark._jvm
        self.c = self.jvm.dev.sparkbench.core.Config.load(self.jvm.java.io.File(args.properties).toPath())
        self.c.validateWorkload()
        self.map = str(self.c.table())
        if not self.spark.version.startswith('4.1.') or str(self.jvm.org.apache.iceberg.IcebergBuild.version()) != '1.12.0':
            raise RuntimeError('This profile requires Spark 4.1 and Iceberg 1.12.0 for both engines')
        settings = dict(self.spark.sparkContext.getConf().getAll())
        self.manifest = dict(engine=args.engine, sparkVersion=self.spark.version,
                             icebergVersion=str(self.jvm.org.apache.iceberg.IcebergBuild.fullVersion()),
                             table=self.map, targetMapBytes=int(self.c.number('dataset.targetBytes')),
                             warmups=args.warmups, repetitions=args.repetitions, selectedQueries=args.query_ids, profiling=False,
                             sparkSettings={k:v for k,v in settings.items() if k.startswith(('spark.executor.', 'spark.driver.',
                               'spark.memory.', 'spark.comet.', 'spark.sql.iceberg.', 'spark.kubernetes.executor.request.',
                               'spark.kubernetes.executor.limit.')) or k in ['spark.sql.adaptive.enabled', 'spark.shuffle.manager',
                               'spark.io.compression.codec','spark.sql.shuffle.partitions','spark.plugins']},
                             applicationJarSha256=hashlib.sha256(Path('/opt/spark/bench/spark-bench-jobs.jar').read_bytes()).hexdigest(),
                             queryRunnerSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                             sink='JVM distributed count/hash, including sink CPU and row conversion in query timing',
                             cache=f'{args.warmups} warm-ups and {args.repetitions} measured runs per query; no explicit DataFrame cache',
                             validation='Repeated query fingerprints and cross-engine comparison; metadata row counts after sort; no extra full-table validation scan')
        self.save('manifest.json', self.manifest)
        self.c.store(self.jvm.java.io.File(str(self.root / 'effective.properties')).toPath())
        self.sql('CREATE NAMESPACE IF NOT EXISTS ' + self.c.get('catalog.name') + '.' + self.c.get('catalog.namespace'))

    def snapshot(self, table):
        return int(self.jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(self.spark._jsparkSession, table).currentSnapshot().snapshotId())

    def await_executors(self):
        import time
        expected = int(self.spark.conf.get('spark.executor.instances'))
        deadline = time.monotonic() + 600
        while True:
            registered = int(self.spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size()) - 1
            if registered == expected:
                return registered
            if time.monotonic() > deadline:
                raise RuntimeError(f'Executor readiness timeout: {registered} registered, {expected} required')
            print(f'EXECUTOR_READINESS registered={registered} expected={expected}', flush=True)
            time.sleep(5)

    def measured(self, label, fn, **extra):
        extra['registeredExecutorsAtStart'] = self.await_executors()
        return super().measured(label, fn, **extra)

    def sync_results(self):
        """Persist small reports with the same workload identity; outside measurement."""
        io = self.jvm.org.apache.iceberg.gcp.gcs.GCSFileIO()
        properties = self.jvm.java.util.HashMap()
        properties.put('gcs.project-id', self.c.get('gcs.projectId'))
        io.initialize(properties)
        try:
            for source,prefix in [(self.root,''),(Path('/work/events'),'events/')]:
                for path in sorted(source.rglob('*')):
                    if path.is_file():
                        uri = self.args.results_uri.rstrip('/') + '/' + prefix + str(path.relative_to(source))
                        stream = io.newOutputFile(uri).createOrOverwrite()
                        try:
                            with path.open('rb') as input_file:
                                while chunk := input_file.read(1024*1024):stream.write(bytearray(chunk))
                        finally: stream.close()
        finally: io.close()

    def prepare(self):
        self.measured('generate-map', lambda: self.jvm.dev.sparkbench.dataset.Generator.prepare(self.spark._jsparkSession, self.c))
        tagged = self.sql(f"SELECT snapshot_id FROM {self.map}.refs WHERE name='select_sorted'").collect()
        if tagged:
            if int(tagged[0][0]) != self.snapshot(self.map):
                raise RuntimeError('Retained sorted snapshot is not the current snapshot')
            self.save('prepared.json', dict(reused=True, snapshot=self.snapshot(self.map), stats=self.stats(self.map)))
            return
        before = self.stats(self.map)
        order = self.c.eventSortOrder()
        self.sql(f"ALTER TABLE {self.map} WRITE ORDERED BY {order}")
        outcome = {}
        def sort():
            result = self.sql(f"CALL bench.system.rewrite_data_files(table=>'{self.map}',strategy=>'sort',sort_order=>'{order}',options=>map('rewrite-all','true','target-file-size-bytes','536870912','max-concurrent-file-group-rewrites','5','max-file-group-size-bytes','10737418240'))").collect()
            outcome['procedure'] = [r.asDict() for r in result]
        self.measured('sort-map', sort)
        after = self.stats(self.map)
        if before['rows'] != after['rows']:
            raise RuntimeError('Compaction metadata row count mismatch')
        if any(r.get('failed_data_files_count',0) for r in outcome['procedure']):
            raise RuntimeError('A sort file-group failed')
        self.sql(f"ALTER TABLE {self.map} CREATE TAG select_sorted AS OF VERSION {self.snapshot(self.map)}")
        self.save('prepared.json', dict(reused=False, before=before, after=after, snapshot=self.snapshot(self.map), **outcome))

    def retain_sorted(self):
        """Explicitly retire the generation baseline, retaining only sorted data."""
        import hashlib
        table = self.jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(self.spark._jsparkSession, self.map)
        refs = {str(r.name): int(r.snapshot_id) for r in self.sql(f'SELECT name,snapshot_id FROM {self.map}.refs').collect()}
        current = self.snapshot(self.map)
        if (self.args.engine != 'oss' or self.args.expected_snapshot != current
                or refs.get('select_sorted') != current
                or set(refs) - {'main','select_sorted','benchmark_input'}):
            raise RuntimeError('Retention requires OSS, the expected current sorted snapshot and no other references')
        smoke = 'bench.events.events_map_processmix_ps5_1g_gke_v1'
        if self.args.drop_smoke and self.map == smoke:
            raise RuntimeError('Cannot purge the table being retained')
        # Generator tables disable GC to protect reusable baselines. This explicit
        # retirement path is limited to the dedicated GKE fixture, with no clones.
        owned = {'events_map_processmix_ps5_200g_v1','events_map_processmix_ps5_1g_gke_v1'}
        if self.map != 'bench.events.events_map_processmix_ps5_200g_v1':
            raise RuntimeError('Sorted-only retirement is restricted to the dedicated GKE full table')
        names = {str(r.tableName) for r in self.sql('SHOW TABLES IN bench.events').collect()}
        if names - owned:
            raise RuntimeError('Unexpected tables in the fixture; audit shared files before enabling GC')
        if self.spark.catalog.tableExists(smoke):
            other = self.jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(self.spark._jsparkSession, smoke)
            first, second = str(table.location()).rstrip('/')+'/', str(other.location()).rstrip('/')+'/'
            if first.startswith(second) or second.startswith(first):
                raise RuntimeError('Table locations overlap; refusing garbage collection')
        def file_state():
            files = sorted((str(r.file_path), int(r.file_size_in_bytes), int(r.record_count))
                           for r in self.sql(f'SELECT file_path,file_size_in_bytes,record_count FROM {self.map}.files').collect())
            return dict(snapshot=self.snapshot(self.map), stats=self.stats(self.map),
                        fileListSha256=hashlib.sha256(json.dumps(files).encode()).hexdigest(), files=files)
        before = file_state()
        self.save('retention-before.json', dict(**before, refs=refs,
                  snapshots=[int(s.snapshotId()) for s in table.snapshots()]))
        table.updateProperties().set('gc.enabled','true').commit()
        if 'benchmark_input' in refs:
            table.manageSnapshots().removeTag('benchmark_input').commit()
        table.expireSnapshots().expireOlderThan(self.jvm.java.lang.System.currentTimeMillis()).retainLast(1).cleanExpiredFiles(True).commit()
        table.refresh()
        self.spark.catalog.refreshTable(self.map)
        after = file_state()
        if before != after or [int(s.snapshotId()) for s in table.snapshots()] != [current]:
            raise RuntimeError('Retention did not preserve exactly the sorted snapshot and its files')
        if self.args.drop_smoke and self.spark.catalog.tableExists(smoke):
            other.updateProperties().set('gc.enabled','true').commit()
            self.sql(f'DROP TABLE {smoke} PURGE').collect()
            if self.spark.catalog.tableExists(smoke):
                raise RuntimeError('Smoke table purge did not complete')
        # Check that every retained object is still readable without scanning its data.
        for path, size, _ in after['files']:
            item = table.io().newInputFile(path)
            if not item.exists() or int(item.getLength()) != size:
                raise RuntimeError('Retained data file missing or changed: ' + path)
        self.save('retention-after.json', dict(**after, droppedSmoke=bool(self.args.drop_smoke),
                  snapshots=[int(s.snapshotId()) for s in table.snapshots()], verifiedFiles=len(after['files'])))

    def choose_keys(self):
        from collections import Counter
        # Sample candidate names/values, then count both predicates on the full scope.
        # Avoid exploding every MAP entry of a 200 GiB table just to select two keys.
        events = self.sql(f"SELECT eventtype,count(*) n FROM {self.map} GROUP BY eventtype ORDER BY n DESC,eventtype LIMIT 10").collect()
        for event in events:
            scope = 'eventtype=' + literal(event[0])
            scalar = json.loads(self.jvm.dev.sparkbench.jobs.OcsfVariant.scalarTypesJson(event[0]))
            samples = self.sql(f"SELECT attributes FROM {self.map} WHERE {scope} LIMIT 64").collect()
            counts = Counter(key for row in samples for key,value in row[0].items()
                             if value is not None and scalar.get(key) == 'string')
            ordered = sorted(counts, key=lambda key:(-counts[key],key))
            if len(ordered)<2:continue
            chosen = [ordered[0],ordered[-1]]
            entries=[]
            for key in chosen:
                values=Counter(row[0][key] for row in samples if row[0].get(key) is not None)
                value=sorted(values,key=lambda v:(-values[v],v))[0]
                entries.append(dict(key=key,sqlType='string',value=value,scope=scope))
            expressions=[]
            for i,entry in enumerate(entries):
                expr=attr_expr(entry['key'])
                expressions.extend([f"sum(CASE WHEN {expr} IS NOT NULL THEN 1 ELSE 0 END) AS rows_{i}",
                                    f"sum(CASE WHEN {expr}={literal(entry['value'])} THEN 1 ELSE 0 END) AS matches_{i}"])
            observed=self.sql(f"SELECT {','.join(expressions)} FROM {self.map} WHERE {scope}").first()
            for i,entry in enumerate(entries):
                entry['keyRows']=int(observed[2*i]);entry['expectedMatches']=int(observed[2*i+1])
                if entry['expectedMatches']<1:raise RuntimeError('Sampled MAP value vanished')
            entries.sort(key=lambda e:(-e['keyRows'],e['key']))
            result=dict(common=entries[0],lessCommon=entries[1],
                        selectionMethod='64-row candidate sample, followed by full scoped counts; frequency comparison is within the selected pair')
            self.save('key-selection.json',result)
            return result
        raise RuntimeError('Unable to select two real scalar MAP keys')

    def probe_regex(self):
        if self.args.engine!='comet':raise RuntimeError('Native regex probe requires Comet')
        # Keep the synthetic input native so RangeExec does not force the
        # partial aggregate (and its regex expressions) back to the JVM.
        self.spark.conf.set('spark.comet.exec.range.enabled','true')
        rules=self.check_regex_fixtures()
        rules=[*rules,self.powershell_hunt]
        subjects=[];expressions=[]
        for i,rule in enumerate(rules):
            subject=f"CASE WHEN id % 2 = 0 THEN {literal(rule['positive'])} ELSE {literal(rule['negative'])} END"
            subjects.append(subject+f' AS subject_{i}')
            expressions.append(f"sum(CASE WHEN subject_{i} RLIKE {literal(rule['pattern'])} THEN 1 ELSE 0 END) AS rule_{i}")
        # Materialize fixtures so Catalyst cannot fold RLIKE over the two
        # literal CASE branches into a boolean CASE before Comet sees it.
        uri=self.args.results_uri.rstrip('/')+'/regex-probe-input'
        self.sql('SELECT '+','.join(subjects)+' FROM range(0,100,1,2)').write.mode('errorifexists').parquet(uri)
        self.spark.read.parquet(uri).createOrReplaceTempView('regex_probe_input')
        text='SELECT '+','.join(expressions)+' FROM regex_probe_input'
        frame=self.sql(text)
        values=list(frame.collect()[0])
        if values!=[50]*len(rules):raise RuntimeError('Native regex fixtures differ from expected matches')
        self.audit_native_regex(frame,'regex-probe')
        self.save('regex-probe.json',dict(patterns=len(rules),expectedMatchesPerPattern=50,actualMatches=values))

    def queries(self):
        snapshot = self.snapshot(self.map)
        tag = self.sql(f"SELECT snapshot_id FROM {self.map}.refs WHERE name='select_sorted'").collect()
        if not tag or int(tag[0][0]) != snapshot:
            raise RuntimeError('Prepare and retain the sorted input before queries')
        state = dict(table=self.map, snapshot=snapshot, stats=self.stats(self.map), schema=json.loads(self.spark.table(self.map).schema.json()))
        self.save('table-state.json', state)
        templates = json.loads(Path("/opt/spark/bench/sql/queries.json").read_text())
        ids = self.args.query_ids.split(',') if self.args.query_ids else None
        if ids and (len(set(ids)) != len(ids) or set(ids)-{q['id'] for q in templates}):
            raise ValueError('Unknown or duplicate query ID')
        selected = [q for q in templates if ids is None or q['id'] in ids]
        zero_only = ids == ['Q15']
        if ids and not self.args.reference_run and not (zero_only and self.args.engine == 'oss'):
            raise RuntimeError('Query selection requires a reference, except a fresh OSS Q15 calibration')
        rules = [] if zero_only else (json.loads((Path(self.args.reference_run)/'regex-rules.json').read_text()) if ids==['Q06'] and self.args.reference_run else self.check_regex_fixtures())
        self.save("query-suite.json", templates)
        reference = Path(self.args.reference_run) if self.args.reference_run else None
        if reference:
            shared.validate_reference_suite(reference, templates, ['map'], ids)
            old = json.loads((reference/'table-state.json').read_text())
            if old['snapshot'] != snapshot or old['table'] != self.map:
                raise RuntimeError('Reference belongs to another table/snapshot')
            if json.loads((reference/'status.json').read_text()).get('status') != 'success':
                raise RuntimeError('Reference run is incomplete')
            expected = {r['query']:r['fingerprint'] for r in json.loads((reference/'query-validation.json').read_text())}
            keys = {} if zero_only else json.loads((reference/'key-selection.json').read_text())
        else:
            keys = {} if zero_only else self.choose_keys()
            expected = {}
        self.save('key-selection.json', keys)
        self.save('regex-rules.json', rules)
        self.late_filter = {} if zero_only else (json.loads((reference / "late-filter-selection.json").read_text()) if reference else self.choose_late_filter())
        self.save("late-filter-selection.json", self.late_filter)
        self.zero_match = json.loads((reference / 'zero-match-selection.json').read_text()) if reference else self.choose_zero_match()
        self.save('zero-match-selection.json', self.zero_match)
        self.powershell_selection = {} if zero_only else (json.loads((reference / "powershell-hunt-selection.json").read_text()) if reference else self.powershell_population())
        self.save("powershell-hunt-selection.json", self.powershell_selection)
        params = {} if reference else (dict(zero_match_predicate=self.zero_match['predicate']) if zero_only else self.parameters({'shredded':keys['common'],'residual':keys['lessCommon']},False))
        if not reference:
            params['table'] = self.map + ' VERSION AS OF ' + str(snapshot)
            schema = self.spark.table(self.map).schema
            params['attribute_payload'] = 'to_json(map_from_entries(array_sort(map_entries(attributes))))'
            params['wide_fields'] = ','.join('to_json(map_from_entries(array_sort(map_entries(attributes)))) AS attributes' if f.name=='attributes' else ident(f.name) for f in schema.fields)
        validations,summary = [],[]
        for query in selected:
            text = (reference/(query['id']+'-map.sql')).read_text().rstrip().rstrip(';') if reference else shared.render_query_sql(query, params)
            (self.root/(query['id']+'-map.sql')).write_text(text+';\n')
            fingerprint = None
            times = []
            for index in range(self.args.warmups+self.args.repetitions):
                rep=0 if index<self.args.warmups else index-self.args.warmups+1
                observed = {}
                def action():
                    frame = self.sql(text)
                    observed['output'] = self.consume(frame)
                    observed['frame'] = frame
                label = query['id'] + '-map-' + ('warmup' if rep == 0 else str(rep))
                self.measured(label, action, query=query['id'], table='map', warmup=rep==0, repetition=rep)
                output = observed['output']
                plan = observed['frame']._jdf.queryExecution().executedPlan().toString()
                (self.root/(label+'.plan.txt')).write_text(plan)
                self.save(label+'-coverage.json',dict(engine=self.args.engine, nativePlanMarkers=sorted(set(re.findall(r'Comet[A-Za-z0-9_]+',plan))), note='Saved AQE plan; verify final native execution with event-log summary'))
                if self.args.engine=='comet' and query['feature'] in ['regex','selective-powershell-regex']:
                    self.audit_native_regex(observed['frame'],label)
                self.save(label+'-output.json',output)
                shared.check_late_filter_output(query['feature'], output, self.late_filter)
                shared.check_powershell_hunt(query['feature'], output, self.powershell_selection)
                if query['feature'] == 'selective-powershell-regex':self.save('powershell-hunt-selection.json', self.powershell_selection)
                if fingerprint is not None and output['fingerprint'] != fingerprint:
                    raise RuntimeError('Query changed across repetitions: '+label)
                fingerprint = output['fingerprint']
                if query['feature'] == 'attribute-lookup':
                    shared.check_attribute_counts(output['samples'], keys['common'], keys['lessCommon'])
            if reference and fingerprint != expected[query['id']]:
                raise RuntimeError('Engine differs from reference for '+query['id'])
            validations.append(dict(query=query['id'], table='map', fingerprint=fingerprint))
            records = [json.loads(line) for line in self.records.read_text().splitlines()]
            times = [r['wallSeconds'] for r in records if r.get('query')==query['id'] and not r.get('warmup')]
            summary.append(dict(query=query['id'], name=query['name'], feature=query['feature'], description=query['description'], featureDescription=query['featureDescription'], seconds=times, medianSeconds=statistics.median(times)))
            self.save('query-validation.json', validations)
            self.save('summary.json', summary)
        if self.snapshot(self.map) != snapshot:
            raise RuntimeError('Input snapshot changed during the suite')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--properties',required=True)
    p.add_argument('--output',required=True)
    p.add_argument('--results-uri',required=True)
    p.add_argument('--phase',choices=['prepare','queries','all','retain-sorted','regex-probe'],default='all')
    p.add_argument('--expected-snapshot',type=int)
    p.add_argument('--drop-smoke',action='store_true')
    p.add_argument('--engine',choices=['oss','comet'],default='oss')
    p.add_argument('--reference-run')
    p.add_argument('--query-ids')
    p.add_argument('--warmups',type=int,choices=[0,1],default=1)
    p.add_argument('--repetitions',type=int,choices=range(1,11),default=2)
    args=p.parse_args()
    e=MapExperiment(args)
    try:
        if args.phase in ['prepare','all']:e.prepare()
        if args.phase in ['queries','all']:e.queries()
        if args.phase == 'retain-sorted':e.retain_sorted()
        if args.phase == 'regex-probe':e.probe_regex()
        e.save('status.json',dict(status='success'))
    except BaseException as error:
        e.save('status.json',dict(status='failed',error=str(error)))
        raise
    finally:
        try:e.spark.stop()
        finally:e.sync_results()


if __name__=='__main__':main()

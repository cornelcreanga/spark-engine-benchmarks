#!/usr/bin/env python3
"""Offline registry, layout selection and validation checks for analytics-v1."""
import importlib.util
import json
import re
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT/'scripts/benchmarks'
sys.path.insert(0, str(SCRIPTS))
from analytics_pages import PAGE_IDS, central_bounds, page_parameters, point_candidates, select_pages
from analytics_planning import EVENT_TYPES, union_panel
from analytics_diagnostics import coverage, density_filters, page_geometry, physical_evidence, sweep_ranges, trace_summary
from analytics_suites import SUITES, selection
from analytics_timing import (case_medians, repetition_target, sampling_policy, timing_breakdown)
from analytics_scaled import SPARSE_EVENTS, ScaleReference, reference_case
from analytics_queries import Queries, cases, domain_lists, filename_selection, join_evidence, restrict_layout, suite
from analytics_reference import (Reference, above_mean_traffic, boolean_matches, check_estimates, fingerprint,
                                 machine_activity, network_neighbors, peak, risk_report, running_traffic, time_peak,
                                 sparse_events, union_report)
from analytics_tables import LAYOUTS, Tables, VERSION, NAMES, check_populations
from trino_pages import COUNTER, check_pair, scan_metrics, trino

spec = importlib.util.spec_from_file_location('paired', SCRIPTS/'run-select.py')
shared = importlib.util.module_from_spec(spec)
spec.loader.exec_module(shared)
ASSETS = ROOT/'sql/select'


def case_parameters():
    params = {k:k for k in LAYOUTS}
    params.update(inventory='inventory', union_customers=[f'customer{i}' for i in range(8)])
    params['wide_fields'] = ','.join('c'+str(i) for i in range(205)) + ',digest(e,a)'
    params['points'] = {tier:dict(id=tier, cid='cid', sid='sid', kind='file_activity')
                        for tier in ('low','mid','high')}
    for size in (10, 1000, 10000):
        params[f'domains_{size}'] = f'list_{size}'
    return params


class AnalyticsTest(unittest.TestCase):
    def test_local_scaled_generation(self):
        from tempfile import TemporaryDirectory
        from unittest.mock import patch

        spec = importlib.util.spec_from_file_location('local_analytics', SCRIPTS/'local-analytics.py')
        launcher = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(launcher)
        for size, gib, phase in [('s', 50, 'generate'), ('m', 100, 'generate'), ('m', 100, 'prepare')]:
            with self.subTest(size=size, phase=phase), TemporaryDirectory(dir=ROOT/'build') as temp:
                root = Path(temp)/'fixture'
                argv = ['local-analytics.py', '--size', size, '--phase', phase, '--output', str(root)]
                if phase == 'prepare':
                    root.mkdir()
                    (root/'generated.json').write_text('{}')
                    argv.append('--skip-sort-fingerprint')
                def complete(command, **kwargs):
                    next(root.glob('run-*')).joinpath('status.json').write_text('{"status":"success"}')
                with (patch.object(sys, 'argv', argv),
                      patch.object(launcher, 'stage_jars', side_effect=lambda runtime: runtime.mkdir()),
                      patch.object(launcher.subprocess, 'check_output', return_value=''),
                      patch.object(launcher.subprocess, 'run', side_effect=complete) as run):
                    launcher.main()
                command = run.call_args.args[0]
                self.assertEqual(command[command.index('--size')+1], size)
                self.assertIn('--rotate-layouts', command)
                self.assertEqual('--skip-sort-fingerprint' in command, phase == 'prepare')
                self.assertIn('spark.task.cpus=2', command)
                self.assertIn('spark.sql.shuffle.partitions=100', command)
                folder = next(root.glob('run-*'))
                plan = json.loads((folder/'plan.json').read_text())
                self.assertEqual((plan['size'], plan['cores'], plan['memory'], plan['heap']),
                                 (size, 8, '18g', '14g'))
                self.assertEqual(plan['sampling']['minRepetitions'], 2)
                runtime = folder/'runtime'
                workload = f'config/workloads/ocsf-analytics-{size}.properties'
                self.assertIn('config.workload='+workload, (runtime/'local.properties').read_text().splitlines())
                values = (runtime/workload).read_text().splitlines()
                self.assertIn('config.parent=ocsf-analytics-v1.properties', values)
                self.assertIn(f'dataset.targetBytes={gib * 1024**3}', values)
                self.assertIn(f'catalog.namespace=analytics_{size}_v1', values)

    def test_skip_sort_fingerprint_scope(self):
        from unittest.mock import patch
        spec = importlib.util.spec_from_file_location('local_analytics', SCRIPTS/'local-analytics.py')
        launcher = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(launcher)
        for args in [['--phase', 'prepare'], ['--size', 'm', '--phase', 'queries'],
                     ['--size', 's', '--phase', 'prepare', '--skip-verification']]:
            argv = ['local-analytics.py', '--output', 'build/test', '--skip-sort-fingerprint', *args]
            with (self.subTest(args=args), patch.object(sys, 'argv', argv),
                  patch('argparse.ArgumentParser.error', side_effect=SystemExit) as error,
                  self.assertRaises(SystemExit)):
                launcher.main()
            self.assertIn('skip-sort-fingerprint requires', error.call_args.args[0])

    def test_rotating_layouts_still_check_logical_content(self):
        from tempfile import TemporaryDirectory
        from unittest.mock import Mock, call
        app = Tables()
        app.rotating = True
        app.map = 'bench.ns.events_map'
        app.views = {'map': 'bench.ns.events_map VERSION AS OF 2'}
        app.spark = Mock()
        app.spark.conf.get.return_value = 'hadoop'
        app.c = Mock()
        app.scalar_fields = Mock(return_value='eventtype')
        app.current = Mock(return_value=3)
        app.stats = Mock(return_value={'bytes': 1})
        app.sql, app.write_layout, app.verify_order, app.save = Mock(), Mock(), Mock(), Mock()
        app.logical_digest = Mock(side_effect=['same', 'same', 'different'])
        state = dict(sortFingerprint='skipped', partitioning='bucket(2,cid)',
                     tables=dict(map=dict(snapshot=2, stats=dict(bytes=1))))
        with TemporaryDirectory() as temp:
            app.root = Path(temp)
            with app.temporary_layout('nested', state) as view:
                self.assertIn('VERSION AS OF 3', view)
            with self.assertRaisesRegex(RuntimeError, 'Temporary layout differs'):
                with app.temporary_layout('mixed', state):
                    self.fail('Invalid layout was exposed to queries')
        self.assertEqual(app.logical_digest.call_args_list.count(call('map', app.views['map'])), 1)
        self.assertEqual(app.logical_digest.call_count, 3)
        self.assertEqual(app.verify_order.call_count, 2)

    def test_local_query_memory(self):
        from tempfile import TemporaryDirectory
        from unittest.mock import patch

        spec = importlib.util.spec_from_file_location('local_analytics', SCRIPTS/'local-analytics.py')
        launcher = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(launcher)
        for size,engine,limit,heap,offheap in [('s','comet','18g','6g','8g'), ('s','oss','18g','14g','0g'),
                                                ('m','comet','18g','6g','8g'), ('m','oss','18g','14g','0g'),
                                                ('smoke','comet','12g','5g','3g'), ('smoke','oss','12g','8g','0g')]:
            with self.subTest(size=size,engine=engine), TemporaryDirectory() as temp:
                temp = Path(temp).resolve()
                root = Path(temp)/'build'/'fixture'
                root.mkdir(parents=True)
                (root/'prepared.json').write_text('{}')
                argv = ['local-analytics.py','--output',str(root),'--size',size,'--engine',engine,'--phase','queries']
                def complete(command, **kwargs):
                    next(root.glob('run-*')).joinpath('status.json').write_text('{"status":"success"}')
                with (patch.object(launcher,'ROOT',Path(temp)), patch.object(sys,'argv',argv),
                      patch.object(launcher,'stage'), patch.object(launcher,'stage_comet'),
                      patch.object(launcher.subprocess,'run',side_effect=complete) as run):
                    launcher.main()
                command = run.call_args.args[0]
                plan = json.loads(next(root.glob('run-*/plan.json')).read_text())
                self.assertEqual(command[command.index('--memory')+1], limit)
                self.assertEqual(command[command.index('--driver-memory')+1], heap)
                self.assertEqual((plan['memory'],plan['heap']), (limit,heap))
                self.assertEqual(plan['config'].get('spark.memory.offHeap.size','0g'), offheap)
                self.assertEqual('spark.memory.offHeap.size='+offheap in command, engine=='comet')

    def test_adaptive_threshold_and_cap(self):
        args = SimpleNamespace(repetitions=2, short_query_seconds=None, short_repetitions=None)
        policy = sampling_policy(args, True)
        self.assertEqual(repetition_target(policy, [1]), 2)
        self.assertEqual(repetition_target(policy, [2,8]), 2)
        self.assertEqual(repetition_target(policy, [1,8,90,90]), 5)
        self.assertEqual(repetition_target(sampling_policy(args, False), [1,1]), 2)
        args.short_query_seconds = 0
        self.assertEqual(repetition_target(sampling_policy(args, True), [0.1,0.2]), 2)
        args.short_query_seconds, args.short_repetitions = 1.5, 7
        self.assertEqual(repetition_target(sampling_policy(args, False), [1,1]), 7)
        for threshold, count in [(0,5), (-1,5), (float('nan'),5), (float('inf'),5), (5,2)]:
            args.short_query_seconds, args.short_repetitions = threshold, count
            with self.assertRaises(ValueError):
                sampling_policy(args, True)

    def test_medians_use_each_case_and_layout_independently(self):
        policy = dict(minRepetitions=2, maxRepetitions=5, shortQuerySeconds=5)
        rows = [dict(query='Q55', table=table, case=case, repetition=i, wallSeconds=t,
                     planningSeconds=t/10, taskSpanSeconds=0.1, otherSeconds=None)
                for table,case,times in [('map','in-10',[1,3,200,2,4]), ('map','in-1000',[6,8]),
                                         ('nested','in-10',[4,6])]
                for i,t in enumerate(times,1)]
        medians = case_medians(rows, policy)
        self.assertEqual([(r['repetitions'],r['medianSeconds']) for r in medians], [(5,3),(2,7),(2,5)])
        self.assertEqual(medians[0]['initialMedianSeconds'], 2)
        self.assertEqual(medians[0]['medianPlanningSeconds'], 0.3)
        self.assertIsNone(medians[0]['medianOtherSeconds'])
        for bad in [rows[:-1], rows+[rows[0]], rows[1:]]:
            with self.assertRaisesRegex(RuntimeError,'Incomplete'):
                case_medians(bad, policy)

    def test_planning_and_task_span_do_not_double_count(self):
        metrics = dict(taskAttempts=4,firstTaskLaunchMs=1200,lastTaskFinishMs=1800,executorRunMs=2000)
        times = timing_breakdown(1, metrics, [(1100,1250),(1000,1150),(1100,1150),(1700,1850)])
        self.assertEqual(times['planningSeconds'], 0.25)
        self.assertEqual(times['taskSpanSeconds'], 0.6)
        self.assertAlmostEqual(times['otherSeconds'], 0.15)
        no_tasks = timing_breakdown(0.1, dict(taskAttempts=0), [(1200,1230)])
        self.assertEqual(no_tasks['taskSpanSeconds'], 0)
        self.assertAlmostEqual(no_tasks['otherSeconds'], 0.07)
        self.assertIsNone(timing_breakdown(1, metrics, [])['planningSeconds'])
        self.assertIsNone(timing_breakdown(0.2, metrics, [(1000,1050)])['taskSpanSeconds'])
        self.assertIsNone(timing_breakdown(1, dict(taskAttempts=1), [(1000,1100)])['otherSeconds'])

    def test_query_catalog_matches_registry(self):
        catalog = (ROOT / 'docs/query-catalog.md').read_text()
        entries = re.findall(r'^### (Q\d+) (.*?)(?=^### |\Z)', catalog, re.M | re.S)
        queries = suite(ASSETS)
        self.assertEqual([qid for qid, _ in entries], [q['id'] for q in queries])

        def tokens(sql):
            # Ignore SQL layout while keeping quoted literals and identifiers intact.
            return re.findall(r"'(?:''|[^'])*'|\w+|[^\s]", sql.strip().rstrip(';'))

        for (qid, entry), query in zip(entries, queries):
            with self.subTest(query=qid):
                count = len(list(cases(query, case_parameters(), shared)))
                self.assertRegex(entry, rf'\b{count} standard cases?\b')
                self.assertIn('What are we looking for?', entry)
                blocks = re.findall(r'```sql\n(.*?)\n```', entry, re.S)
                statements = [tokens(stmt) for block in blocks
                              for stmt in re.sub(r'(?m)^--.*', '', block).split(';')]
                for sql in [query['sql'], *query.get('variants', {}).values()]:
                    self.assertIn(tokens(sql), statements)

    def test_suites(self):
        counts = {}
        for q in suite(ASSETS):
            counts[q['id']] = len(list(cases(q, case_parameters(), shared)))
        self.assertEqual(selection(None,'')['ids'],list(counts))
        for name,ids in SUITES.items():
            self.assertEqual(selection([name],'')['ids'],list(ids))
        self.assertEqual(len(SUITES['smoke']), 10)
        self.assertEqual(len(SUITES['core']), 25)
        self.assertIn('Q54', SUITES['core'])
        self.assertNotIn('Q46', SUITES['core'])
        self.assertIn('Q46', SUITES['distributed'])
        self.assertIn('Q56', SUITES['distributed'])
        self.assertEqual(SUITES['windows'], ('Q05','Q21','Q28','Q56','Q58','Q59'))
        self.assertEqual(sum(counts[q] for q in SUITES['windows']),14)
        self.assertEqual(len(SUITES['distributed']),25)
        self.assertEqual(sum(counts[q] for q in SUITES['distributed']),39)
        self.assertEqual(SUITES['planning'], ('Q55', 'Q62', 'Q63'))
        self.assertEqual(sum(counts[q] for q in SUITES['planning']),11)
        self.assertEqual(sum(counts[q] for q in SUITES['core']),53)
        combined = selection(['core','page-index'],'')
        self.assertEqual(sum(counts[q] for q in combined['ids']),58)
        self.assertEqual(combined['diagnostics'],[])
        all_cases = selection(['full','selective-decoding','storage','nested'],'')
        self.assertEqual(all_cases['ids'],list(counts))
        self.assertEqual(len(all_cases['diagnostics']),3)
        self.assertEqual(selection(None,'Q19,Q35')['diagnostics'],[])
        for suites, requested in [(['core','core'],''), (['unknown'],''), (['core'],'Q01')]:
            with self.assertRaises(ValueError):
                selection(suites,requested)

    def test_calibrated_intervals(self):
        keys = [f'{n:05}' for n in range(10000)]
        counts = []
        for bp,lo,hi,ids in sweep_ranges(keys[::-1]):
            self.assertLessEqual(lo,hi)
            self.assertEqual(ids, [k for k in keys if (lo <= k <= hi if bp else lo < k < hi)])
            counts.append(len(ids))
        self.assertEqual(counts,[0,1,10,100,1000,10000])
        with self.assertRaises(ValueError):
            list(sweep_ranges(keys[:500]))
        with self.assertRaises(ValueError):
            list(sweep_ranges(keys+[keys[1]]))

    def test_density_uses_real_pages(self):
        def group(start,end):
            parts = {k:[dict(first=start,end=end,bytes=b)] for k,b in [('key',10),('value',90)]}
            return dict(path='file:/a', first=start, rows=end-start, payloadPages=parts)
        groups = [group(0,100),group(100,200),group(200,280)]
        positions = {str(i):('file:/a',i) for i in range(280)}
        pages,cutoffs,mapping = page_geometry(groups,positions)
        self.assertEqual(cutoffs,{'file:/a':200})
        choices = list(density_filters(positions,cutoffs,shared.literal))
        self.assertEqual([len(ids) for _,_,ids in choices],[2,20,100,200])
        for n,where,ids in choices:
            self.assertIn("WHEN 'file:/a' THEN 200",where)
            evidence = coverage(ids,pages,mapping)
            self.assertEqual(evidence['matchingMapPages'],2)
            self.assertEqual(evidence['valuePageBytes'],180)
        with self.assertRaises(ValueError):
            page_geometry(groups,dict(positions, duplicate=('file:/a',1)))
        groups[0]['payloadPages']['key'][0]['end'] = 99
        with self.assertRaises(ValueError):
            page_geometry(groups,positions)

    def test_trace_distinguishes_overlapping_reads(self):
        ranges = {'/a':dict(calls=3, bytes=24, ranges=[[10,20],[8,18],[30,34]])}
        groups = [dict(path='file:/a', payloadPages={'value':[dict(offset=n,bytes=10)
                                                               for n in (10,20,30)]})]
        self.assertEqual(trace_summary(ranges,groups),
                         dict(files=1,calls=3,bytes=24,uniqueBytes=16,
                              mapValuePagesTouched=2,mapValuePageBytes=14))
        self.assertNotIn('mapValuePagesTouched',trace_summary(ranges,[]))

    def test_cases(self):
        queries = suite(ASSETS)
        self.assertEqual(len({q['feature'] for q in queries}), 63)
        params = case_parameters()
        rendered = {(q['id'], layout, case): values for q in queries
                    for layout, case, sql, values in cases(q, params, shared)}
        self.assertEqual(len(rendered), 129)
        for tier in ('low','mid','high'):
            for stage in ('base','tenant','kind','machine'):
                self.assertEqual(rendered['Q17','map',tier+'-'+stage]['id'], shared.literal(tier))
        for width in (2, 20, 200):
            self.assertEqual(len(rendered['Q18','map',str(width)]['projection'].split(',')), width)
        self.assertEqual(rendered['Q18','map','all']['projection'], params['wide_fields'])
        for q in range(35,45):
            for layout in LAYOUTS:
                self.assertEqual(rendered[f'Q{q}',layout,'base']['table'], layout)
        mixed = rendered['Q42','mixed','base']
        self.assertEqual(mixed['domain'], 'http.domain')
        self.assertIn('element_at(attributes', mixed['agent'])
        self.assertIn('try_variant_get(extra', mixed['url'])
        self.assertIn('from_json', rendered['Q39','map','base']['headers'])
        self.assertIn('array<struct', rendered['Q39','variant','base']['headers'])

    def test_scaled_populations(self):
        report = dict(halfHour=dict(firstOnly=3,secondOnly=4,both=10,intersectAll=70,exceptAll=15),
                      correlation=dict(network=48,withDns=40,ordered=40,rapid=15,dnsOnly=8),
                      httpJoins=dict(total=100,inventory=6,enrichment=80,both=5))
        check_populations(report)
        for section,key,value in [('halfHour','firstOnly',0),('halfHour','secondOnly',0),
                                  ('halfHour','intersectAll',10),('halfHour','exceptAll',3),
                                  ('correlation','network',40),('correlation','rapid',40),
                                  ('httpJoins','inventory',100)]:
            broken = {**report, section:{**report[section], key:value}}
            with self.assertRaises(RuntimeError):
                check_populations(broken)

    def test_rare_positive_and_filename_floor(self):
        feature = 'selective-powershell-regex'
        selection = dict(expectedMatches=1, eligibleRows=40, maxMatchFraction=0.001)
        shared.check_powershell_hunt(feature, dict(fingerprint=['1']), selection)
        for hits in ('0','2'):
            with self.assertRaises(RuntimeError):
                shared.check_powershell_hunt(feature, dict(fingerprint=[hits]), selection)
        file = SimpleNamespace(kept=86,asDict=lambda:dict(kept=86))
        app = SimpleNamespace(sql=lambda text:SimpleNamespace(first=lambda:file))
        self.assertEqual(filename_selection(app,'events',True),dict(kept=86))
        with self.assertRaises(RuntimeError):
            filename_selection(app,'events',False)

    def test_point_candidates_are_cumulative(self):
        point = dict(path='a',id='8',cid='c',kind='file',sid='m')
        groups = [dict(path='a',bounds={}), dict(path='a',bounds={'sid':('a','d')}),
                  dict(path='a',bounds={'eventtype':('network','network')}),
                  dict(path='b',bounds={}), dict(path='a',bounds={'eventid':('1','4')})]
        result = point_candidates(groups, {'a':0,'b':1}, point)
        self.assertEqual([r['candidateRowGroups'] for r in result.values()], [4,3,2,1])
        self.assertEqual([r['candidateFiles'] for r in result.values()], [2,1,1,1])

    def test_reject_invalid_selection(self):
        runner = Queries()
        runner.assets = ASSETS
        for ids in ('Q00', 'Q40,Q40', 'Q89', 'Q35,'):
            runner.args = SimpleNamespace(query_ids=ids)
            with self.assertRaises(ValueError):
                runner.selected()

    def test_risk_policy_expansion(self):
        query = next(q for q in suite(ASSETS) if q['id'] == 'Q62')
        sql = {name:template.format(**values)
               for _,name,template,values in cases(query,case_parameters(),shared)}
        self.assertEqual(set(sql), {'compact', 'expanded'})
        self.assertGreaterEqual(len(sql['expanded'].encode()), 50_000)
        self.assertEqual(sql['expanded'].count(' OR '), 28*7)
        self.assertEqual(sql['expanded'].count(' AS risk_'), 28)
        # Exercise all eight combinations at equality and either side of the
        # threshold range. Include tied byte counts and machines with no HTTP.
        with closing(sqlite3.connect(':memory:')) as db:
            db.execute('CREATE TABLE inventory(cid,sid,department,risk_score,is_critical)')
            db.execute('CREATE TABLE map(cid,sid,eventtype,traffic__bytes_in,traffic__bytes_out,http_response__code)')
            fleet, events = {}, []
            for flags in range(8):
                for risk in (1,2,19,20,21,82,83,84,99):
                    sid = f'{flags}-{risk}'
                    critical, sent = bool(flags & 1), 2 if flags & 2 else 1
                    fleet['c',sid] = SimpleNamespace(department=sid,risk_score=risk,is_critical=critical)
                    db.execute('INSERT INTO inventory VALUES (?,?,?,?,?)', ('c',sid,sid,risk,critical))
                    db.execute("INSERT INTO map VALUES ('c',?,'network_activity',1,?,NULL)", (sid,sent))
                    events.append(SimpleNamespace(cid='c',sid=sid,eventtype='network_activity',
                                                  traffic__bytes_in=1,traffic__bytes_out=sent))
                    if flags & 4:
                        db.execute("INSERT INTO map VALUES ('c',?,'http_activity',NULL,NULL,400)", (sid,))
                        events.append(SimpleNamespace(cid='c',sid=sid,eventtype='http_activity',http_response__code=400))
            expected = risk_report(events, fleet)
            for statement in sql.values():
                self.assertCountEqual(db.execute(statement), expected)

    def test_union_branches(self):
        query = next(q for q in suite(ASSETS) if q['id'] == 'Q63')
        params = case_parameters()
        ids = params['union_customers']
        with closing(sqlite3.connect(':memory:')) as db:
            db.execute('CREATE TABLE map(cid,eventtype,severity_id)')
            events = [SimpleNamespace(cid=cid,eventtype=kind,severity_id=severity)
                      for cid in ids+['outside'] for kind in (*EVENT_TYPES,'unused') for severity in (1,1,3)]
            db.executemany('INSERT INTO map VALUES (?,?,?)', [(e.cid,e.eventtype,e.severity_id) for e in events])
            expected = union_report(events, ids)
            self.assertEqual(len(expected), 32)
            for _,name,template,values in cases(query,params,shared):
                sql = template.format(**values)
                self.assertEqual(name, f"branches-{sql.count('UNION ALL')+1}")
                self.assertCountEqual(db.execute(sql), expected)
        rows = [SimpleNamespace(cid=str(i)) for i in range(15)]
        app = SimpleNamespace(shared=shared,sql=lambda _:SimpleNamespace(collect=lambda:rows))
        self.assertEqual(union_panel(app,'map'), [str(i) for i in range(0,15,2)])
        rows.clear()
        with self.assertRaises(RuntimeError):
            union_panel(app,'map')

    def test_cte_consumers_and_subqueries(self):
        query = next(q for q in suite(ASSETS) if q['id'] == 'Q56')
        params = dict(case_parameters(), customer="'tenant'", machine="'host'",
                      map='bench.events.fixture VERSION AS OF 42')
        sql = {case:template.format(**values)
               for _,case,template,values in cases(query,params,shared)}
        self.assertEqual(list(sql), ['base','filtered','subqueries','window'])
        self.assertEqual(sql['window'].count('OVER (PARTITION BY cid)'), 2)
        self.assertNotIn('JOIN', sql['window'])
        for case in ('base','filtered'):
            self.assertEqual(sql[case].count('FROM traffic'), 2)
            self.assertEqual(sql[case].count(params['map']), 1)
        self.assertIn("WHERE sid<>'host'", sql['filtered'])
        self.assertIn("WHERE m.cid='tenant'", sql['filtered'])
        self.assertNotIn('WITH ', sql['subqueries'])
        definition = sql['base'].split('WITH traffic AS (')[1].split(') SELECT m.cid')[0]
        self.assertEqual(sql['subqueries'].count(definition), 2)

    def test_cte_reference(self):
        # Two observations on host a, a tie at the mean, and a one-machine tenant.
        rows = [SimpleNamespace(cid=c, sid=s, traffic__bytes=v) for c,s,v in
                [('x','a',5),('x','a',7),('x','b',8),('x','c',4),('y','d',11)]]
        base = above_mean_traffic(rows)
        self.assertEqual(base, [('x','a',12,24,3)])
        filtered = above_mean_traffic(rows,'x','a')
        self.assertEqual(filtered, [('x','a',12,12,2), ('x','b',8,12,2)])
        self.assertEqual(above_mean_traffic(rows,'y','d'), [])
        ref = Reference.__new__(Reference)
        ref.expected, ref.hashes = {56:base, (56,'filtered'):filtered}, {}
        for case, expected in [('base',base),('filtered',filtered),('subqueries',base),('window',base)]:
            self.assertEqual(ref.check('Q56',case,None,dict(fingerprint=fingerprint(expected))), 'exact')
        with self.assertRaisesRegex(RuntimeError,'Q56 mismatch'):
            ref.check('Q56','subqueries',None,dict(fingerprint=fingerprint(filtered)))

    def test_reuse_plan_evidence(self):
        def seq(nodes):
            def iterator():
                pending = list(nodes)
                return SimpleNamespace(hasNext=lambda: bool(pending), next=lambda: pending.pop(0))
            return SimpleNamespace(iterator=iterator)

        def node(key, kind, children=(), subqueries=()):
            return SimpleNamespace(id=lambda:key, getClass=lambda:SimpleNamespace(getSimpleName=lambda:kind),
                        children=lambda:seq(children), subqueries=lambda:seq(subqueries),
                        supportsColumnar=lambda:False,
                        scan=lambda:SimpleNamespace(readSchema=lambda:SimpleNamespace(simpleString=lambda:'schema')))

        source = node(1,'BatchScanExec')
        branch = node(2,'HashAggregateExec',[source])
        nested = node(3,'SubqueryBroadcastExec',[branch])
        probe = node(4,'BatchScanExec',subqueries=[nested])
        reused = node(5,'ReusedExchangeExec')
        plan = node(6,'BroadcastHashJoinExec',[probe,reused])
        scans, evidence = physical_evidence(plan)
        self.assertEqual([s['subquery'] for s in scans], [False, True])
        self.assertEqual(evidence, dict(aggregateNodes=1,subqueryScans=1,reusedExchanges=1,unionNodes=0,
                                       windowNodes=0,sortNodes=0,shuffleExchanges=0,
                                       reusedSubqueries=0,cacheScans=0))
        # Two paths to the same Spark plan ID must not inflate the counts.
        scans, evidence = physical_evidence(node(7,'UnionExec',[branch, branch]))
        self.assertEqual(evidence['unionNodes'],1)
        self.assertEqual(len(scans),1)
        self.assertEqual(evidence['aggregateNodes'],1)
        window = node(10,'WindowExec',[node(9,'SortExec',[node(8,'ShuffleExchangeExec')])])
        _, evidence = physical_evidence(window)
        for name in ('windowNodes','sortNodes','shuffleExchanges'):
            self.assertEqual(evidence[name],1)

    def test_comet_scan_coverage_uses_runtime_metrics(self):
        empty = SimpleNamespace(iterator=lambda:SimpleNamespace(hasNext=lambda:False))
        values = {}
        def lookup(key):
            return SimpleNamespace(isDefined=lambda:key in values,
                                   get=lambda:SimpleNamespace(value=lambda:values[key]))
        scan = SimpleNamespace(id=lambda:1, getClass=lambda:SimpleNamespace(
            getSimpleName=lambda:'CometIcebergNativeScanExec'),
            children=lambda:empty, subqueries=lambda:empty, supportsColumnar=lambda:True,
            metrics=lambda:SimpleNamespace(get=lookup),
            originalPlan=lambda:SimpleNamespace(scan=lambda:SimpleNamespace(
                readSchema=lambda:SimpleNamespace(simpleString=lambda:'struct<id:int>'))))
        for counters,executed in [({},False),({'output_rows':0,'elapsed_compute':4},False),
                                  ({'output_rows':1},True),({'num_splits':1},True),
                                  ({'output_rows':0,'bytes_scanned':101},True)]:
            values.clear()
            values.update(counters)
            scans, plan = physical_evidence(scan)
            self.assertEqual(scans[0]['nativeScanExecuted'],executed)
            self.assertEqual(scans[0]['readSchema'],'struct<id:int>')
            self.assertEqual(plan['cometOperators'][0]['metrics'], counters)

    def test_comet_sessions_keep_controls_on_spark(self):
        spec = importlib.util.spec_from_file_location('analytics', SCRIPTS/'run-analytics.py')
        analytics = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(analytics)
        app = analytics.Experiment.__new__(analytics.Experiment)
        app.args = SimpleNamespace(phase='queries', engine='comet')
        registered = []
        app.lib = SimpleNamespace(jobs=SimpleNamespace(
            OcsfVariant=SimpleNamespace(register=registered.append)))
        for token in ('initial', 'after-restart'):
            settings = {'spark.comet.enabled':'true'}
            app.spark = SimpleNamespace(
                conf=SimpleNamespace(get=settings.get, set=settings.__setitem__),
                newSession=lambda:SimpleNamespace(conf=settings.copy(), _jsparkSession=token))
            app.configure_sessions()
            self.assertEqual(app.reader.conf.get('spark.comet.enabled'),'true')
            self.assertEqual(app.spark.conf.get('spark.comet.enabled'),'false')
        self.assertEqual(registered,['initial','after-restart'])
        app.args.phase = 'prepare'
        with self.assertRaisesRegex(RuntimeError,'queries-only'):
            app.configure_sessions()

    def test_time_frame_includes_both_endpoints_and_peers(self):
        start = datetime(2026,1,1)
        def at(seconds, severity=4):
            return SimpleNamespace(eventtime=start+timedelta(seconds=seconds),
                                   eventid=str(seconds), severity_id=severity)
        self.assertEqual(time_peak([at(300), at(0), at(300), at(-1), at(150,7)]), 3)
        self.assertEqual(time_peak([at(0),at(300.001)]), 1)
        self.assertEqual(time_peak([at(0,3)]), 0)
        burst = [at(i) for i in range(120)]
        self.assertEqual((peak(burst),time_peak(burst)), (100,120))

    def test_boolean_nulls_and_overlap(self):
        rows = [SimpleNamespace(eventid=i,dst_endpoint__port=port,severity_id=severity)
                for i,(port,severity) in enumerate([(443,6),(None,4),(443,None),(80,1),
                                                     (None,None),(None,8),(80,None),(80,5)])]
        self.assertEqual(boolean_matches(rows),[(0,),(1,),(2,),(7,)])

    def test_neighbors_rank_and_cumulative_bytes(self):
        def event(i,host,severity):
            return SimpleNamespace(eventid=i, cid='tenant', sid=host, eventtime=datetime(2026,1,1),
                                   dst_endpoint__ip='ip',severity_id=severity,traffic__bytes=severity)
        events = [event('c','m',1),event('b','m',4),event('d','n',3),event('a','m',4)]
        rows = network_neighbors(events)
        self.assertCountEqual(rows[58],[('a',None,'b'),('b','a','c'),('c','b',None),('d',None,None)])
        self.assertIn(('c','b','d'),rows[58,'destination'])
        self.assertCountEqual(rows[58,'ranks'],[('a',1,1),('b',1,1),('c',3,2),('d',1,1)])
        totals,stats = running_traffic(events,lambda e:e.sid)
        self.assertCountEqual(totals,[('a',4),('b',8),('c',9),('d',3)])
        self.assertEqual(stats,dict(windowPartitions=2,largestWindowRows=3))

    def test_outer_and_multiset_semantics(self):
        start = datetime(2026,1,1)
        events = [SimpleNamespace(cid='t',sid=host,eventtime=start+timedelta(minutes=minute))
                  for minute,hosts in [(29,'aaabbc'),(30,'aabbbd')] for host in hosts]
        out = machine_activity(events,start)
        self.assertCountEqual(out[60],[('t','a',3,2),('t','b',2,3),('t','c',1,None),('t','d',None,1)])
        self.assertEqual(out[61],{('t','a'),('t','b')})
        self.assertCountEqual(out[61,'intersect-all'],[('t','a')]*2+[('t','b')]*2)
        self.assertEqual(out[61,'except'],{('t','c')})
        self.assertCountEqual(out[61,'except-all'],[('t','a'),('t','c')])

    def test_join_strategy_is_chosen_by_engine(self):
        joins = {'Q23', 'Q25', 'Q26', 'Q32'}
        templates = {q['id']: q for q in suite(ASSETS) if q['id'] in joins}
        self.assertEqual(set(templates), joins)
        for query in templates.values():
            (_, case, template, _), = cases(query, case_parameters(), shared)
            self.assertEqual(case, 'unhinted')
            self.assertNotIn('/*+', template)
        self.assertEqual(templates['Q25']['sql'].replace('{table}', '{aligned}'),
                         templates['Q32']['sql'])

    def test_sparse_limit_is_the_only_q54_case(self):
        query = next(q for q in suite(ASSETS) if q['id'] == 'Q54')
        (layout, case, template, params), = cases(query, case_parameters(), shared)
        self.assertEqual((layout, case), ('map', 'sparse'))
        sql = template.format(**params)
        self.assertNotIn('ORDER BY', sql.upper())
        self.assertTrue(sql.endswith('LIMIT 100'))
        with closing(sqlite3.connect(':memory:')) as db:
            db.execute('CREATE TABLE map(cid,eventtime,eventid,eventtype,severity_id)')
            events = [SimpleNamespace(cid='a' if i % 2 else 'b', eventtime=i, eventid=key,
                                      eventtype='http_activity', severity_id=3)
                      for i, key in enumerate(['a0000', 'b0001', 'c0002', '0001d', '000'])]
            db.executemany('INSERT INTO map VALUES (?,?,?,?,?)',
                           [(e.cid, e.eventtime, e.eventid, e.eventtype, e.severity_id) for e in events])
            rows = db.execute(sql).fetchall()
            self.assertEqual({r[1] for r in rows}, {'a0000', 'b0001'})
            self.assertEqual(sparse_events(events), set(rows))
            ref = ScaleReference.__new__(ScaleReference)
            ref.source = 'map'
            ref.app = SimpleNamespace(shared=shared, sql=lambda text: SimpleNamespace(
                collect=lambda: db.execute(text).fetchall()))
            ref.eligible = db.execute(f'SELECT count(*) FROM map WHERE {SPARSE_EVENTS}').fetchone()[0]
            self.assertEqual(ref.check('Q54',case,None,{},rows)['validatedRows'], 2)
            with self.assertRaisesRegex(RuntimeError, 'Q54'):
                ref.check('Q54',case,None,{},[rows[0], (2,'c0002','http_activity',3)])

    def test_limit_validates_the_measured_subset(self):
        ref = Reference.__new__(Reference)
        rows = [(datetime(2026,1,1), f'{i}-0000', 'http_activity', 3) for i in range(110)]
        ref.eligible = set(rows)
        def verify(sample):
            # No frame is available to run the query again.
            return ref.check('Q54','sparse',None,dict(fingerprint=fingerprint(sample)),sample)
        for sample in (rows[:100], rows[10:][::-1]):
            self.assertEqual(verify(sample)['validatedRows'], 100)
        for bad in (rows[:99], rows[:101], rows[:99]+rows[:1],
                    rows[:99]+[(*rows[99][:3],0)], rows[:99]+[(rows[0][0],'outside','http_activity',3)]):
            with self.assertRaisesRegex(RuntimeError,'Q54'):
                verify(bad)
        for n in (0, 7):
            ref.eligible = set(rows[:n])
            self.assertEqual(verify(rows[:n])['validatedRows'], n)

    def test_watchlist_stable_hits_and_sql(self):
        query = next(q for q in suite(ASSETS) if q['id'] == 'Q55')
        present = [f'd{i}.example' for i in range(1,80,2)]
        domains = present + present[:3] + [None]
        lists = domain_lists(domains, query['listSizes'])
        self.assertEqual(list(lists), [10,1000,10000])
        self.assertEqual(lists, domain_lists(reversed(domains), query['listSizes']))
        params = case_parameters()
        for size, names in lists.items():
            self.assertEqual(len(names), size)
            self.assertEqual(len(set(names)), size)
            self.assertEqual(set(names).intersection(present), set(lists[10]))
            params[f'domains_{size}'] = ','.join(map(shared.literal, names))
        statements = list(cases(query,params,shared))
        self.assertEqual(len(statements), 6)
        for layout, case, template, values in statements:
            sql = template.format(**values)
            self.assertIn("eventtype='http_activity'",sql)
            self.assertIn('http.domain IN (' if layout == 'nested' else
                          "element_at(attributes,'http_request.url.domain') IN (",sql)
            self.assertEqual(sql.count('.example\''), int(case[3:]))
        for sizes in ([10], [2,2], [3,2], [0,10]):
            with self.assertRaises(ValueError):
                domain_lists(present[:10], sizes)

    def test_page_predicates(self):
        events = [SimpleNamespace(cid='customer', sid=sid, eventtype='file_activity',
                                  eventid=f'id-{i:03}', eventtime=datetime(2026,1,1,12,i//2))
                  for i,sid in enumerate(['b']*40+['a','c'])]
        chosen = select_pages(events)
        self.assertEqual(chosen, select_pages(events[::-1]))
        self.assertEqual((chosen['sid'], chosen['sids']), ('b',['a','c']))
        self.assertEqual(chosen['windowRows'], 2)
        self.assertEqual(sum(chosen['low'] <= e.eventid < chosen['high'] for e in events), 2)
        values = page_parameters(chosen, shared.literal)
        values['table'] = 'bench.events.fixture VERSION AS OF 42'
        queries = {q['id']:trino['translate'](shared.render_query_sql(q,values),42)
                   for q in suite(ASSETS) if q['id'] in PAGE_IDS}
        self.assertEqual(queries['Q50'].split(' WHERE ')[1], queries['Q51'].split(' WHERE ')[1])
        self.assertIn('map_keys(attributes)', queries['Q51'])
        self.assertIn("IN ( 'a' , 'c' )", queries['Q53'])
        self.assertNotIn('sid', queries['Q52'])
        with self.assertRaises(ValueError):
            select_pages(events[:-1])
        with self.assertRaises(ValueError):
            select_pages(events + [events[0]])

    def test_page_evidence(self):
        result = dict(id='test', rows=[[1,0,2,0,3]], wallSeconds=1,
                      stats=dict(cpuTimeMillis=5, physicalInputBytes=512))
        def metrics(positions, count=None):
            counters = {} if count is None else {COUNTER:dict(total=count)}
            return scan_metrics(result, dict(physicalInputPositions=positions, executionTime='8ms',
                                operatorSummaries=[dict(connectorMetrics=counters)]))
        off, on = metrics(1000), metrics(400,600)
        self.assertIsNone(off[COUNTER])
        self.assertEqual(on['physicalInputBytes'],512)
        expected = ['1','2','3']
        self.assertEqual(check_pair('Q49', expected, off, on),600)
        self.assertEqual(check_pair('Q52', expected, off, off),0)
        for invalid in [off, metrics(400), metrics(400,0), metrics(400,500)]:
            with self.assertRaises(RuntimeError):
                check_pair('Q51', expected, off, invalid)
        with self.assertRaises(RuntimeError):
            check_pair('Q52', expected, off, on)
        with self.assertRaises(RuntimeError):
            check_pair('Q50', expected, metrics(1000,1), on)
        with self.assertRaises(RuntimeError):
            check_pair('Q53', ['1','2','4'], off, on)

    def test_validation_detects_value_count_and_order(self):
        ref = Reference.__new__(Reference)
        rows = [(1, 'a', None), (2, 'b', '')]
        ref.expected, ref.hashes = {46: rows}, {}
        frame = SimpleNamespace(collect=lambda: rows)
        correct = dict(fingerprint=fingerprint(rows))
        self.assertEqual(ref.check('Q46','base',frame,correct), 'exact')
        for changed in [rows[:1], rows + rows, [(1, 'a', ''), rows[1]]]:
            with self.assertRaisesRegex(RuntimeError,'mismatch'):
                ref.check('Q46','base',frame,dict(fingerprint=fingerprint(changed)))
        frame.collect = lambda: rows[::-1]
        with self.assertRaisesRegex(RuntimeError, 'ordered'):
            ref.check('Q46','base',frame,correct)

    def test_estimates_with_ties(self):
        rates = [1]*90 + [10]*10
        def estimate(n, p):
            return check_estimates(rates, dict(fingerprint=['1'],samples=[json.dumps([n,p])]))
        self.assertEqual(estimate(98,10)['exactMachines'], 100)
        for args in [(111,10), (99,1), (100,9)]:
            with self.assertRaises(RuntimeError):
                estimate(*args)

    def test_scale_controls(self):
        for qid,case,expected in [
                ('Q17','high-machine',('Q17','high-base')), ('Q32','unhinted',('Q25','unhinted')),
                ('Q33','base',('Q24','base')), ('Q55','in-10000',('Q55','in-10')),
                ('Q56','filtered',('Q56','filtered')), ('Q56','window',('Q56','base')),
                ('Q57','negated',('Q57','base')), ('Q58','reverse',('Q58','base')),
                ('Q58','destination',('Q58','destination')), ('Q61','except',('Q61','except')),
                ('Q62','expanded',('Q62','compact')), ('Q63','branches-32',('Q63','branches-1'))]:
            self.assertEqual(reference_case(qid,case),expected)

    def test_rotation_retains_all_standard_cases(self):
        q = Queries()
        q.choice = {}
        from contextlib import nullcontext
        q.temporary_layout = lambda name,state: nullcontext(name)
        q.workload = lambda queries,params,ref: (
            (query['id'],layout,case) for query in queries
            for layout,case,_,_ in cases(query, params, shared))
        expected = list(q.workload(suite(ASSETS), case_parameters(), None))
        actual = list(q.rotating_workload(suite(ASSETS),case_parameters(),None,{}))
        self.assertCountEqual(expected, actual)
        self.assertEqual(len(actual),129)
        q.choice = {'onlyLayout':'mixed'}
        retry = list(q.rotating_workload(suite(ASSETS),case_parameters(),None,{}))
        self.assertEqual(retry, [row for row in actual if row[1]=='mixed'])
        self.assertEqual(len(retry),10)
        self.assertEqual([LAYOUTS.index(row[1]) for row in actual],
                         sorted(LAYOUTS.index(row[1]) for row in actual))

    def test_layout_retry_selection(self):
        queries = suite(ASSETS)
        full = selection(['full'], '')
        self.assertEqual(len(restrict_layout(queries, full, 'mixed')['ids']), 10)
        self.assertEqual(len(restrict_layout(queries, full, 'nested')['ids']), 11)
        self.assertEqual(len(full['ids']), 63)
        for choice,layout in [(full,'map'), (selection([], 'Q01'),'mixed'),
                              (selection(['nested'],''),'nested')]:
            with self.assertRaises(ValueError):
                restrict_layout(queries, choice, layout)

    def test_global_event_id_ranks_from_bounded_histogram(self):
        for size in (2, 3, 10, 100):
            prefixes = [('aaa', size//2), ('bbb', size-size//2)]
            for hits in range(1, size):
                ranks = central_bounds(prefixes[::-1], size, hits)
                self.assertEqual([pos-1 + (0 if key=='aaa' else size//2) for key,pos in ranks],
                                 [(size-hits)//2, (size-hits)//2 + hits])
        with self.assertRaises(ValueError):
            central_bounds([('aaa', 50)], 100, 1)

    def test_snapshot_or_contract_drift(self):
        app = Tables()
        app.map = 'bench.analytics_s_v1.events_map'
        app.c = None
        app.spark = SimpleNamespace(_jsparkSession=None, table=lambda t: SimpleNamespace(
            schema=SimpleNamespace(json=lambda: '{}')))
        app.lib = SimpleNamespace(dataset=SimpleNamespace(Generator=SimpleNamespace(
            inputFingerprint=lambda c: 'abc', verifyExistingInput=lambda *args: None)))
        app.current = lambda table: 5
        tables = {k: dict(table='bench.analytics_s_v1.'+n, snapshot=5, schema={}) for k,n in NAMES.items()}
        tables['map'] = dict(table=app.map, snapshot=5, schema={})
        for key in LAYOUTS:
            tables[key]['inputSnapshot'] = 3
        def lookup(text):
            event_input = ("name='benchmark_input'" in text and
                           any(tables[k]['table'] + '.refs' in text for k in LAYOUTS))
            return SimpleNamespace(first=lambda: (3 if event_input else 5,))
        app.sql = lookup
        state = dict(version=VERSION, sourceFingerprint='abc', tables=tables)
        app.verify_pins(state)
        self.assertTrue(all(v.endswith('VERSION AS OF 5') for v in app.views.values()))
        with self.assertRaises(RuntimeError):
            app.verify_pins(dict(state, sourceFingerprint='xyz'))
        tables['nested']['inputSnapshot'] = 4
        with self.assertRaisesRegex(RuntimeError, 'benchmark_input'):
            app.verify_pins(state)
        tables['nested']['inputSnapshot'] = 3
        app.sql = lambda text: SimpleNamespace(first=lambda: (3,))
        with self.assertRaisesRegex(RuntimeError, 'select_sorted'):
            app.verify_pins(state)
        app.sql = lookup
        tables['inventory']['snapshot'] = 6
        with self.assertRaises(RuntimeError):
            app.verify_pins(state)
        tables['inventory']['snapshot'] = 5
        app.sql = lambda text: SimpleNamespace(first=lambda: None)
        with self.assertRaises(RuntimeError):
            app.verify_pins(state)

    def test_join_plan(self):
        plan = ('Exchange hashpartitioning(cid#10, classification#22, 8)\n'
                'SortMergeJoin [eventid#1], [eventid#2], Inner\n')
        self.assertEqual(join_evidence(plan), dict(joins=['SortMergeJoin'], eventIdExchanges=0))
        self.assertEqual(join_evidence(plan + 'Exchange hashpartitioning(eventid#1, 8)')['eventIdExchanges'], 1)


if __name__ == '__main__':
    unittest.main()

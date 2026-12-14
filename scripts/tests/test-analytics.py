#!/usr/bin/env python3
"""Offline registry, layout selection and validation checks for analytics-v1."""
import importlib.util
import json
from datetime import datetime
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT/'scripts/benchmarks'
sys.path.insert(0, str(SCRIPTS))
from analytics_pages import PAGE_IDS, page_parameters, select_pages
from analytics_diagnostics import coverage, density_filters, page_geometry, sweep_ranges, trace_summary
from analytics_suites import SUITES, selection
from analytics_queries import Queries, cases, join_evidence, suite
from analytics_reference import Reference, check_estimates, fingerprint
from analytics_tables import LAYOUTS, Tables, VERSION, NAMES
from trino_pages import COUNTER, check_pair, scan_metrics, trino

spec = importlib.util.spec_from_file_location('paired', SCRIPTS/'run-select.py')
shared = importlib.util.module_from_spec(spec)
spec.loader.exec_module(shared)
ASSETS = ROOT/'sql/select'


class AnalyticsTest(unittest.TestCase):
    def test_suites(self):
        counts = {}
        for q in suite(ASSETS):
            params = {k:k for k in LAYOUTS}
            params['wide_fields'] = ','.join('c'+str(i) for i in range(205))
            counts[q['id']] = len(list(cases(q, params, shared)))
        self.assertEqual(selection(None,'')['ids'],list(counts))
        for name,ids in SUITES.items():
            self.assertEqual(selection([name],'')['ids'],list(ids))
        self.assertEqual(len(SUITES['smoke']), 10)
        self.assertEqual(len(SUITES['core']), 25)
        self.assertEqual(sum(counts[q] for q in SUITES['core']),44)
        combined = selection(['core','page-index'],'')
        self.assertEqual(sum(counts[q] for q in combined['ids']),49)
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
        self.assertEqual(len({q['feature'] for q in queries}), 53)
        params = {k: k for k in LAYOUTS}
        params['wide_fields'] = ','.join('c'+str(i) for i in range(205)) + ',digest(e,a)'
        rendered = {(q['id'], layout, case): values for q in queries
                    for layout, case, sql, values in cases(q, params, shared)}
        self.assertEqual(len(rendered), 90)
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

    def test_reject_invalid_selection(self):
        runner = Queries()
        runner.assets = ASSETS
        for ids in ('Q00', 'Q40,Q40', 'Q54', 'Q35,'):
            runner.args = SimpleNamespace(query_ids=ids)
            with self.assertRaises(ValueError):
                runner.selected()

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

    def test_snapshot_or_contract_drift(self):
        app = Tables()
        app.map = 'source'
        app.c = None
        app.spark = SimpleNamespace(_jsparkSession=None, table=lambda t: SimpleNamespace(
            schema=SimpleNamespace(json=lambda: '{}')))
        app.lib = SimpleNamespace(dataset=SimpleNamespace(Generator=SimpleNamespace(
            inputFingerprint=lambda c: 'abc', verifyExistingInput=lambda *args: None)))
        app.current = lambda table: 5
        tables = {k: dict(table='bench.events.'+n, snapshot=5, schema={}) for k,n in NAMES.items()}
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

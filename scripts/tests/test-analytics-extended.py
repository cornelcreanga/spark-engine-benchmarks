#!/usr/bin/env python3
"""Offline query selection, calibration, equivalence and boundary checks."""
from contextlib import closing
from datetime import datetime, timedelta
import importlib.util
import json
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace
import unittest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT/'scripts/benchmarks'
sys.path.insert(0,str(SCRIPTS))
from analytics_extended import calibrate_bands, check_averages, check_latency, cohorts, filter_settings, lookups, traffic_panel
from analytics_extended import SKEW_JOIN_FIELDS
from analytics_extended_reference import numbered, ranks, skew_join_rows
from analytics_queries import Queries, cases, restrict_layout, suite
from analytics_scaled import ScaleReference, reference_case
from analytics_suites import EXTRA, selection

spec = importlib.util.spec_from_file_location('paired', SCRIPTS/'run-select.py')
shared = importlib.util.module_from_spec(spec)
spec.loader.exec_module(shared)
ASSETS = ROOT/'sql/select'
QUERIES = {q['id']:q for q in suite(ASSETS,EXTRA)}


def sample(*values):
    return dict(fingerprint=['1'],samples=[json.dumps(values)])


class ExtendedTest(unittest.TestCase):
    def test_isolated_queries_skip_unrelated_scans(self):
        app = Queries()
        app.choice = selection([], 'Q64')
        app.args = SimpleNamespace(phase='queries')
        app.views = dict(map='sorted',inventory='fleet',enrichment='scores')
        app.scalar_fields = lambda:'eventid,eventtype'
        app.shared = shared
        app.save = lambda name,content: self.assertEqual(name,'parameters.json')
        params = app.calibration([QUERIES['Q64']],{})
        self.assertIn('eventid,eventtype,ocsf_typed_map_digest',params['wide_fields'])

    def test_tied_cutoff_and_exact_session_boundary(self):
        rank = ranks([*range(11,2,-1),2,2,1,None])
        self.assertEqual((rank[2],rank[1],rank[None]),(10,12,13))
        def event(i,ms):
            return SimpleNamespace(cid='c',sid='s',eventid=i,
                                   eventtime=datetime(2026,1,1)+timedelta(milliseconds=ms))
        result = numbered([event(4,60001),event(2,0),event(3,30000),event(1,0)])
        self.assertEqual([r[2:] for r in result],[(1,1),(2,1),(3,1),(4,2)])

    def test_two_calibration_scans_for_all_band_sizes(self):
        queries = []
        def sql(statement):
            queries.append(statement)
            if len(queries)==1:
                quantiles = statement.split('array(')[1].split(')')[0].split(',')
                return SimpleNamespace(first=lambda:[list(range(len(quantiles)))])
            return SimpleNamespace(first=lambda:[0]+[1]*4+[0]+[2]*9+[0]+[3]*19)
        panels = calibrate_bands(SimpleNamespace(sql=sql),'events')
        self.assertEqual(len(queries),2)
        self.assertEqual(queries[1].count('count_if('),35)
        self.assertEqual([p['evidence']['counts'][-1] for p in panels],[1,2,3])

    def test_selection(self):
        self.assertEqual(len(suite(ASSETS)),63)
        self.assertEqual(len(selection([], '')['ids']),63)
        self.assertEqual(selection(['ds-patterns','extended','skew-join'],'')['ids'],list(EXTRA))
        self.assertEqual(selection([],'Q82,Q02,Q64')['ids'],['Q02','Q64','Q82'])
        self.assertEqual(restrict_layout(QUERIES.values(),selection(['extended'],''),'nested')['ids'],['Q77'])
        with self.assertRaises(ValueError):
            selection([],'Q89')

    def test_skew_join(self):
        self.assertEqual(selection(['skew-join'],'')['ids'],['Q88'])
        self.assertEqual(selection([],'Q88')['ids'],['Q88'])
        query = QUERIES['Q88']
        # Cover all 256 prefix bytes, including both sides of the '33' boundary.
        events = []
        for n in range(256):
            row = {key:f'{key}-{n}' for key in SKEW_JOIN_FIELDS}
            row.update(eventid=f'{n:02x}-id',eventtype='file_activity')
            if n % 3 == 0:
                row['actor__process__cpid'] = None
            events.append(SimpleNamespace(**row))
        fields = (*SKEW_JOIN_FIELDS,'eventtype')
        expected = skew_join_rows(events)
        self.assertEqual(sum(r[-1]=='unknown' for r in expected),51)
        with closing(sqlite3.connect(':memory:')) as db:
            db.execute(f"CREATE TABLE events ({','.join(fields)})")
            db.executemany(f"INSERT INTO events VALUES ({','.join('?' for _ in fields)})",
                           [tuple(getattr(e,f) for f in fields) for e in events])
            sql = {name:text.format(**values) for _,name,text,values in
                   cases(query,dict(map='events'),shared)}
            self.assertEqual(set(sql),{'uniform','skewed'})
            for case,text in sql.items():
                self.assertEqual(reference_case('Q88',case),('Q88','direct'))
                self.assertNotIn('/*+', text)
                self.assertCountEqual(db.execute(text).fetchall(),expected)
            self.assertEqual(sql['skewed'],sql['uniform'].replace('ON e.eventid =',
                "ON CASE WHEN substring(e.eventid, 1, 2) < '33' THEN 'unassigned' ELSE e.eventid END ="))
            app = SimpleNamespace(assets=ASSETS, shared=shared, choice=selection([],'Q88'))
            halves = dict(firstOnly=0,secondOnly=0,both=0,intersectAll=0,exceptAll=0)
            state = dict(tables=dict(map=dict(table='events',inputSnapshot=42)),
                         distribution=dict(rows=256,httpJoins=dict(both=0),halfHour=halves,
                                           correlation=dict(rapid=0)))
            ref = ScaleReference(app,state,dict(map='sorted',enrichment='scores',versions='versions'))
            control = ref.controls['Q88','direct']
            self.assertIn('FROM events VERSION AS OF 42',control)
            self.assertNotIn('JOIN',control)
            self.assertCountEqual(db.execute(control.replace(' VERSION AS OF 42','')).fetchall(),expected)
            self.assertEqual(ref.cardinality['Q88','direct'],len(expected))

    def test_optimizer_restored_on_failure(self):
        for qid,setting in [('Q66','dynamicPartitionPruning'),('Q67','runtime.bloomFilter')]:
            key = 'spark.sql.optimizer.'+setting+'.enabled'
            values = {key:'true'}
            session = SimpleNamespace(conf=SimpleNamespace(get=values.get,set=values.__setitem__))
            with self.assertRaises(ArithmeticError):
                with filter_settings(session,qid,'risk-20-off') as evidence:
                    self.assertEqual(values,{key:'false'})
                    self.assertEqual(evidence,values)
                    raise ArithmeticError()
            self.assertEqual(values[key],'true')

    def test_buckets(self):
        for n,expected in [(2,[1,2]),(50,[1,5,25,50])]:
            rows = [SimpleNamespace(bucket=i%n,cid=f'c{i}',sid=f'm{i}') for i in range(2*n)]
            panels = cohorts(rows,shared.literal)
            self.assertEqual([len(x['evidence']['buckets']) for x in panels],expected)
            self.assertEqual(panels[-1]['evidence']['customers'],2*n)
            self.assertEqual(panels[0]['machine_ids'],f"'m0','m{n}'")

    def test_lookup_sizes_and_hits(self):
        hits = [f'real-id-{i}' for i in range(100)]
        panels = list(lookups(hits,shared.literal))
        self.assertEqual([(r['evidence']['listSize'],r['evidence']['hits']) for r in panels],
                         [(10000,10),(50000,10),(100000,10),(10000,100)])
        for p in panels:
            ids = set(p['event_ids'].split(','))
            self.assertEqual(len(ids),p['evidence']['listSize'])
            self.assertEqual(ids.intersection(map(shared.literal,hits)),set(p['hit_ids'].split(',')))

    def test_shared_controls(self):
        for qid,case,control in [('Q66','buckets-1-off','buckets-1-literal'),
                                 ('Q67','risk-95-off','risk-95-base'),('Q70','null-base','null-base'),
                                 ('Q71','inventory-reversed','inventory-base'),
                                 ('Q73','base','grouped'),('Q75','ids-10000-hits-10-semi','10-hits'),
                                 ('Q78','base','typed'),('Q80','base','narrow'),
                                 ('Q82','bands-5-duplicate','bands-5-conditional'),
                                 ('Q85','base','combined')]:
            self.assertEqual(reference_case(qid,case),(qid,control))

    def test_nullable_exclusion(self):
        with closing(sqlite3.connect(':memory:')) as db:
            db.execute('CREATE TABLE events(eventid INT,dst_endpoint__port INT)')
            db.execute('INSERT INTO events VALUES (1,1),(2,2),(3,NULL),(4,1)')
            for build,expected in [('SELECT 2 AS k UNION ALL SELECT 2 UNION ALL SELECT NULL',[]),
                                   ('SELECT 2 AS k UNION ALL SELECT 2',[1,4]),
                                   ('SELECT 2 AS k WHERE false',[1,2,3,4])]:
                params = dict(map='events',exclusions=[dict(label='test',blocked=build)])
                for _,case,template,values in cases(QUERIES['Q70'],params,shared):
                    if case.endswith('anti'):  # SQLite has no LEFT ANTI JOIN.
                        continue
                    actual = sorted(r[0] for r in db.execute(template.format(**values)))
                    self.assertEqual(actual, expected if case.endswith('base') or 'false' in build else [1,3,4])

    def test_latency(self):
        hist = [(1,2),(3,2)]
        check_latency(hist,'base',sample(2,3))
        check_latency(hist,'approx',sample(1,3))
        with self.assertRaises(RuntimeError):
            check_latency(hist,'approx',sample(2,3))
        with self.assertRaises(RuntimeError):
            check_latency(hist,'base',sample(1,3))

    def test_conditional_bands(self):
        panel = traffic_panel([100,200,300,400],[1,2,3,4,5])
        with closing(sqlite3.connect(':memory:')) as db:
            db.execute('CREATE TABLE events(eventtype TEXT,traffic__bytes INT,traffic__bytes_in INT,traffic__bytes_out INT)')
            db.executemany("INSERT INTO events VALUES ('network_activity',?,?,?)",
                           [(a+b,a,b) for a,b in [(3,7),(5,94),(33,67),(40,159),(30,170),(100,300)]])
            db.execute("INSERT INTO events VALUES ('network_activity',NULL,NULL,NULL),('http_activity',10,5,5)")
            params = dict(map='events',traffic_bands=[panel])
            for _,case,template,values in cases(QUERIES['Q82'],params,shared):
                result = db.execute(template.format(**values)).fetchall()
                expected = (4,113,170,None,300)
                if case.endswith('duplicate'):
                    expected += (1,)
                self.assertEqual(result,[expected])
                self.assertEqual(check_averages(expected,sample(*result[0]),case.endswith('duplicate'))['bands'],5)
            with self.assertRaises(RuntimeError):
                check_averages(expected,sample(4,113,170,0,300,1))
        for n in (5,10,20):
            p = traffic_panel(list(range(n-1)),[1]*n)
            self.assertEqual(p['scalar_bands'].count('FROM traffic'),3*n)
            self.assertEqual(p['duplicate_bands'].count('FROM traffic'),3*n+1)


if __name__ == '__main__':
    unittest.main()

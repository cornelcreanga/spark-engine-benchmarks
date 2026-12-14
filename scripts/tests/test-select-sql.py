#!/usr/bin/env python3
"""Escaping and workload contracts; execution semantics are checked by the probe."""
import importlib.util
import json
from pathlib import Path
import unittest
import sqlite3
import re
import tempfile
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('select_runner', ROOT / 'scripts/benchmarks/run-select.py')
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


class SelectQueries(unittest.TestCase):
    def test_flat_ocsf_key_is_not_nested_variant_path(self):
        self.assertEqual(mod.variant_path('actor.process.name'), "$['actor.process.name']")
        self.assertIn("actor.process.name", mod.attr_expr('actor.process.name', True))
        self.assertNotIn('$.actor.process.name', mod.attr_expr('actor.process.name', True))

    def test_literal_escaping_preserves_regex_backslashes(self):
        self.assertEqual(mod.literal(r'\s+'), r"'\\s+'")
        self.assertEqual(mod.literal("a'b"), "'a\\'b'")

    def test_feature_suite_is_documented_and_has_no_duplicate_primary_features(self):
        queries = json.loads((ROOT / 'sql/select/queries.json').read_text())
        self.assertEqual(len(queries), 15)
        self.assertEqual([q["id"] for q in queries], [f"Q{i:02}" for i in range(1,16)])
        self.assertEqual(len({q['id'] for q in queries}), len(queries))
        self.assertEqual(len({q['feature'] for q in queries}), len(queries))
        for query in queries:
            self.assertTrue(query['description'].strip())
            self.assertTrue(query['featureDescription'].strip())
        by_id = {q['id']:q['sql'] for q in queries}
        self.assertIn('{shredded_expr}', by_id['Q06'])
        self.assertIn('{residual_expr}', by_id['Q06'])
        self.assertIn('count(*)', by_id['Q09'])
        self.assertNotIn('attributes', by_id['Q09'])
        self.assertIn('{attribute_payload}', by_id['Q10'])
        self.assertIn('WHERE {late_predicate}', by_id['Q09'])
        self.assertIn('WHERE {late_predicate}', by_id['Q10'])
        self.assertIn('{powershell_scope}', by_id['Q11'])

    def test_zero_match_probe_avoids_existing_and_file_prunable_keys(self):
        first,second,third = mod.ZERO_MATCH_PROBES
        bounds = [('70000000','90000000')]
        result = mod.select_zero_match_probe([(second,0),(first,0)],bounds)
        self.assertEqual(result['eventid'],first)
        self.assertEqual(result['candidateDataFiles'],1)
        self.assertEqual(result['expectedMatches'],0)
        with self.assertRaisesRegex(RuntimeError,'calibration failed'):
            mod.select_zero_match_probe([(first,1),(second,0)],bounds)
        self.assertEqual(mod.select_zero_match_probe([(first,0)],[(None,None)])['filesWithUnknownBounds'],1)

    def test_zero_match_payload_query_and_empty_fingerprint(self):
        query = next(q for q in json.loads((ROOT/'sql/select/queries.json').read_text()) if q['id']=='Q15')
        probe = mod.ZERO_MATCH_PROBES[0]
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE events(eventid TEXT,attributes TEXT)')
            db.executemany('INSERT INTO events VALUES(?,?)',[('10000000','large-map'),('f0000000','other-map')])
            text = mod.render_query_sql(query,dict(table='events',attribute_payload='attributes',zero_match_predicate='eventid='+mod.literal(probe)))
            self.assertEqual(db.execute(text).fetchall(),[])
            self.assertIn('SELECT eventid,attributes',text)
            self.assertNotIn('count(',text.lower())
        mod.check_late_filter_output(query['feature'],dict(fingerprint=['0','0','0'],samples=[]),{})
        for fingerprint in [['1','0','0'],['0','1','0']]:
            with self.assertRaisesRegex(RuntimeError,'Zero-match'):
                mod.check_late_filter_output(query['feature'],dict(fingerprint=fingerprint,samples=[]),{})

    def test_combined_lookups_preserve_independent_scopes_and_null_counts(self):
        sql = next(q['sql'] for q in json.loads((ROOT/'sql/select/queries.json').read_text()) if q['feature']=='attribute-lookup')
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE events(scope TEXT, primary_value TEXT, secondary_value TEXT)')
            db.executemany('INSERT INTO events VALUES(?,?,?)', [('a','x',None),('a','x','y'),('b','x','y'),('b',None,None)])
            text = sql.format(table='events',shredded_scope="scope='a'",shredded_expr='primary_value',shredded_value="'x'",
                              residual_scope="scope='b'",residual_expr='secondary_value',residual_value="'y'")
            self.assertEqual(db.execute(text).fetchone(), (2,1))
            self.assertEqual(db.execute(text.replace("'x'", "'absent'").replace("'y'", "'absent'")).fetchone(), (0,0))
        mod.check_attribute_counts(['[2,1]'],dict(expectedMatches=2),dict(expectedMatches=1))
        with self.assertRaises(RuntimeError):
            mod.check_attribute_counts(['[2,2]'],dict(expectedMatches=2),dict(expectedMatches=1))

    def test_late_filter_calibration_and_queries_share_rows_and_consume_payload(self):
        queries = {q['id']:q['sql'] for q in json.loads((ROOT/'sql/select/queries.json').read_text())}
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE events(eventid INTEGER,activity_id INTEGER,severity_id INTEGER,attributes TEXT)')
            rows=[(i,1,1,'large-map') for i in range(900)]+[(i,1,2,'other-map') for i in range(900,995)]+[(i,2,2,'kept-map') for i in range(995,1000)]
            db.executemany('INSERT INTO events VALUES(?,?,?,?)', rows)
            app=object.__new__(mod.Experiment);app.map='events'
            fields=[SimpleNamespace(name=name,dataType=SimpleNamespace(typeName=lambda:'long')) for name in ['activity_id','severity_id']]
            app.spark=SimpleNamespace(table=lambda _:SimpleNamespace(schema=SimpleNamespace(fields=fields)))
            app.stats=lambda _:dict(rows=1000)
            app.sql=lambda text:SimpleNamespace(first=lambda:db.execute(text).fetchone())
            selection=app.choose_late_filter()
            self.assertEqual(selection['expectedMatches'],5)
            self.assertEqual(selection['actualSelectivity'],0.005)
            params=dict(table='events',late_predicate=selection['predicate'],attribute_payload='attributes')
            self.assertEqual(db.execute(queries['Q09'].format(**params)).fetchone(),(5,))
            materialized=db.execute(queries['Q10'].format(**params)).fetchall()
            self.assertEqual(len(materialized),5)
            self.assertTrue(all(row[1]=='kept-map' for row in materialized))
        mod.check_late_filter_output('selective-filter-count',dict(samples=['[5]']),selection)
        mod.check_late_filter_output('late-payload-materialization',dict(fingerprint=['5','unused','unused']),selection)
        with self.assertRaises(RuntimeError):
            mod.check_late_filter_output('late-payload-materialization',dict(fingerprint=['4']),selection)

    def test_old_suite_references_are_rejected_before_timing(self):
        templates=json.loads((ROOT/'sql/select/queries.json').read_text())
        with tempfile.TemporaryDirectory() as temp:
            reference=Path(temp)
            old=[dict(query=f'Q{i:02}',table='map') for i in range(1,14)]
            (reference/'query-validation.json').write_text(json.dumps(old))
            with self.assertRaisesRegex(RuntimeError,'different query suite'):
                mod.validate_reference_suite(reference,templates,['map'])
            current=[dict(query=q['id'],table='map') for q in templates]
            (reference/'query-validation.json').write_text(json.dumps(current))
            for q in templates:(reference/(q['id']+'-map.sql')).write_text(q['sql'])
            (reference/'late-filter-selection.json').write_text('{}')
            (reference/'zero-match-selection.json').write_text('{}')
            (reference/'powershell-hunt-selection.json').write_text('{}')
            (reference/'query-suite.json').write_text(json.dumps(templates))
            mod.validate_reference_suite(reference,templates,['map'])
            (reference/'Q10-map.sql').unlink()
            with self.assertRaisesRegex(RuntimeError,'missing SQL'):
                mod.validate_reference_suite(reference,templates,['map'])

    def test_selected_reference_requires_real_selected_outputs_and_current_registry(self):
        templates=json.loads((ROOT/'sql/select/queries.json').read_text())
        with tempfile.TemporaryDirectory() as temp:
            reference=Path(temp)
            (reference/'query-suite.json').write_text(json.dumps(templates))
            (reference/'query-validation.json').write_text(json.dumps([dict(query='Q15',table='map',fingerprint=['0','0','0'])]))
            (reference/'Q15-map.sql').write_text('SELECT eventid,attributes FROM events WHERE eventid=\'absent\'')
            (reference/'zero-match-selection.json').write_text('{}')
            mod.validate_reference_suite(reference,templates,['map'],['Q15'])
            with self.assertRaisesRegex(RuntimeError,'different query suite'):
                mod.validate_reference_suite(reference,templates,['map'])
            with self.assertRaisesRegex(RuntimeError,'different query suite'):
                mod.validate_reference_suite(reference,templates,['map'],['Q10'])
            (reference/'query-suite.json').write_text(json.dumps(templates[:-1]))
            with self.assertRaisesRegex(RuntimeError,'different query suite definition'):
                mod.validate_reference_suite(reference,templates,['map'],['Q15'])

    def test_rendered_sql_contains_query_and_feature_descriptions(self):
        query=next(q for q in json.loads((ROOT/'sql/select/queries.json').read_text()) if q['feature']=='selective-filter-count')
        sql=mod.render_query_sql(query,dict(table='events',late_predicate='activity_id=1 AND severity_id=2'))
        self.assertIn('-- Q09: '+query['description'], sql)
        self.assertIn('-- Feature: '+query['featureDescription'], sql)
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE events(activity_id INTEGER,severity_id INTEGER)')
            db.execute('INSERT INTO events VALUES(1,2)')
            self.assertEqual(db.execute(sql).fetchone(),(1,))

    def test_powershell_hunt_filters_executable_and_launch_scope_and_is_rare(self):
        hunt=json.loads((ROOT/'sql/select/powershell-hunt.json').read_text())
        query=next(q for q in json.loads((ROOT/'sql/select/queries.json').read_text()) if q['feature']=='selective-powershell-regex')
        with sqlite3.connect(':memory:') as db:
            db.create_function('regexp',2,lambda pattern,text:bool(text and re.search(pattern,text)))
            db.execute('CREATE TABLE events(eventid INTEGER,eventtime TEXT,cid TEXT,sid TEXT,eventtype TEXT,activity_id INTEGER,process_name TEXT,command TEXT)')
            rows=[(i,'now','c','s','process_activity',1,'powershell.exe',hunt['negative']) for i in range(2000)]
            rows += [(2000+i,'now','c','s','process_activity',1,'powershell.exe',hunt['positive']) for i in range(2)]
            rows += [(3000,'now','c','s','process_activity',1,'bash',hunt['positive']),
                     (3001,'now','c','s','network_activity',1,'powershell.exe',hunt['positive']),
                     (3002,'now','c','s','process_activity',2,'powershell.exe',hunt['positive'])]
            db.executemany('INSERT INTO events VALUES(?,?,?,?,?,?,?,?)',rows)
            sql=query['sql'].format(table='events',process_name='process_name',command='command',
                powershell_scope=mod.powershell_scope('process_name'),powershell_command='command',powershell_hunt_regex="'"+hunt['pattern']+"'")
            result=db.execute(sql.replace(' RLIKE ',' REGEXP ')).fetchall()
            self.assertEqual({row[0] for row in result},{2000,2001})
        selection=dict(eligibleRows=2002,maxMatchFraction=hunt['maxMatchFraction'])
        mod.check_powershell_hunt(query['feature'],dict(fingerprint=['2']),selection)
        self.assertTrue(selection['positiveMatchesPresent'])
        with self.assertRaisesRegex(RuntimeError,'not rare'):
            mod.check_powershell_hunt(query['feature'],dict(fingerprint=['3']),selection)
        mod.check_powershell_hunt(query['feature'],dict(fingerprint=['0']),selection)
        self.assertFalse(selection['positiveMatchesPresent'])

    def test_changed_suite_definition_is_rejected_after_renumbering(self):
        templates=json.loads((ROOT/'sql/select/queries.json').read_text())
        with tempfile.TemporaryDirectory() as temp:
            reference=Path(temp)
            rows=[dict(query=q['id'],table='map') for q in templates]
            (reference/'query-validation.json').write_text(json.dumps(rows))
            for q in templates:(reference/(q['id']+'-map.sql')).write_text(q['sql'])
            changed=json.loads(json.dumps(templates));changed[0]['sql']='SELECT 42'
            (reference/'query-suite.json').write_text(json.dumps(changed))
            with self.assertRaisesRegex(RuntimeError,'different query suite definition'):
                mod.validate_reference_suite(reference,templates,['map'])


if __name__ == '__main__':
    unittest.main()

#!/usr/bin/env python3
"""Offline Trino dialect, reference, HTTP and deployment contracts."""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import struct
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


gke = module('trino_gke',ROOT/'scripts/benchmarks/gke-trino-select.py')
m = gke.trino
fixture = module('trino_fixture',Path(__file__).with_name('trino-fixtures.py'))


class Trino(unittest.TestCase):
    def test_translate_full_suite(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            fixture.reference(path)
            state, _, queries = m.load_reference(path)
            self.assertEqual(len(queries),15)
            text = {q['id']:q['sql'] for q in queries}
            self.assertIn('CROSS JOIN UNNEST(e.attributes)',text['Q13'])
            self.assertIn("INTERVAL '5' MINUTE",text['Q12'])
            self.assertIn('NULLS FIRST',text['Q02'])
            self.assertEqual(text['Q08'].count('regexp_like'),25)
            self.assertIn(m.literal(fixture.ATTRIBUTES['a.dot']),text['Q06'])
            for value in text.values():
                self.assertIn('FOR VERSION AS OF 123',value)
                self.assertNotIn(' RLIKE ',value)
                self.assertNotIn('to_json',value)
            sql = (path/'Q06-map.sql').read_text()
            (path/'Q06-map.sql').write_text(sql.replace('OF 123','OF 124'))
            with self.assertRaisesRegex(ValueError,'snapshot differs'):
                m.load_reference(path)

    def test_literal_and_identifier_contents_are_preserved(self):
        value = "VERSION AS OF 99 RLIKE ' \\ dot.key"
        sql = 'SELECT '+fixture.spark_literal(value)+',`a``b` FROM bench.events.t VERSION AS OF 123'
        self.assertEqual(m.translate(sql,123),
                         'SELECT '+m.literal(value)+' , "a`b" FROM bench . events . t FOR VERSION AS OF 123')

    def test_missing_reference_or_mismatched_registry_fails_offline(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp);fixture.reference(path)
            (path/'status.json').write_text('{"status":"failed"}')
            with self.assertRaisesRegex(ValueError,'did not succeed'):
                m.load_reference(path)
            (path/'status.json').write_text('{"status":"success"}')
            with self.assertRaisesRegex(ValueError,'Unknown/duplicate'):
                m.load_reference(path,['Q06','Q06'])
            (path/'query-validation.json').write_text('[]')
            with self.assertRaisesRegex(ValueError,'Missing reference fingerprint'):
                m.load_reference(path)

    def test_fingerprint_reconstructs_unsigned_128_sums(self):
        digest = hashlib.sha256(struct.pack('>i',1)+b'1'+struct.pack('>i',-1)).digest()
        words = [int.from_bytes(digest[i:i+8],'big') for i in range(0,32,8)]
        actual = m.fingerprint([1,*map(str,words)])
        self.assertEqual(actual,['1',str(int.from_bytes(digest[:16],'big')),str(int.from_bytes(digest[16:],'big'))])
        self.assertEqual(m.fingerprint([0,0,0,0,0]),['0','0','0'])
        with self.assertRaisesRegex(ValueError,'Unsupported fingerprint type'):
            m.fingerprint_sql('SELECT x',['map(varchar,varchar)'])

    def test_http_failure_is_not_a_valid_measurement(self):
        client = m.Client('http://127.0.0.1:8080')
        replies = [{'id':'query','nextUri':'http://pod:8080/v1/statement/executing/x/1'},
                   {'id':'query','error':{'message':'test query failure'}},None]
        with patch.object(client,'request',side_effect=replies) as request:
            with self.assertRaisesRegex(RuntimeError,'test query failure'):
                client.execute('SELECT 1')
            self.assertEqual(request.call_args[0],('DELETE','/v1/statement/executing/x/1'))
        with self.assertRaises(ValueError):
            m.Client('http://user:password@example.org')

    def test_large_sql_description_stays_in_request_body(self):
        client = m.Client('http://127.0.0.1:8080')
        sql = "SELECT 1 WHERE 'x' IN (" + ','.join(f"'domain{i}'" for i in range(10000)) + ')'
        with patch.object(client, 'execute', return_value={'rows':[['n','','','','bigint']]}) as execute:
            self.assertEqual(client.describe(sql), ['bigint'])
            execute.assert_called_once_with('DESCRIBE OUTPUT ('+sql+')')

    def test_plan_is_offline_and_cache_policy_is_enforced(self):
        with tempfile.TemporaryDirectory() as temp:
            temp = Path(temp);fixture.reference(temp/'ref')
            connection = temp/'connection.json'
            connection.write_text(json.dumps({'context':'example-context','bucket':'example-bucket','project':'example-project','machine_type':'c4n-highmem-16-lssd'}))
            args = argparse.Namespace(connection=connection,reference=temp/'ref',output=temp/'plan',query_ids=None,
                                      expected_nodes=2,expected_node_vcpus=16,task_concurrency=8,worker_threads=6,warmups=1,repetitions=2)
            with patch.object(gke.subprocess,'run',side_effect=AssertionError('No command allowed')):
                gke.make_plan(args)
            cluster = gke.Cluster(temp/'plan')
            self.assertEqual(cluster.plan['workers'],5)
            objects = json.loads((temp/'plan/kubernetes.json').read_text())['items']
            deployments = [o for o in objects if o['kind']=='Deployment']
            self.assertEqual(sum(o['spec']['replicas'] for o in deployments),6)
            for obj in deployments:
                container = obj['spec']['template']['spec']['containers'][0]
                self.assertEqual(container['resources']['limits']['cpu'],'5')
            for cfg in cluster.plan['configs'].values():
                self.assertIn('fs.cache.enabled=false',cfg['data']['bench.properties'])
                self.assertIn('iceberg.metadata-cache.enabled=false',cfg['data']['bench.properties'])
                self.assertIn('iceberg.parquet-footer-cache.type=none',cfg['data']['bench.properties'])
                self.assertNotIn('fs.memory-cache.ttl',cfg['data']['bench.properties'])
            cluster.plan['configs']['worker']['data']['bench.properties'] = cluster.plan['configs']['worker']['data']['bench.properties'].replace('fs.cache.enabled=false','fs.cache.enabled=true')
            (temp/'plan/plan.json').write_text(json.dumps(cluster.plan))
            with self.assertRaisesRegex(RuntimeError,'cache/read-only policy'):
                gke.Cluster(temp/'plan')

    def test_hardware_preflight_rejects_larger_nodes(self):
        cluster = object.__new__(gke.Cluster)
        cluster.plan = {'expectedNodes':2,'expectedNodeVcpus':16,'expectedMachineType':None}
        cluster.json = lambda *a:{'items':[{'status':{'capacity':{'cpu':'32'}}}]*2}
        with self.assertRaisesRegex(RuntimeError,'vCPU count differs'):
            cluster.preflight()

    def test_result_mismatch_records_failure_with_counters(self):
        class FakeClient:
            def execute(self, sql):
                rows = []
                if 'system.runtime.nodes' in sql:
                    rows = [['484',True]]+[['484',False]]*5
                elif '$refs' in sql:
                    rows = [[123]]
                elif sql.startswith('SELECT count(*),'):
                    rows = [[1,0,0,0,0]]
                return dict(id='example_query',rows=rows,wallSeconds=1.0,stats={'physicalInputBytes':123456789})
            def describe(self, sql):
                return ['bigint']
            def request(self, *args):
                return {'queryStats':{'totalCpuTime':'1ms','physicalInputDataSize':'100B'}}
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp);fixture.reference(path/'ref')
            with self.assertRaisesRegex(RuntimeError,'differs from Spark for Q06'):
                m.run_suite(FakeClient(),path/'ref',path/'results',['Q06'],0,1,5,'484')
            status = json.loads((path/'results/status.json').read_text())
            record = json.loads((path/'results/executions.jsonl').read_text())
            self.assertEqual(status['status'],'failed')
            self.assertFalse(record['matchesSpark'])
            self.assertEqual(record['queryStats']['physicalInputDataSize'],'100B')
            self.assertEqual(record['statementStats']['physicalInputBytes'],123456789)


if __name__ == '__main__':
    unittest.main()

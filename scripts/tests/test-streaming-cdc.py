#!/usr/bin/env python3
"""Offline CDC ordering, independent state/hash and safe local launcher contracts."""
import copy
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
from pathlib import Path
import struct
import sys
import tempfile
import unittest
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name,path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


model = load('cdc_model_test',ROOT/'scripts/benchmarks/cdc_model.py')
launcher = load('cdc_launcher',ROOT/'scripts/benchmarks/local-cdc.py')
sys.path.insert(0,str(ROOT/'scripts/benchmarks'))
runtime = load('cdc_runtime',ROOT/'scripts/benchmarks/run-streaming-cdc.py')


class CDC(unittest.TestCase):
    def test_java_compatible_length_prefixed_values(self):
        row = dict(a='é',b=None,c=True,d=datetime(2026,1,1,12,0,0,1200,tzinfo=timezone.utc),
                   e={'dot.key':'a"b','null.key':None})
        values = ['é',None,'true','2026-01-01 12:00:00.0012','{"dot.key":"a\\"b","null.key":null}']
        digest = hashlib.sha256()
        for value in values:
            data = value.encode() if value is not None else None
            digest.update(struct.pack('>i',len(data) if data is not None else -1))
            if data is not None:
                digest.update(data)
        data = digest.digest()
        self.assertEqual(model.row_hash(row,list(row)),(int.from_bytes(data[:16],'big'),int.from_bytes(data[16:],'big')))

    def test_reducer_rejects_conflicting_equal_versions(self):
        item = dict(op='U',eventid='key',source_version=2,after={'a':1})
        old = dict(item,source_version=1,after={'a':0})
        self.assertEqual(model.reduce_envelopes([item,old,copy.deepcopy(item)]),[item])
        with self.assertRaisesRegex(ValueError,'Conflicting'):
            model.reduce_envelopes([item,dict(item,after={'a':2})])

    def test_oracle_delta_handles_updates_deletes_and_reinsert(self):
        timestamp = datetime(2026,1,1)
        columns = ['eventid','attributes','cdc_version','cdc_updated_at']
        old = dict(eventid='a',attributes={'keep':'yes'},cdc_version=0,cdc_updated_at=timestamp)
        h = model.row_hash(old,columns)
        oracle = model.Reference(columns,['1',str(h[0]),str(h[1])],[old])
        update = dict(op='U',eventid='a',source_version=1,source_committed_at=timestamp,
                      after={'eventid':'a','attributes':{'keep':'yes','new':'value'}})
        oracle.apply([update,copy.deepcopy(update)])
        row = dict(update['after'],cdc_version=1,cdc_updated_at=timestamp)
        h = model.row_hash(row,columns)
        self.assertEqual(oracle.fingerprint(),['1',str(h[0]),str(h[1])])
        oracle.apply([dict(update,op='D',source_version=2,after=None)])
        self.assertEqual(oracle.fingerprint(),['0','0','0'])
        oracle.apply([dict(update,op='I',source_version=3)])
        self.assertEqual(oracle.total[0],1)
        oracle.apply([update])
        self.assertEqual(oracle.rows['a']['cdc_version'],3)

    def args(self):
        return SimpleNamespace(output=ROOT/'build/example-cdc',phase='all',cores=5,heap_gib=8,container_gib=12,
            baseline_bytes=1024**3,batches=4,changes=500,key_pool=1000,trigger_seconds=60,fail_batch=1,
            timeout_seconds=1800,container_name='example-cdc')

    def test_local_command_enforces_resource_and_context_boundaries(self):
        args = self.args();launcher.validate_args(args)
        command = launcher.command(args,Path('unused'))
        self.assertIn('local[5]',command)
        self.assertEqual(command[command.index('--cpus')+1],'5')
        self.assertIn('12g',command)
        self.assertIn('driver',command)
        self.assertNotIn('--entrypoint',command)  # retain image UID/nss setup
        self.assertNotIn('kubectl',' '.join(command))
        self.assertNotIn('gcloud',' '.join(command))
        self.assertNotIn('config/local',' '.join(command))
        self.assertIn('spark.io.compression.codec=zstd',command)

    def test_invalid_schedule_or_output_is_rejected(self):
        for key,value in [('trigger_seconds',0),('fail_batch',4),('key_pool',10),
                          ('container_gib',8),('output',ROOT/'config/local/unsafe')]:
            args = self.args();setattr(args,key,value)
            with self.assertRaises(ValueError):
                launcher.validate_args(args)

    def test_invalid_key_or_version_does_not_change_oracle(self):
        oracle = model.Reference(['eventid'],['0','0','0'],[])
        timestamp = datetime(2026,1,1)
        for op,version,after in [('U',1,{'eventid':'a'}),('I',1,{'eventid':'other'}),('I',True,{'eventid':'a'})]:
            with self.assertRaises(ValueError):
                oracle.apply([dict(op=op,eventid='a',source_version=version,after=after,source_committed_at=timestamp)])
            self.assertEqual(oracle.fingerprint(),['0','0','0'])

    def test_external_restart_keeps_original_publication_schedule(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)/'origin.json'
            self.assertEqual(runtime.schedule_origin(path,100),100)
            self.assertEqual(runtime.schedule_origin(path,900),100)


if __name__ == '__main__':
    unittest.main()

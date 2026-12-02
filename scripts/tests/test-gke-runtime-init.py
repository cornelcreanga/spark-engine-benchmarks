#!/usr/bin/env python3
"""Offline runtime integrity and credential non-persistence checks."""
import contextlib
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[2]
spec=importlib.util.spec_from_file_location('runtime_init',ROOT/'scripts/benchmarks/gke-runtime-init.py')
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)


class Initialization(unittest.TestCase):
    def test_hashes_and_no_credential_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp=Path(tmp);m.ROOT=tmp/'runtime';m.ROOT.mkdir();m.CONFIG=tmp/'config.json'
            application=b'application';library=b'library';token='example-token-not-a-secret'
            config=dict(files={'config/base.properties':'catalog.name=bench\n'},application=dict(uri='gs://example-bucket/app.jar',
                sha256=hashlib.sha256(application).hexdigest()),artifacts=[dict(filename='engine.jar',uri='https://example.invalid/engine.jar',sha256=hashlib.sha256(library).hexdigest())])
            m.CONFIG.write_text(json.dumps(config))
            def download(url,target,headers=None):
                target.parent.mkdir(parents=True,exist_ok=True)
                if 'storage.googleapis.com' in url:
                    self.assertEqual(headers,{'Authorization':'Bearer '+token});target.write_bytes(application)
                else:target.write_bytes(library)
            log=io.StringIO()
            with patch.object(m,'download',side_effect=download),patch.object(m.urllib.request,'urlopen',return_value=io.BytesIO(json.dumps({'access_token':token}).encode())),contextlib.redirect_stdout(log):m.main()
            self.assertNotIn(token,log.getvalue())
            self.assertEqual((m.ROOT/'jars/engine.jar').read_bytes(),library)
            self.assertEqual({str(p.relative_to(m.ROOT)) for p in m.ROOT.rglob('*') if p.is_file()},
                             {'config/base.properties','spark-bench-jobs.jar','jars/engine.jar'})

    def test_escape_rejected_before_credentials(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp=Path(tmp);m.ROOT=tmp/'runtime';m.ROOT.mkdir();m.CONFIG=tmp/'config.json'
            m.CONFIG.write_text(json.dumps({'files':{'../escape':'bad'}}))
            with patch.object(m.urllib.request,'urlopen') as request:
                with self.assertRaisesRegex(ValueError,'Unsafe asset'):m.main()
                request.assert_not_called()
            self.assertFalse((tmp/'escape').exists())


if __name__=='__main__':unittest.main()

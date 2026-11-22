#!/usr/bin/env python3
"""Offline safety checks for resuming instrumented schedules."""
import contextlib
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
spec=importlib.util.spec_from_file_location('comparison_runner',Path(__file__).resolve().parents[2] / "scripts/benchmarks/run-instrumented-comparison.py")
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
class ResumeTest(unittest.TestCase):
 def setup_state(self,root,restored=True):
  job=root/'job';job.mkdir();(job/'verification.json').write_text(json.dumps(dict(baselineRestored=restored)));(job/'status.json').write_text('{"status": {}}')
  state=dict(started='original',config='bench.properties',engines=['oss.properties','comet.properties'],cases=[dict(profile='oss.properties',exitCode=0,benchmarkJobs=[str(job)])],s3RequestMetrics=None)
  (root/'status.json').write_text(json.dumps(state));return state
 def args(self,root):return ['runner','--config','bench.properties','--engine','oss.properties','--engine','comet.properties','--context','offline','--region','eu-central-1','--output',str(root),'--resume']
 def test_continues_after_saved_case_without_regeneration(self):
  with tempfile.TemporaryDirectory() as t:
   root=Path(t);old=self.setup_state(root)
   with patch.object(sys,'argv',self.args(root)),patch.object(m.subprocess,'run') as run,contextlib.redirect_stdout(io.StringIO()):
    run.return_value.returncode=0;m.main()
   self.assertEqual(run.call_count,1)
   self.assertEqual(run.call_args.args[0],['scripts/bench','run','bench.properties','comet.properties'])
   saved=json.loads((root/'status.json').read_text());self.assertEqual(saved['started'],'original');self.assertEqual({k:saved['cases'][0][k] for k in old['cases'][0]},old['cases'][0]);self.assertEqual(len(saved['cases']),2)
 def test_refuses_unconfirmed_restore(self):
  with tempfile.TemporaryDirectory() as t:
   root=Path(t);self.setup_state(root,False)
   with patch.object(sys,'argv',self.args(root)),patch.object(m.subprocess,'run') as run,contextlib.redirect_stderr(io.StringIO()):
    with self.assertRaises(SystemExit) as e:m.main()
   self.assertEqual(e.exception.code,2);run.assert_not_called()
 def test_refuses_changed_schedule(self):
  with tempfile.TemporaryDirectory() as t:
   root=Path(t);self.setup_state(root);args=self.args(root);args[args.index('comet.properties')]='different.properties'
   with patch.object(sys,'argv',args),patch.object(m.subprocess,'run') as run,contextlib.redirect_stderr(io.StringIO()):
    with self.assertRaises(SystemExit) as e:m.main()
   self.assertEqual(e.exception.code,2);run.assert_not_called()
if __name__=='__main__':unittest.main()

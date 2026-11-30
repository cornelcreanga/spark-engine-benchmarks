#!/usr/bin/env python3
"""Direct-submit rendering must preserve the requested budgets without live calls."""
import importlib.machinery
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
loader = importlib.machinery.SourceFileLoader('minikube_prototype', str(ROOT / 'scripts/infra/minikube-prototype'))
spec = importlib.util.spec_from_loader(loader.name, loader)
mod = importlib.util.module_from_spec(spec)
loader.exec_module(mod)


class Submission(unittest.TestCase):
    def test_driver_and_executor_budgets_and_shared_storage(self):
        objects = []
        with tempfile.TemporaryDirectory() as temp:
            state = Path(temp)
            (state / 'image.json').write_text('{"image":"local/prototype:immutable"}')
            def fake_kubectl(*args, **kwargs):
                return subprocess.CompletedProcess(args, 0, stdout=b'{"items":[]}')
            with patch.object(mod,'STATE',state), patch.object(mod,'kubectl',fake_kubectl), patch.object(mod,'apply',objects.append):
                mod.submit(SimpleNamespace(phase='all', target_bytes=None))
        pod = next(o for o in objects if o['kind']=='Pod')
        driver = pod['spec']['containers'][0]
        self.assertEqual(driver['resources']['limits'], {'cpu':'2','memory':'5Gi'})
        self.assertEqual(driver['image'],'local/prototype:immutable')
        argv = driver['command']
        configs = dict(argv[i+1].split('=',1) for i,x in enumerate(argv[:-1]) if x=='--conf')
        self.assertEqual(argv[argv.index('--executor-memory')+1], '15g')
        self.assertEqual(argv[argv.index('--executor-cores')+1], '5')
        self.assertEqual(configs['spark.executor.instances'],'1')
        self.assertEqual(configs['spark.executor.memoryOverhead'],'3g')
        self.assertEqual(configs['spark.kubernetes.executor.limit.cores'],'5')
        self.assertEqual(configs['spark.sql.iceberg.vectorization.enabled'],'false')
        self.assertEqual(configs['spark.kubernetes.executor.volumes.hostPath.data.mount.path'],'/data')

    def test_comet_uses_same_cpu_and_container_budget(self):
        objects = []
        with tempfile.TemporaryDirectory() as temp:
            state = Path(temp)
            (state / 'image-comet.json').write_text('{"image":"local/comet:immutable"}')
            def fake(*args, **kwargs):
                return subprocess.CompletedProcess(args,0,stdout=b'{"items":[]}')
            with patch.object(mod,'STATE',state), patch.object(mod,'kubectl',fake), patch.object(mod,'apply',objects.append):
                mod.submit(SimpleNamespace(phase='queries',target_bytes=None,engine='comet',reference_run='/data/results/reference'))
        driver=next(o for o in objects if o['kind']=='Pod')['spec']['containers'][0]
        args=driver['command']; conf=dict(args[i+1].split('=',1) for i,v in enumerate(args[:-1]) if v=='--conf')
        self.assertEqual(args[args.index('--executor-cores')+1],'5')
        heap=int(args[args.index('--executor-memory')+1][:-1])
        self.assertEqual(heap+int(conf['spark.executor.memoryOverhead'][:-1])+int(conf['spark.memory.offHeap.size'][:-1]),18)
        self.assertEqual(conf['spark.plugins'],'org.apache.spark.CometPlugin')
        self.assertEqual(args[args.index('--reference-run')+1],'/data/results/reference')
        self.assertEqual(driver['resources']['limits'],{'cpu':'2','memory':'5Gi'})

    def test_overlapping_driver_is_rejected(self):
        data = {'items':[{'metadata':{'name':'select-active'},'status':{'phase':'Running'}}]}
        def fake(*args, **kwargs):
            return subprocess.CompletedProcess(args,0,stdout=json.dumps(data).encode())
        with patch.object(mod,'kubectl',fake):
            with self.assertRaisesRegex(RuntimeError,'existing prototype driver'):
                mod.submit(SimpleNamespace(phase='all',target_bytes=None))


if __name__ == '__main__':
    unittest.main()

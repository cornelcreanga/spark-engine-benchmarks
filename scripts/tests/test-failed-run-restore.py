#!/usr/bin/env python3
"""Exercise failed-job restoration reporting with a fake Kubernetes CLI."""
import json,os,subprocess,tempfile,unittest
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
FAKE=r'''#!/usr/bin/env python3
import json,os,sys
from pathlib import Path
a=sys.argv[1:];root=Path(os.environ['FAKE_KUBE_ROOT'])
with (root/'calls.jsonl').open('a') as f:f.write(json.dumps(a)+'\n')
if 'apply' in a:
 p=Path(a[a.index('-f')+1]);d=json.load(open(p))
 if d['kind']=='SparkApplication':(root/(d['metadata']['name']+'.json')).write_text(json.dumps(d))
elif 'get' in a and 'sparkapplication' in a:
 name=a[a.index('sparkapplication')+1];state='FAILED' if name.startswith('sb-oss-r') else 'COMPLETED'
 if any('jsonpath' in x for x in a):print(state,end='')
 else:print(json.dumps(dict(metadata=dict(name=name),status=dict(applicationState=dict(state=state),driverInfo=dict(podName=name+'-driver')))))
elif 'get' in a and 'pods' in a:print('{"items":[]}')
elif 'delete' in a and 'sparkapplication' in a and os.environ.get('FAIL_STOP')=='true':sys.exit(1)
elif 'logs' in a:print('offline fake driver')
'''
class RestoreTest(unittest.TestCase):
 def run_case(self,fail_stop):
  with tempfile.TemporaryDirectory() as t:
   out=Path(t);bin=out/'bin';bin.mkdir();fake=bin/'kubectl';fake.write_text(FAKE);fake.chmod(0o755)
   config=out/'bench.properties';config.write_text('config.parent='+str(ROOT/'config/deployments/kubernetes/s3-compatible.properties')+'\nresults.directory='+str(out/'results')+'\nvalidation.enabled=false\nvalidation.trino.enabled=false\nmonitoring.enabled=false\nbenchmark.repetitions=1\nspark.timeoutSeconds=5\n')
   env=os.environ.copy();env.update(PATH=str(bin)+os.pathsep+env['PATH'],FAKE_KUBE_ROOT=str(out),FAIL_STOP=str(fail_stop).lower())
   r=subprocess.run([str(ROOT/'runner/build/install/runner/bin/runner'),'run',str(config),'config/engines/oss.properties'],cwd=ROOT,env=env,capture_output=True,text=True,timeout=30)
   self.assertNotEqual(r.returncode,0)
   files=list((out/'results').glob('*/sb-oss-r*/verification.json'));self.assertEqual(len(files),1,r.stdout+r.stderr)
   v=json.loads(files[0].read_text());self.assertEqual(v['status'],'failed');self.assertEqual(v['baselineRestored'],not fail_stop);self.assertFalse(v['validationEnabled'])
   restores=list(out.glob('sb-restore-*.json'));self.assertEqual(bool(restores),not fail_stop)
 def test_reports_successful_restore_after_failed_benchmark(self):self.run_case(False)
 def test_does_not_claim_restore_when_failed_driver_stop_is_unconfirmed(self):self.run_case(True)
if __name__=='__main__':unittest.main()

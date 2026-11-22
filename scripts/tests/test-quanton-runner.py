#!/usr/bin/env python3
"""Run the Java adapter against fake AWS/Kubernetes commands; never contact a real account."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]
os.chdir(ROOT)
libraries = sorted((ROOT / "runner/build/install/runner/lib").glob("*.jar"))
assert libraries, "Build :runner:installDist first"

FAKE = r'''#!/usr/bin/env python3
import sys, os, json
from pathlib import Path
p=Path(os.environ['FAKE_STATE'])
s=json.loads(p.read_text()) if p.exists() else {'apps':{},'parents':{},'actions':[],'commands':[],'uploads':[]}
args=sys.argv[1:]; mode=os.environ.get('FAKE_MODE','success'); kind=Path(sys.argv[0]).name
s['commands'].append([kind,*args]);out='';code=0
if kind=='aws':
 if 'cp' not in args:raise RuntimeError('Unexpected AWS command')
 s['uploads'].append(args[args.index('cp')+2])
 if mode=='upload-fail':code=1
elif kind=='docker':
 code=99
elif 'apply' in args:
 v=json.loads(Path(args[args.index('-f')+1]).read_text())
 if v['kind'] in ('SparkApplication','QuantonSparkApplication'):
  name=v['metadata']['name'];spec=v['spec'];quanton=v['kind']=='QuantonSparkApplication'
  if quanton:spec=spec['sparkApplicationSpec']
  action=spec['arguments'][0];s['actions'].append(action)
  if quanton:
   child=name+'-actual';s['parents'][name]=child
   if mode!='parent-fail':s['apps'][child]=action
   s.setdefault('quantonSpecs',[]).append(spec)
   if mode=='apply-fail':code=1
  else:s['apps'][name]=action
elif 'get' in args and 'quantonsparkapplication' in args:
 name=args[args.index('quantonsparkapplication')+1];child=s['parents'].get(name,'')
 if mode=='parent-fail':child=''
 if any('jsonpath' in a for a in args):
  out=child if not any('.status.phase' in a for a in args) else ('Failed|' if mode=='parent-fail' else 'Running|'+child)
 else:out=json.dumps({'status':{'phase':'Running','sparkApplicationName':child}})
elif 'get' in args and 'sparkapplication' in args:
 name=args[args.index('sparkapplication')+1]
 if name not in s['apps']:code=1
 elif any('jsonpath' in a for a in args):out='FAILED' if mode in ('child-fail','parent-delete-fail') and s['apps'][name]=='compact' else 'COMPLETED'
 else:out=json.dumps({'spec':{'image':'vendor.example/quanton:actual'}})
elif 'get' in args and 'pods' in args:out='{"items":[]}'
elif 'logs' in args:
 name=args[args.index('logs')+1].removesuffix('-driver');action=s['apps'].get(name)
 if action is None:code=1
 elif action=='validate':out='BENCH_VALIDATION {"status":"success"}\n'
 else:out='BENCH_RESULT {"engine":"fake","status":"success","durationSeconds":1.0}\n'
elif 'delete' in args and 'quantonsparkapplication' in args:
 if mode=='parent-delete-fail':code=1
elif 'delete' in args and 'sparkapplication' in args:pass
elif 'wait' in args:pass
else:raise RuntimeError('Unexpected command '+repr(args))
p.write_text(json.dumps(s));print(out);sys.exit(code)
'''

with tempfile.TemporaryDirectory(prefix="quanton-runner-test-") as tmp:
    tmp = Path(tmp)
    for name in ("kubectl", "aws", "docker"):
        tool = tmp / name
        tool.write_text(FAKE)
        tool.chmod(0o755)
    jar = tmp / "jobs.jar"
    jar.write_bytes(b"unit-test-application")
    config = tmp / "config.properties"
    config.write_text(
        f"config.parent={ROOT / 'config/deployments/kubernetes/eks.properties'}\n"
        f"config.includes={ROOT / 'config/workloads/ocsf-64m-sort.properties'}\n"
        "catalog.warehouse=s3://test-bucket/warehouse\nvalidation.enabled=false\n"
        "benchmark.repetitions=2\n"
        f"quanton.jarPath={jar}\nresults.directory={tmp / 'results'}\n")
    statefile = tmp / "state.json"
    env = dict(os.environ, PATH=str(tmp) + os.pathsep + os.environ["PATH"], FAKE_STATE=str(statefile))
    command = ["java", "-cp", os.pathsep.join(map(str, libraries)), "dev.sparkbench.runner.Main", "run", str(config), "config/engines/quanton.properties"]
    for mode in ("success", "parent-fail", "child-fail", "parent-delete-fail", "apply-fail", "upload-fail"):
        statefile.unlink(missing_ok=True)
        result = subprocess.run(command, env=dict(env, FAKE_MODE=mode), text=True, capture_output=True, timeout=30)
        state = json.loads(statefile.read_text())
        assert len(state["uploads"]) == 1, (mode, state)
        assert state["uploads"][0].startswith("s3://test-bucket/warehouse/.sparkbench/jobs/spark-bench-jobs-")
        assert not any(c[0] == "docker" for c in state["commands"])
        if mode == "success":
            assert result.returncode == 0, result.stdout + result.stderr
            assert state["actions"] == ["reset", "compact", "reset"] * 2
            assert all(s["image"].startswith("dist.onehouse.ai/") and s["mainApplicationFile"].startswith("s3a://") for s in state["quantonSpecs"])
            statuses = list((tmp / "results").rglob("quanton-status.json"))
            assert len(statuses) == 2
            childstatuses = [json.loads(p.with_name("status.json").read_text()) for p in statuses]
            assert all(s["spec"]["image"] == "vendor.example/quanton:actual" for s in childstatuses)
        else:
            assert result.returncode != 0, mode
            if mode == "upload-fail":
                assert state["actions"] == ["reset", "reset"], state
                assert not state["parents"]
                continue
            deletes = [c for c in state["commands"] if "delete" in c and "--cascade=foreground" in c]
            assert len(deletes) == 2, (mode, deletes)
            assert "quantonsparkapplication" in deletes[0] and "sparkapplication" in deletes[1]
            if mode in ("child-fail", "parent-delete-fail", "apply-fail"):
                assert deletes[1][deletes[1].index("sparkapplication")+1].endswith("-actual")
            if mode == "parent-delete-fail":
                assert state["actions"] == ["reset", "compact"], state
                assert "refusing concurrent snapshot restoration" in result.stderr
            else:
                assert state["actions"] == ["reset", "compact", "reset"], state
    print("Quanton runner tests passed: staging once, child identity, success, submission/child/apply failures, blocked restoration and upload failure.")

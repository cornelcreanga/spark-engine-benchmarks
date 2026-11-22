#!/usr/bin/env python3
"""Install benchmark node diagnostics and keep metrics-server at 15-second resolution."""
import argparse
import json
from pathlib import Path
import subprocess

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--context',required=True)
a=p.parse_args()
k=['kubectl','--context',a.context]
subprocess.run(k+['apply','-f',str(Path(__file__).resolve().parents[2]/'infrastructure/eks/node-exporter.yaml')],check=True)
subprocess.run(k+['apply','-f',str(Path(__file__).resolve().parents[2]/'infrastructure/eks/nvme-metrics.yaml')],check=True)
d=json.loads(subprocess.check_output(k+['-n','kube-system','get','deployment','metrics-server','-o','json'],text=True))
for index,c in enumerate(d['spec']['template']['spec']['containers']):
    if c['name']=='metrics-server':
        args=[v for v in c.get('args',[]) if not v.startswith('--metric-resolution=')]+['--metric-resolution=15s']
        if args != c.get('args',[]):
            patch=[dict(op='add',path=f'/spec/template/spec/containers/{index}/args',value=args)]
            subprocess.run(k+['-n','kube-system','patch','deployment','metrics-server','--type=json','-p',json.dumps(patch)],check=True)
subprocess.run(k+['-n','kube-system','rollout','status','deployment/metrics-server','--timeout=120s'],check=True)
subprocess.run(k+['-n','spark-bench','rollout','status','daemonset/benchmark-node-exporter','--timeout=120s'],check=True)

subprocess.run(k+['-n','spark-bench','rollout','status','daemonset/benchmark-nvme-metrics','--timeout=120s'],check=True)

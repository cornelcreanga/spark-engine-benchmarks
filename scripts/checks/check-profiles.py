#!/usr/bin/env python3
"""Semantically validate every public engine/experiment profile by rendering offline plans."""
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]
profiles = sorted({p for directory in ['config/engines', 'config/experiments']
                   for p in (ROOT / directory).rglob('*.properties') if 'emr' not in p.relative_to(ROOT / directory).parts})
runner = ROOT / 'runner/build/install/runner/bin/runner'
if not runner.is_file():
    raise SystemExit('Build :runner:installDist :jobs-spark40:jar :jobs-spark35:jar first')
subprocess.run([str(runner), 'plan', 'config/deployments/kubernetes/eks-comparison-smoke.properties',
                *(str(p.relative_to(ROOT)) for p in profiles)], cwd=ROOT, check=True)
print(f'Validated {len(profiles)} reusable and historical engine profiles offline; manifests were rendered, not submitted.')

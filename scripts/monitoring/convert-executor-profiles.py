#!/usr/bin/env python3
"""Convert retained wall recordings offline, keeping conversion out of executor measurements."""
import argparse
import json
from pathlib import Path
import subprocess
p=argparse.ArgumentParser(description=__doc__)
p.add_argument('directory',type=Path);p.add_argument('--converter',type=Path,required=True);a=p.parse_args()
results=[]
for recording in sorted(a.directory.glob('*.jfr')):
    row=dict(recording=recording.name,outputs=[],errors=[])
    for extension in ['html','collapsed']:
        output=recording.with_suffix('.'+extension)
        r=subprocess.run([str(a.converter.resolve()),'--wall','--threads',str(recording),str(output)],capture_output=True,text=True)
        if r.returncode:row['errors'].append(dict(format=extension,stderr=r.stderr[-2000:]))
        else:row['outputs'].append(output.name)
    results.append(row)
(a.directory/'conversion-summary.json').write_text(json.dumps(results,indent=2)+'\n')
print('Recordings converted:',len(results),'failures:',sum(bool(r['errors']) for r in results))
raise SystemExit(1 if any(r['errors'] for r in results) else 0)

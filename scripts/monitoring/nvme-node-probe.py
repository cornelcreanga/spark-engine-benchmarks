#!/usr/bin/env python3
"""Read-only AWS NVMe statistics emitted as one JSON record every 15 seconds."""
import glob
import json
import shutil
import subprocess
import time

while True:
    devices, errors = [], []
    for device in sorted(glob.glob('/host-dev/nvme*n1')):
        try:
            result = subprocess.run([shutil.which('nvme') or '/usr/sbin/nvme', 'amzn', 'stats', device, '-o', 'json'], capture_output=True, text=True, timeout=5)
            if result.returncode:
                raise RuntimeError(result.stderr.strip() or result.stdout.strip())
            devices.append(dict(device=device.rsplit('/', 1)[-1], stats=json.loads(result.stdout)))
        except Exception as exc:
            errors.append(dict(device=device.rsplit('/', 1)[-1], error=str(exc)))
    print(json.dumps(dict(timestamp=time.time(), devices=devices, errors=errors)), flush=True)
    time.sleep(15)

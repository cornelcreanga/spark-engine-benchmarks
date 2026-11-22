#!/usr/bin/env python3
"""Mount explicitly provisioned EBS scratch on existing workers; retain host evidence."""
import argparse
import json
from pathlib import Path
import re
import subprocess


def host_script(mounts):
    lines = ['#!/bin/bash', 'set -euo pipefail']
    for index, item in enumerate(mounts, 1):
        volume = item['volume_id']
        path = item['path']
        if not re.fullmatch(r'vol-[0-9a-f]+', volume) or path != f'/mnt/benchmark-ebs/disk{index}':
            raise ValueError('Unexpected volume ID or mount path')
        label = f'bench-ebs-{index}'
        lines += [
            f"serial='{volume.replace('-', '')}'",
            'device=""',
            'for attempt in {1..60}; do',
            '  for sys in /sys/block/nvme*n1; do',
            '    if [[ $(tr -d "[:space:]-" < "$sys/device/serial") == "$serial" ]]; then device="/dev/${sys##*/}"; break; fi',
            '  done',
            '  [[ -n "$device" ]] && break',
            '  sleep 2',
            'done',
            '[[ -b "$device" ]] || { echo "Expected EBS device not found: $serial"; exit 1; }',
            f'mkdir -p {path}',
            f'if mountpoint -q {path}; then',
            f'  [[ $(findmnt -n -o MAJ:MIN --target {path}) == $(lsblk -dn -o MAJ:MIN "$device") ]] || exit 1',
            'else',
            '  [[ -z $(findmnt -rn -S "$device") ]] || { echo "Device already mounted elsewhere"; exit 1; }',
            '  signature=$(blkid -p -o value -s TYPE "$device" || true)',
            '  if [[ -z "$signature" ]]; then',
            # No force flag: existing signatures/partition tables make mkfs refuse.
            f'    mkfs.xfs -L {label} "$device"',
            '  else',
            f'    [[ "$signature" == xfs && $(blkid -s LABEL -o value "$device") == {label} ]] || exit 1',
            '  fi',
            f'  mount -o noatime "$device" {path}',
            'fi',
            f'chmod 1777 {path}',
            f'findmnt --target {path}',
            'lsblk -dn -o NAME,SERIAL,SIZE,FSTYPE,LABEL "$device"',
        ]
    return '\n'.join(lines) + '\n'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mounts', type=Path, required=True)
    parser.add_argument('--context', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    kubectl = ['kubectl', '--context', args.context, '-n', 'spark-bench']
    for index, (node, mounts) in enumerate(json.loads(args.mounts.read_text()).items()):
        script = host_script(mounts)
        unit = '[Unit]\nDescription=Benchmark EBS scratch mounts\nBefore=kubelet.service\n[Service]\nType=oneshot\nRemainAfterExit=yes\nExecStart=/usr/local/sbin/benchmark-ebs-mount\n[Install]\nWantedBy=multi-user.target\n'
        setup = "cat > /usr/local/sbin/benchmark-ebs-mount <<'BENCH_SCRIPT'\n" + script + "BENCH_SCRIPT\nchmod 700 /usr/local/sbin/benchmark-ebs-mount\ncat > /etc/systemd/system/benchmark-ebs.service <<'BENCH_UNIT'\n" + unit + 'BENCH_UNIT\nsystemctl daemon-reload\nsystemctl enable benchmark-ebs.service\nsystemctl restart benchmark-ebs.service\njournalctl -u benchmark-ebs.service --no-pager -n 50\n'
        name = f'benchmark-ebs-mount-{index}'
        command = "set -e\ndnf install -y util-linux >/dev/null\nnsenter -t 1 -m --root=/proc/1/root --wd=/ -- /bin/bash -se <<'BENCH_SETUP'\n" + setup + 'BENCH_SETUP\n'
        pod = dict(apiVersion='v1', kind='Pod', metadata=dict(name=name), spec=dict(
            nodeName=node, hostPID=True, restartPolicy='Never', automountServiceAccountToken=False,
            containers=[dict(name='mount', image='public.ecr.aws/amazonlinux/amazonlinux:2023',
                             command=['/bin/bash', '-ec', command], securityContext=dict(privileged=True),
                             resources=dict(requests=dict(cpu='10m', memory='64Mi'), limits=dict(memory='1Gi')))]))
        subprocess.run(kubectl + ['delete', 'pod', name, '--ignore-not-found', '--wait=true'], check=True, stdout=subprocess.DEVNULL)
        subprocess.run(kubectl + ['apply', '-f', '-'], input=json.dumps(pod), text=True, check=True)
        try:
            subprocess.run(kubectl + ['wait', '--for=jsonpath={.status.phase}=Succeeded', 'pod/' + name, '--timeout=240s'], check=True)
        finally:
            log = subprocess.run(kubectl + ['logs', name], capture_output=True, text=True)
            (args.output / (node + '.log')).write_text(log.stdout + log.stderr)
        subprocess.run(kubectl + ['label', 'node', node, 'benchmark-scratch=ebs', '--overwrite'], check=True)
        subprocess.run(kubectl + ['delete', 'pod', name, '--wait=false'], check=True, stdout=subprocess.DEVNULL)
    print('All EBS scratch mounts verified; evidence:', args.output)


if __name__ == '__main__':
    main()

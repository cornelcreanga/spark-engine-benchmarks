#!/usr/bin/env python3
"""Install a pinned, checksum-verified Gitleaks binary under ignored build/tools/."""
import hashlib
from pathlib import Path
import platform
import subprocess
import tarfile
import tempfile
from urllib.request import urlopen

VERSION = '8.30.1'
ROOT = Path(__file__).resolve().parents[2]


def main():
    system = {'Linux': 'linux', 'Darwin': 'darwin'}.get(platform.system())
    arch = {'x86_64': 'x64', 'AMD64': 'x64', 'aarch64': 'arm64', 'arm64': 'arm64'}.get(platform.machine())
    if not system or not arch:
        raise SystemExit('Install Gitleaks 8.30.1+ separately and set GITLEAKS_BIN for this platform.')
    name = f'gitleaks_{VERSION}_{system}_{arch}.tar.gz'
    base = f'https://github.com/gitleaks/gitleaks/releases/download/v{VERSION}/'
    checksums = urlopen(base + f'gitleaks_{VERSION}_checksums.txt', timeout=60).read().decode()
    expected = next(line.split()[0] for line in checksums.splitlines() if line.endswith(name))
    data = urlopen(base + name, timeout=60).read()
    if hashlib.sha256(data).hexdigest() != expected:
        raise SystemExit('Gitleaks archive checksum mismatch')
    target = ROOT / 'build/tools/gitleaks/gitleaks'
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryFile() as f:
        f.write(data)
        f.seek(0)
        with tarfile.open(fileobj=f, mode='r:gz') as archive:
            member = archive.getmember('gitleaks')
            if not member.isfile():
                raise SystemExit('Unexpected release archive')
            target.write_bytes(archive.extractfile(member).read())
    target.chmod(0o755)
    print('Installed Gitleaks ' + VERSION + '; publisher SHA-256 verified.')
    subprocess.run([str(target), 'version'], check=True)


if __name__ == '__main__':
    main()

#!/usr/bin/env python3
"""Scan Git-eligible files or exact staged blobs without printing credential values."""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def forbidden(path):
    parts = Path(path).parts
    name = Path(path).name.lower()
    local_roots = ('config/local/', 'docs/local/', 'infrastructure/eks/local/',
                   'calibration/', 'build/')
    if path in {'gradle/local.gradle', 'infrastructure/eks/backend_override.tf'}:
        return True
    if path.startswith(local_roots) or any(p in {'.aws', '.ssh', '.kube', '.docker', '.terraform'} for p in parts):
        return True
    if name.startswith('onehouse-values') or name in {'credentials', '.netrc', '.npmrc', 'id_rsa', 'id_ed25519'}:
        return True
    if name.startswith('.env') and not name.endswith('.example'):
        return True
    if name.endswith(('.tfvars', '.tfvars.json', '.tfplan', '.pem', '.key', '.p12', '.pfx')):
        return True
    return '.tfstate' in name or name.endswith('.log')


def candidates(staged=False):
    command = ['git', 'diff', '--cached', '--name-only', '--diff-filter=ACMR', '-z'] if staged else [
        'git', 'ls-files', '--cached', '--others', '--exclude-standard', '-z']
    return sorted(set(p.decode() for p in subprocess.check_output(command, cwd=ROOT).split(b'\0') if p))


def scan(staged=False, history=False):
    binary = os.environ.get('GITLEAKS_BIN') or shutil.which('gitleaks')
    local = ROOT / 'build/tools/gitleaks/gitleaks'
    if not binary and local.is_file():
        binary = str(local)
    if not binary:
        raise SystemExit('Gitleaks is required. Run python3 scripts/checks/install-gitleaks.py first.')
    with tempfile.TemporaryDirectory(prefix='sparkbench-secret-scan-') as tmp:
        temp = Path(tmp)
        snapshot = temp / 'files'
        snapshot.mkdir()
        violations = []
        count = 0
        if not history:
            symlinks = set()
            if staged:
                entries = subprocess.check_output(['git', 'ls-files', '--stage', '-z'], cwd=ROOT)
                symlinks = {entry.split(b'\t', 1)[1].decode() for entry in entries.split(b'\0')
                            if entry.startswith(b'120000 ')}
            for path in candidates(staged):
                source = ROOT / path
                if not staged and not source.exists():
                    continue
                if forbidden(path) or path in symlinks or source.is_symlink():
                    violations.append(path)
                    continue
                if staged:
                    data = subprocess.check_output(['git', 'show', ':' + path], cwd=ROOT)
                else:
                    data = source.read_bytes()
                destination = snapshot / path
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes(data)
                count += 1
            if violations:
                for path in violations:
                    print('Blocked private/generated path: ' + path, file=sys.stderr)
                return 1
        report = temp / 'findings.json'
        command = [str(binary), 'git' if history else 'dir', str(ROOT if history else snapshot),
                   '--config', str(ROOT / '.gitleaks.toml'), '--redact=100', '--no-banner',
                   '--log-level', 'error', '--report-format', 'json', '--report-path', str(report),
                   '--max-archive-depth', '2', '--max-decode-depth', '2']
        result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
        findings = json.loads(report.read_text()) if report.exists() else []
        for finding in findings:
            path = finding.get('File', '(unknown file)')
            if path.startswith(str(snapshot) + os.sep):
                path = path[len(str(snapshot)) + 1:]
            print(f"Potential secret: {path}:{finding.get('StartLine', '?')} [{finding.get('RuleID', '?')}]", file=sys.stderr)
        if result.returncode:
            if not findings:
                print('Gitleaks could not complete (exit ' + str(result.returncode) + '); review tool/config installation.', file=sys.stderr)
            return 1
        print('Secret scan passed: ' + ('Git history' if history else f'{count} '+('staged' if staged else 'Git-eligible')+' files') + '; credential values were not printed.')
        return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--staged', action='store_true', help='Scan exact staged blob contents, including force-added files')
    mode.add_argument('--history', action='store_true', help='Additionally audit existing Git history; no history is rewritten')
    args = parser.parse_args()
    return scan(args.staged, args.history)


if __name__ == '__main__':
    sys.exit(main())

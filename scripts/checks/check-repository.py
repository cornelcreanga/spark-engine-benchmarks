#!/usr/bin/env python3
"""Check public configuration inheritance, local Markdown links and archived JSON."""
import gzip
import json
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[2]
RESOURCE_KEY = re.compile(r'spark\.(driver\.(cores|memory|memoryOverhead)|executor\.(instances|cores|memory|memoryOverhead)|shufflePartitions)|spark\.conf\.spark\.(memory\.offHeap\.(enabled|size)|quanton\.executor\.offHeapRatio|kubernetes\.(driver|executor)\.(request|limit)\.cores|scheduler\.(minRegisteredResourcesRatio|maxRegisteredResourcesWaitingTime))')


def public_files():
    data = subprocess.check_output(['git', 'ls-files', '--cached', '--others', '--exclude-standard', '-z'], cwd=ROOT)
    return sorted({ROOT / p.decode() for p in data.split(b'\0') if p and (ROOT / p.decode()).is_file()})


def headings(path):
    anchors = set()
    seen = {}
    fenced = False
    for line in path.read_text().splitlines():
        if line.startswith('```'):
            fenced = not fenced
        if fenced or not re.match(r'^#{1,6} ', line):
            continue
        title = re.sub(r'^#+ ', '', line).strip().lower().replace('`', '')
        anchor = re.sub(r'[^\w\- ]', '', title).replace(' ', '-')
        count = seen.get(anchor, 0)
        seen[anchor] = count + 1
        anchors.add(anchor + (f'-{count}' if count else ''))
    return anchors


def check():
    files = public_files()
    errors = []
    graph = {}
    for path in files:
        rel = path.relative_to(ROOT)
        if rel.parts[0] == 'config' and path.suffix == '.properties':
            dependencies = []
            for line in path.read_text().splitlines():
                if '=' in line and not line.lstrip().startswith('#'):
                    key = line.split('=', 1)[0]
                    if rel.parts[1] in {'engines', 'workloads', 'deployments'} and RESOURCE_KEY.fullmatch(key):
                        errors.append(f'{rel}: allocation key {key} belongs in config/resources/')
                    if rel.parts[1] == 'engines' and key in {'config.resources', 'config.workload', 'benchmark.compactionStrategy'}:
                        errors.append(f'{rel}: engine runtime must not select workload/resources/strategy')
                    if rel.parts[1] == 'resources' and not key.startswith('config.') and not RESOURCE_KEY.fullmatch(key):
                        errors.append(f'{rel}: non-allocation key {key} in resource preset')
                match = re.match(r'^(config\.(?:parent|includes|workload|resources|overrides)|dataset\.calibration)=(.+)$', line)
                if not match:
                    continue
                key, value = match.groups()
                for name in value.split(','):
                    target = (path.parent / name.strip()).resolve()
                    if key == 'config.resources':
                        target = target / 'common.properties'
                    if not target.is_file():
                        errors.append(f'{rel}: missing {key} path {name}')
                    if key.startswith('config.'):
                        dependencies.append(target)
            graph[path.resolve()] = dependencies
        if path.name.endswith('.json.gz'):
            try:
                json.loads(gzip.decompress(path.read_bytes()))
            except (ValueError, OSError) as exc:
                errors.append(f'{rel}: invalid compressed JSON ({type(exc).__name__})')
        if path.suffix != '.md':
            continue
        fenced = False
        for number, line in enumerate(path.read_text().splitlines(), 1):
            if line.startswith('```'):
                fenced = not fenced
            if fenced:
                continue
            for link in re.findall(r'\[[^\]]+\]\(([^)]+)\)', line):
                link = link.strip('<>')
                parsed = urlsplit(link)
                if parsed.scheme or parsed.netloc:
                    continue
                target = (path.parent / unquote(parsed.path)).resolve() if parsed.path else path
                # Generated manifests/results are intentionally absent in a fresh checkout.
                if target.is_relative_to(ROOT / 'build'):
                    continue
                if not target.exists():
                    errors.append(f'{rel}:{number}: broken link {link}')
                elif parsed.fragment and target.suffix == '.md' and unquote(parsed.fragment) not in headings(target):
                    errors.append(f'{rel}:{number}: unknown heading {link}')
    def visit(path, stack):
        if path in stack:
            errors.append('Configuration cycle: ' + ' -> '.join(str(p.relative_to(ROOT)) for p in [*stack, path]))
            return
        for target in graph.get(path, []):
            visit(target, [*stack, path])
    for path in graph:
        visit(path, [])
    if errors:
        print('\n'.join(errors), file=sys.stderr)
        return 1
    print(f'Repository checks passed: {len(files)} public files, {len(graph)} configuration profiles, Markdown links and compressed JSON.')
    return 0


if __name__ == '__main__':
    sys.exit(check())

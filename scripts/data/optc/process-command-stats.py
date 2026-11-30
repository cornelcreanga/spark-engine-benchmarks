#!/usr/bin/env python3
"""Aggregate OpTC PROCESS CREATE frequency and UTF-8 command sizes; never emit commands."""
import argparse
import collections
import gzip
import hashlib
import json
import math
from pathlib import Path


def summarize(paths):
    groups = {}
    seen = set()
    sources = []
    for path in paths:
        with path.open('rb') as raw:
            digest = hashlib.file_digest(raw, 'sha256').hexdigest()
        sources.append({'file': path.name, 'sha256': digest})
        with gzip.open(path, 'rb') as stream:
            for line in stream:
                if b'PROCESS' not in line or b'CREATE' not in line:
                    continue
                event = json.loads(line)
                if event.get('object') != 'PROCESS' or event.get('action') != 'CREATE':
                    continue
                key = (event.get('hostname'), event.get('objectID'))
                if key[1] is None:
                    raise ValueError('Missing process objectID; cannot deduplicate')
                if key in seen:
                    continue
                seen.add(key)
                props = event.get('properties', {})
                image = props.get('image_path')
                name = image.replace('\\', '/').rsplit('/', 1)[-1].lower() if image else '<missing>'
                group = groups.setdefault(name, {'count': 0, 'missingCommandLines': 0,
                                                  'emptyCommandLines': 0, 'histogram': collections.Counter()})
                group['count'] += 1
                cmd = props.get('command_line')
                if cmd is None:
                    group['missingCommandLines'] += 1
                else:
                    if not isinstance(cmd, str):
                        raise ValueError('Non-string command_line')
                    group['emptyCommandLines'] += not cmd
                    group['histogram'][len(cmd.encode('utf-8'))] += 1
        print('Processed', path.name, 'unique process creates:', len(seen), flush=True)
    total = sum(g['count'] for g in groups.values())
    result = []
    for name, group in sorted(groups.items(), key=lambda item: -item[1]['count']):
        hist = sorted(group.pop('histogram').items())
        n = sum(count for size, count in hist)
        def quantile(q):
            target = math.ceil(n * q)
            count = 0
            for size, weight in hist:
                count += weight
                if count >= target:
                    return size
            return None
        result.append(dict(name=name, **group, share=group['count'] / total,
                           observedCommandLines=n,
                           meanBytes=sum(size * count for size, count in hist) / n if n else None,
                           p50Bytes=quantile(.5), p95Bytes=quantile(.95), p99Bytes=quantile(.99),
                           maxBytes=hist[-1][0] if hist else None, lengthHistogram=hist))
    return {'formatVersion': 1, 'unit': 'unique process creation, deduplicated by hostname/objectID',
            'lengthUnit': 'UTF-8 bytes, missing excluded, empty included',
            'totalProcessCreates': total, 'sources': sources, 'executables': result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('inputs', nargs='+', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--base-profile', type=Path)
    parser.add_argument('--profile-output', type=Path)
    parser.add_argument('--source-url', default='https://doi.org/10.57745/UXCWOC')
    args = parser.parse_args()
    if bool(args.base_profile) != bool(args.profile_output):
        parser.error('--base-profile and --profile-output must be provided together')
    stats = summarize(args.inputs)
    args.output.write_text(json.dumps(stats, indent=2) + '\n')
    if args.profile_output:
        profile = json.loads(args.base_profile.read_text())
        if len(profile['archetypes']) != 1 or profile['archetypes'][0]['platformMix'] != {'win': 1.0}:
            raise ValueError('This overlay requires a single Windows archetype')
        processes = profile['archetypes'][0]['processes']
        processes.update(vocabulary=[[x['name'], x['count']] for x in stats['executables']],
                         launches=stats['totalProcessCreates'], executableProfiles=stats['executables'],
                         distinct_basenames=len(stats['executables']), top1000_share=1.0)
        profile['sources']['commandProfiles'] = args.source_url
        profile['provenance']['processes.vocabulary'] = (
            'Measured: all observed executable basenames in the listed input files; '
            'launch-weighted; synthetic anonymous tail disabled.')
        profile['provenance']['processes.executableProfiles'] = (
            'Measured: unique PROCESS CREATE by hostname/objectID. UTF-8 byte-length histograms; '
            'missing excluded from means. Raw commands excluded. Lab data, not production frequencies.')
        profile['commandProfileMeasurement'] = {k: v for k, v in stats.items() if k != 'executables'}
        args.profile_output.write_text(json.dumps(profile, indent=2) + '\n')


if __name__ == '__main__':
    main()

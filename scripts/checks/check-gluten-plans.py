#!/usr/bin/env python3
"""Gate captured Spark SQL rewrite plans on explicit Gluten operator evidence."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re


# Match formatted physical-plan section headings, not mentions in fallback reasons,
# configuration values, descriptions or disabled operators.
OPERATORS = {
    'scan': {'IcebergScanTransformer', 'IcebergScanTransformerExec'},
    'shuffle': {'ColumnarExchange', 'ColumnarShuffleExchange', 'ColumnarShuffleExchangeExec'},
    'sort': {'SortTransformer', 'SortExecTransformer'},
    'write': {'WriteFilesTransformer', 'WriteFilesExecTransformer', 'VeloxWriteFiles'},
}


def analyze(plans, required):
    rewrites = [p for p in plans if p.get('description', '').startswith('Rewriting ')]
    details = []
    for plan in rewrites:
        headings = set(re.findall(r'^\(\d+\)\s+([^\s(]+)', plan.get('planDescription', ''), re.M))
        matches = {kind: sorted(headings & names) for kind, names in OPERATORS.items()}
        details.append(dict(sqlId=plan.get('id'), sqlStatus=plan.get('status'),
                            nativeOperators=matches,
                            missingRequired=[kind for kind in required if not matches[kind]]))
    passed = bool(details) and all(not p['missingRequired'] for p in details)
    return dict(capturedAt=datetime.now(timezone.utc).isoformat(), engine='gluten',
                status='required-operators-observed' if passed else 'mixed-or-unverified',
                rewritePlans=len(details), required=required,
                operatorCoverage={kind: sum(bool(p['nativeOperators'][kind]) for p in details)
                                  for kind in OPERATORS}, plans=details,
                notes='Plan evidence only. An image/plugin/loaded library is insufficient. '
                      'Missing or unknown operator names fail closed; inspect raw plans before '
                      'extending this allowlist. Whole-stage wrappers do not prove native scan/write. '
                      'This gate is independent of optional row/data validation.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plans', type=Path, required=True,
                        help='Captured Spark UI /api/v1/applications/APP/sql?length=1000 JSON')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--require', nargs='+', choices=list(OPERATORS),
                        default=list(OPERATORS), help='Default: require scan, shuffle, sort and write on every rewrite plan')
    args = parser.parse_args()
    plans = json.loads(args.plans.read_text())
    if not isinstance(plans, list):
        parser.error('--plans must contain the Spark UI SQL execution list')
    report = analyze(plans, args.require)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + '\n')
    print(report['status'], report['operatorCoverage'], 'report:', args.output)
    raise SystemExit(0 if report['status'] == 'required-operators-observed' else 2)


if __name__ == '__main__':
    main()

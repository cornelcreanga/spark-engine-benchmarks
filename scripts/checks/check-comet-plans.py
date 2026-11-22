#!/usr/bin/env python3
"""Require native Comet operators in every captured Iceberg rewrite plan."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path


def check(plans):
    rewrites=[p for p in plans if p.get('description','').startswith('Rewriting ') or 'SparkShufflingFileRewriteRunner' in p.get('description','') or 'IcebergWrite' in p.get('planDescription','') or 'AppendData' in p.get('planDescription','')]
    operators=['CometIcebergNativeScan','CometExchange','CometSort','CometIcebergWrite']
    counts={op:sum(op in p.get('planDescription','') for p in rewrites) for op in operators}
    return dict(capturedAt=datetime.now(timezone.utc).isoformat(), rewritePlans=len(rewrites), operators=counts,
                nativeCoverageVerified=bool(rewrites) and all(v==len(rewrites) for v in counts.values()),
                notes='Checks captured physical plans, not a proof that all application metadata/control work is native.')


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('plans',type=Path);p.add_argument('--output',type=Path);a=p.parse_args()
    result=check(json.loads(a.plans.read_text()));body=json.dumps(result,indent=2)+'\n'
    if a.output:a.output.write_text(body)
    print(body,end='')
    raise SystemExit(0 if result['nativeCoverageVerified'] else 2)


if __name__=='__main__':main()

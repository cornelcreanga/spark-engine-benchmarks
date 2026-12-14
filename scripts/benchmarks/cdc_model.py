"""Deterministic, engine-independent CDC reference state and result fingerprints."""
from datetime import datetime, timezone
import hashlib
import json
import struct


def canonical_value(value):
    if value is None:
        return None
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, datetime):
        if value.tzinfo:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        text = value.strftime('%Y-%m-%d %H:%M:%S')
        return text+'.'+(f'{value.microsecond:06}'.rstrip('0') or '0')
    if isinstance(value, dict):
        return json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(',',':'))
    if isinstance(value, (str, int)):
        return str(value)
    raise ValueError('Unsupported reference value type: '+type(value).__name__)


def row_hash(row, columns):
    digest = hashlib.sha256()
    for column in columns:
        value = canonical_value(row[column])
        encoded = value.encode('utf-8') if value is not None else None
        digest.update(struct.pack('>i',len(encoded) if encoded is not None else -1))
        if encoded is not None:
            digest.update(encoded)
    data = digest.digest()
    return int.from_bytes(data[:16],'big'),int.from_bytes(data[16:],'big')


def reduce_envelopes(envelopes):
    """Reference reducer; Spark independently performs this operation in the sink."""
    versions, latest = {}, {}
    for envelope in envelopes:
        key, version = envelope['eventid'], envelope['source_version']
        if envelope['op'] not in ('I','U','D') or not key or type(version) is not int or version <= 0:
            raise ValueError('Invalid CDC operation/key/version')
        signature = json.dumps(envelope,sort_keys=True,default=canonical_value)
        previous = versions.setdefault((key,version),signature)
        if previous != signature:
            raise ValueError('Conflicting equal-version change')
        if key not in latest or version > latest[key]['source_version']:
            latest[key] = envelope
    return list(latest.values())


class Reference:
    """Bounded changed-key oracle, seeded from actual baseline rows and full hash.

    Unchanged baseline rows need not reside in Python. Their contribution remains
    in the initial multiset sums; changed rows subtract/add their exact row hashes.
    """
    def __init__(self, columns, baseline_fingerprint, indexed_rows):
        self.columns = columns
        self.total = list(map(int,baseline_fingerprint))
        self.rows = {r['eventid']:dict(r) for r in indexed_rows}
        self.versions = {key:0 for key in self.rows}
        self.touched = set()

    def apply(self, envelopes):
        for change in reduce_envelopes(envelopes):
            key,version,op = change['eventid'],change['source_version'],change['op']
            if version <= self.versions.get(key,-1):
                continue
            old = self.rows.get(key)
            if op == 'U' and old is None:
                raise ValueError('Unknown update key')
            if op != 'D' and (not change['after'] or change['after']['eventid'] != key):
                raise ValueError('Payload identity differs from envelope')
            if old:
                first,second = row_hash(old,self.columns)
                self.total = [self.total[0]-1,self.total[1]-first,self.total[2]-second]
            self.rows.pop(key,None)
            if op != 'D':
                row = dict(change['after'])
                row.update(cdc_version=version,cdc_updated_at=change['source_committed_at'])
                first,second = row_hash(row,self.columns)
                self.total = [self.total[0]+1,self.total[1]+first,self.total[2]+second]
                self.rows[key] = row
            self.versions[key] = version
            self.touched.add(key)

    def fingerprint(self):
        return list(map(str,self.total))

#!/usr/bin/env python3
"""Trino MAP SELECT adapter: Spark reference SQL, bounded sink and basic query stats."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[2]

READ_ONLY_CATALOG = {
    'iceberg.security': 'read_only',
    'fs.cache.enabled': 'false',
    'iceberg.metadata-cache.enabled': 'false',
    'iceberg.parquet-footer-cache.type': 'none',
    'iceberg.rest-catalog.case-insensitive-name-matching': 'false',
    'iceberg.rest-catalog.case-insensitive-name-matching.cache-ttl': '0s',
    'iceberg.rest-catalog.case-insensitive-name-matching.namespace-cache.enabled': 'false',
}


def check_catalog(catalog):
    for key, value in READ_ONLY_CATALOG.items():
        if catalog.get(key) != value:
            raise RuntimeError('Trino cache/read-only policy is missing: '+key)


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2) + '\n')


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def ident(value):
    return '"' + value.replace('"', '""') + '"'


def canonical_map(expression='attributes'):
    # Spark to_json(map_from_entries(array_sort(map_entries(...)))); literal dotted
    # keys remain literal keys. JSON nulls and escaping are preserved.
    return ("CASE WHEN " + expression + " IS NULL THEN NULL ELSE concat('{',array_join("
            "transform(array_sort(map_keys(" + expression + ")),k -> concat("
            "json_format(CAST(k AS JSON)),':',coalesce(json_format(CAST(element_at("
            + expression + ",k) AS JSON)),'null'))),','),'}') END")


def tokens(sql):
    """Tokenize the small, versioned Spark suite without replacing inside literals."""
    result = []
    i = 0
    while i < len(sql):
        c = sql[i]
        if c.isspace():
            i += 1
        elif sql.startswith('--', i):
            end = sql.find('\n', i)
            i = len(sql) if end < 0 else end + 1
        elif c in "'`":
            quote, value = c, ''
            i += 1
            while True:
                if i == len(sql):
                    raise ValueError('Unterminated Spark SQL literal/identifier')
                c = sql[i]
                i += 1
                if c == quote:
                    if i < len(sql) and sql[i] == quote:
                        value += quote
                        i += 1
                    else:
                        break
                elif c == '\\' and quote == "'":
                    if i == len(sql):
                        raise ValueError('Unterminated Spark escape')
                    escaped = sql[i]
                    i += 1
                    value += {'n': '\n', 'r': '\r', 't': '\t', 'b': '\b', '0': '\0',
                              'Z': '\x1a'}.get(escaped, escaped)
                else:
                    value += c
            result.append(literal(value) if quote == "'" else ident(value))
        elif c.isalnum() or c == '_':
            end = i + 1
            while end < len(sql) and (sql[end].isalnum() or sql[end] == '_'):
                end += 1
            result.append(sql[i:end])
            i = end
        else:
            result.append(c)
            i += 1
    if result and result[-1] == ';':
        result.pop()
    if ';' in result:
        raise ValueError('Only one SELECT statement is allowed')
    return result


def translate(sql, snapshot):
    """Dialect adaptations for the checked-in suite, retaining sampled parameters."""
    t = tokens(sql)
    if not t or t[0].upper() not in ('SELECT', 'WITH'):
        raise ValueError('Expected SELECT/WITH')
    i = 0
    versions = 0
    while i < len(t):
        if t[i:i+3] == ['VERSION', 'AS', 'OF']:
            expected = snapshot
            if isinstance(snapshot, dict):
                # The local suite can join several independently pinned Iceberg tables.
                name = ''.join(t[i-5:i])
                if name not in snapshot:
                    raise ValueError('Table is missing from the snapshot inventory')
                expected = snapshot[name]
            if t[i+3] != str(expected):
                raise ValueError('SQL snapshot differs from reference')
            t[i:i+3] = ['FOR', 'VERSION', 'AS', 'OF']
            versions += 1
            i += 4
        i += 1
    if not versions:
        raise ValueError('Every reference query must pin the input snapshot')
    # Convert supported infix regex operands (identifier or coalesce identifiers).
    while 'RLIKE' in t:
        i = t.index('RLIKE')
        start = i - 1
        if t[start] == ')':
            depth = 1
            start -= 1
            while start >= 0 and depth:
                depth += (t[start] == ')') - (t[start] == '(')
                start -= 1
            if start < 0 or t[start].lower() != 'coalesce':
                raise ValueError('Unsupported RLIKE operand')
        if not t[i+1].startswith("'"):
            raise ValueError('RLIKE requires a literal pattern')
        t[start:i+2] = ['regexp_like', '(', *t[start:i], ',', t[i+1], ')']
    text = ' '.join(t)
    source = ' '.join(tokens('to_json(map_from_entries(array_sort(map_entries(attributes))))'))
    text = text.replace(source, canonical_map())
    text = text.replace('INTERVAL 5 MINUTES', "INTERVAL '5' MINUTE")
    text = text.replace(', LATERAL explode ( e . attributes ) a',
                        'CROSS JOIN UNNEST(e.attributes) AS a(key,value)')
    # Spark's default ascending NULL placement differs from Trino's.
    text = text.replace('ORDER BY launches DESC , cid , executable LIMIT',
                        'ORDER BY launches DESC NULLS LAST,cid ASC NULLS FIRST,executable ASC NULLS FIRST LIMIT')
    text = text.replace('ORDER BY minute )', 'ORDER BY minute ASC NULLS FIRST )')
    # Joining punctuation tokens with spaces must not split comparison operators.
    for symbol in ['>=', '<=', '<>', '!=']:
        text = text.replace(' '.join(symbol), symbol)
    return text


def load_reference(path, selected=None):
    suite = json.loads((ROOT / 'sql/select/queries.json').read_text())
    if json.loads((path / 'query-suite.json').read_text()) != suite:
        raise ValueError('Reference belongs to a different query suite')
    if json.loads((path / 'status.json').read_text()).get('status') != 'success':
        raise ValueError('Reference run did not succeed')
    state = json.loads((path / 'table-state.json').read_text())
    if not re.fullmatch(r'bench\.[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*', state['table']):
        raise ValueError('Expected a bench catalog MAP table')
    if type(state['snapshot']) is not int or state['snapshot'] <= 0:
        raise ValueError('Invalid reference snapshot')
    manifest = json.loads((path / 'manifest.json').read_text())
    if manifest.get('engine') != 'oss' or '1.12.0' not in manifest.get('icebergVersion', ''):
        raise ValueError('Use an OSS / Iceberg 1.12.0 reference')
    expected = {}
    for row in json.loads((path / 'query-validation.json').read_text()):
        if row['table'] != 'map' or row['query'] in expected:
            raise ValueError('Duplicate/non-MAP reference fingerprint')
        fp = row['fingerprint']
        if len(fp) != 3 or any(not re.fullmatch(r'\d+', str(v)) for v in fp):
            raise ValueError('Invalid fingerprint')
        expected[row['query']] = list(map(str, fp))
    ids = selected or [q['id'] for q in suite]
    if len(set(ids)) != len(ids) or set(ids) - {q['id'] for q in suite}:
        raise ValueError('Unknown/duplicate query selection')
    if 'Q15' in ids:
        selection = json.loads((path/'zero-match-selection.json').read_text())
        if selection.get('expectedMatches') != 0 or selection.get('candidateDataFiles',0) <= 0:
            raise ValueError('Invalid zero-match calibration')
    result = []
    for query in suite:
        if query['id'] not in ids:
            continue
        sql = (path / (query['id'] + '-map.sql')).read_text()
        if query['id'] not in expected:
            raise ValueError('Missing reference fingerprint: ' + query['id'])
        if query['feature'] == 'zero-match-late-payload-materialization' and expected[query['id']] != ['0','0','0']:
            raise ValueError('Zero-match reference returned rows')
        rendered = translate(sql, state['snapshot'])
        # All physical input references must use this table and explicit snapshot.
        found = re.findall(r'bench\s*\.\s*\w+\s*\.\s*\w+\s+FOR VERSION AS OF (\d+)', rendered)
        if not found or set(found) != {str(state['snapshot'])}:
            raise ValueError('Missing pinned table reference')
        if re.sub(r'\s+', '', rendered).count(state['table']) != len(found):
            raise ValueError('Unpinned input table reference')
        result.append(dict(query, sql=rendered, expected=expected[query['id']],
                           sparkSqlSha256=hashlib.sha256(sql.encode()).hexdigest()))
    return state, manifest, result


def fingerprint_sql(sql, types):
    """Same length-prefixed UTF-8 SHA256 multiset sink as QueryMetrics.consume.

    Four unsigned 64-bit sums fit DECIMAL(38) for this suite. Python reconstructs
    Spark's two unsigned 128-bit sums without overflow or a central result drain.
    """
    encoded = []
    for i, data_type in enumerate(types):
        name = f'c{i}'
        kind = data_type.lower()
        if kind.startswith('timestamp('):
            # java.sql.Timestamp.toString keeps at least one fractional digit.
            timestamp = f"CAST({name} AT TIME ZONE 'UTC' AS timestamp(6))" if 'with time zone' in kind else name
            value = f"regexp_replace(CAST({timestamp} AS varchar),'(\\.[0-9]*?[1-9])0+$','$1')"
            value = f"regexp_replace({value},'\\.0+$','.0')"
            value = f"CASE WHEN strpos({value},'.')=0 THEN {value}||'.0' ELSE {value} END"
        elif kind in ('bigint', 'integer', 'smallint', 'tinyint', 'boolean') or kind.startswith(('varchar', 'char(')):
            value = f'CAST({name} AS varchar)'
        else:
            raise ValueError('Unsupported fingerprint type: ' + data_type)
        encoded.append(f'CASE WHEN {name} IS NULL THEN to_big_endian_32(-1) ELSE '
                       f'concat(to_big_endian_32(CAST(length(to_utf8({value})) AS integer)),to_utf8({value})) END')
    if not encoded:
        raise ValueError('Query must project at least one column')
    # Trino limits arguments per function call. The wide OCSF projection exceeds
    # that limit, so concatenate a bounded tree without changing the row bytes.
    while len(encoded) > 1:
        encoded = [items[0] if len(items) == 1 else 'concat('+','.join(items)+')'
                   for items in (encoded[i:i+32] for i in range(0,len(encoded),32))]
    digest = 'sha256(' + encoded[0] + ')'
    names = ','.join('c' + str(i) for i in range(len(types)))
    words = [f'from_big_endian_64(substr(digest,{i*8+1},8)) AS w{i}' for i in range(4)]
    sums = [f"coalesce(sum(CAST(w{i} AS decimal(38,0))+CASE WHEN w{i}<0 THEN "
            "DECIMAL '18446744073709551616' ELSE DECIMAL '0' END),DECIMAL '0')" for i in range(4)]
    return ('SELECT count(*),' + ','.join(sums) + ' FROM (SELECT ' + ','.join(words)
            + ' FROM (SELECT ' + digest + ' AS digest FROM (' + sql + ') AS input(' + names + ')))')


def fingerprint(row):
    if len(row) != 5:
        raise ValueError('Unexpected sink output')
    values = list(map(int, row))
    return [str(values[0]), str(values[1] * 2**64 + values[2]), str(values[3] * 2**64 + values[4])]


class Client:
    def __init__(self, base, timeout=3600, session=None):
        self.base = base.rstrip('/')
        parsed = urllib.parse.urlsplit(self.base)
        if parsed.scheme not in ('http', 'https') or parsed.path not in ('', '/') or parsed.username:
            raise ValueError('Expected a plain coordinator URL without credentials/path')
        self.timeout = timeout
        self.session = session or {}

    def request(self, method, path, sql=None):
        headers = {'X-Trino-User': 'sparkbench', 'X-Trino-Source': 'sparkbench-trino',
                   'X-Trino-Time-Zone': 'UTC', 'Content-Type': 'text/plain; charset=utf-8'}
        if self.session:
            headers['X-Trino-Session'] = ','.join(
                k+'='+urllib.parse.quote(v, safe='') for k,v in self.session.items())
        request = urllib.request.Request(self.base+path, data=sql.encode() if sql is not None else None,
                                         headers=headers, method=method)
        with urllib.request.urlopen(request, timeout=60) as response:
            body = response.read()
            return json.loads(body) if body else None

    def execute(self, sql):
        started = time.monotonic()
        result = self.request('POST', '/v1/statement', sql)
        rows, columns, next_path = [], [], None
        query_id = result['id']
        try:
            while True:
                if 'error' in result:
                    raise RuntimeError(json.dumps(result['error']))
                columns = result.get('columns', columns)
                rows.extend(result.get('data', []))
                if len(rows) > 10000:
                    raise RuntimeError('Bounded client row limit exceeded; use the distributed sink')
                uri = result.get('nextUri')
                if not uri:
                    return dict(id=query_id, rows=rows, columns=columns, stats=result.get('stats', {}),
                                wallSeconds=time.monotonic()-started)
                parsed = urllib.parse.urlsplit(uri)
                if not parsed.path.startswith('/v1/statement/') or parsed.fragment:
                    raise ValueError('Unexpected Trino nextUri')
                next_path = parsed.path + ('?'+parsed.query if parsed.query else '')
                if time.monotonic() - started > self.timeout:
                    raise TimeoutError('Trino query exceeded timeout')
                result = self.request('GET', next_path)
        except BaseException:
            if next_path:
                try:
                    self.request('DELETE', next_path)
                except Exception:
                    pass
            raise

    def describe(self, sql):
        # Send large watchlists and Q62 in the body, never in prepared statement headers.
        described = self.execute('DESCRIBE OUTPUT (' + sql + ')')
        return [r[4] for r in described['rows']]


def run_suite(client, reference, output, selected, warmups, repetitions, workers, version):
    state, spark_manifest, queries = load_reference(reference, selected)
    output.mkdir(parents=True, exist_ok=False)
    write(output/'table-state.json', state)
    write(output/'query-suite.json', queries)
    def ready():
        nodes = client.execute('SELECT node_version,coordinator FROM system.runtime.nodes WHERE state=\'active\'')['rows']
        if len(nodes) != workers+1 or sum(not n[1] for n in nodes) != workers or any(n[0] != version for n in nodes):
            raise RuntimeError('Wrong Trino version/worker count: ' + repr(nodes))
    def snapshot():
        catalog, schema, table = state['table'].split('.')
        sql = f'SELECT snapshot_id FROM {catalog}.{schema}.{ident(table+"$refs")} WHERE name=\'select_sorted\''
        if client.execute(sql)['rows'] != [[state['snapshot']]]:
            raise RuntimeError('Sorted snapshot/tag changed')
    try:
        ready()
        snapshot()
        sessions = client.execute('SHOW SESSION')
        write(output/'session.json', sessions)
        write(output/'manifest.json', dict(engine='trino', trinoVersion=version, icebergVersion='1.12.0',
              warmups=warmups, repetitions=repetitions, workers=workers, profiling=False,
              sparkReferenceManifest=spark_manifest,
              sink='Distributed UTF-8 length-prefixed SHA256 count/hash; sink CPU is timed',
              cache='Data and cross-query metadata caches disabled in both roles; see deployment config',
              notes='Trino SQL sink/optimizer and native GCS FileSystem differ from Spark JVM sink/GCSFileIO. '
                    'The pinned Trino image uses Java 25; JVM distributions are engine-specific. '
                    'Blocked time sums pipeline waits, not just object-store I/O. Physical input bytes exclude some read-ahead/metadata/network overhead.'))
        records, summaries = [], []
        for query in queries:
            qid = query['id']
            sql = query['sql']
            types = client.describe(sql)
            measured = fingerprint_sql(sql, types)
            (output/(qid+'.sql')).write_text(sql+';\n')
            (output/(qid+'-sink.sql')).write_text(measured+';\n')
            write(output/(qid+'-types.json'), types)
            # Planning diagnostics are untimed and never EXPLAIN ANALYZE (no extra scan).
            write(output/(qid+'-plan.json'), client.execute('EXPLAIN (TYPE DISTRIBUTED) '+measured))
            timings = []
            for index in range(warmups+repetitions):
                ready()
                label = 'warmup-'+str(index+1) if index < warmups else str(index-warmups+1)
                print(f'START {qid} {label}', flush=True)
                start = datetime.now(timezone.utc).isoformat()
                result = client.execute(measured)
                end = datetime.now(timezone.utc).isoformat()
                if len(result['rows']) != 1:
                    raise RuntimeError('Unexpected sink row count')
                actual = fingerprint(result['rows'][0])
                # QueryInfo is collected outside the timer; keep full stages/operators.
                info = client.request('GET', '/v1/query/'+result['id'])
                write(output/(qid+'-'+label+'-query.json'), info)
                record = dict(query=qid, repetition=label, warmup=index < warmups, start=start, end=end,
                              queryId=result['id'], wallSeconds=result['wallSeconds'], fingerprint=actual,
                              matchesSpark=actual == query['expected'], queryStats=info.get('queryStats', {}),
                              statementStats=result.get('stats', {}))
                records.append(record)
                with (output/'executions.jsonl').open('a') as stream:
                    stream.write(json.dumps(record)+'\n')
                print(f'END {qid} {label} {result["wallSeconds"]:.3f}s match={record["matchesSpark"]}', flush=True)
                if not record['matchesSpark']:
                    raise RuntimeError('Trino differs from Spark for '+qid)
                if not record['warmup']:
                    timings.append(result['wallSeconds'])
            summaries.append(dict(query=qid, description=query['description'], feature=query['feature'],
                                  medianSeconds=statistics.median(timings), measurements=len(timings)))
            write(output/'summary.json', summaries)
        snapshot()
        write(output/'status.json', dict(status='success', comparedToSpark=True, snapshot=state['snapshot']))
    except BaseException as error:
        write(output/'status.json', dict(status='failed', reason=str(error)))
        raise


if __name__ == '__main__':
    raise SystemExit('Use gke-trino-select.py to plan, verify cache settings and run the benchmark.')

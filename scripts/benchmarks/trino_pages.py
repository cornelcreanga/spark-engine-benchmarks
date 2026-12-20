"""Paired Parquet page index checks on a local Spark analytics snapshot."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import runpy
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import uuid

from analytics_pages import PAGE_IDS

HERE = Path(__file__).resolve().parent
trino = runpy.run_path(str(HERE/'trino-select.py'))
write = trino['write']
PROPERTY = 'bench.parquet_use_column_index'
COUNTER = 'ParquetColumnIndexRowsFiltered'


def read(path):
    return json.loads(path.read_text())


def launch(reference, spark_image):
    """Run Trino and the Python reader on one isolated loopback network."""
    engine = read(HERE.parents[1]/'config/engines/trino.json')
    output = reference/'trino-page-index'
    etc = output/'etc'
    (etc/'catalog').mkdir(parents=True)
    server = dict(engine['server'], **{
        'coordinator':'true', 'node-scheduler.include-coordinator':'true',
        'discovery.uri':'http://localhost:8080', 'query.max-memory-per-node':'768MB',
        'memory.heap-headroom-per-node':'512MB', 'task.concurrency':'2', 'task.max-worker-threads':'3'})
    catalog = {k:v for k,v in engine['catalog'].items() if not k.startswith(('fs.gcs.', 'gcs.'))}
    catalog.update({'iceberg.rest-catalog.uri':'http://127.0.0.1:8181',
                    'fs.local.enabled':'true', 'local.location':'/tmp'})
    for file, props in [('config.properties',server), ('catalog/bench.properties',catalog)]:
        (etc/file).write_text(''.join(f'{k}={v}\n' for k,v in props.items()))
    (etc/'node.properties').write_text(
        'node.environment=benchmark\nnode.internal-address=127.0.0.1\nnode.data-dir=/tmp/trino\n')
    (etc/'jvm.config').write_text('-server\n-Xmx2G\n-XX:+UseG1GC\n-XX:ActiveProcessorCount=3\n')
    (etc/'log.properties').write_text('io.trino=INFO\n')
    write(output/'plan.json', dict(image=engine['image'], version=engine['version'], cpus=3,
          memory='4g', spark=read(reference/'manifest.json'), concurrency=1, profiling=False,
          sink='Distributed SHA256 fingerprint included in timing', cache='Local OS cache uncontrolled'))
    name = 'sparkbench-pages-' + uuid.uuid4().hex[:12]
    print('Local Trino diagnostics:', output, flush=True)
    # Iceberg absolute file:/data/... paths resolve relative to Trino's local.location.
    subprocess.run(['docker','run','--rm','-d','--name',name,'--cpus=3','--memory=4g',
                    '--network=none','--hostname=localhost','-v',f'{etc}:/etc/trino:ro',
                    '-v',f'{reference.parent}/warehouse:/tmp/data/warehouse:ro',engine['image']],
                   stdout=subprocess.DEVNULL, check=True)
    try:
        script = f'/data/{reference.name}/runtime/trino_pages.py'
        with (output/'client.log').open('w') as log:
            subprocess.run(['docker','run','--rm','--network','container:'+name,
                            '--user',f'{os.getuid()}:{os.getgid()}', '-v',f'{reference.parent}:/data:ro',
                            '-v',f'{output}:/out','--entrypoint','python3',spark_image,script],
                           stdout=log, stderr=subprocess.STDOUT, check=True)
        if read(output/'status.json')['status'] != 'success':
            raise RuntimeError('Incomplete Trino page index check')
        print('Query  Run  Rows skipped  Input positions off/on  Input bytes off/on')
        for pair in read(output/'summary.json')['pairs']:
            off, on = pair['off'], pair['on']
            positions = f"{off['physicalInputPositions']}/{on['physicalInputPositions']}"
            print(f"{pair['query']:5}  {pair['repetition']:3}  {pair['rowsSkipped']:12}  "
                  f"{positions:22}  {off['physicalInputBytes']}/{on['physicalInputBytes']}")
    finally:
        with (output/'server.log').open('w') as log:
            subprocess.run(['docker','logs',name], stdout=log, stderr=subprocess.STDOUT)
        subprocess.run(['docker','rm','-f',name], stdout=subprocess.DEVNULL, check=True)


def catalog_handler(table, location, metadata):
    """Expose just the pinned HadoopCatalog table via read-only Iceberg REST."""
    return read_only_catalog({('events', table): (location, metadata)})


def read_only_catalog(tables):
    routes = {'/v1/config': dict(defaults={}, overrides={})}
    reports = set()
    for (namespace, table), (location, metadata) in tables.items():
        base = '/v1/namespaces/' + namespace
        path = base + '/tables/' + table
        routes[base] = dict(namespace=[namespace], properties={})
        routes[path] = {'metadata-location':location.as_uri(), 'metadata':metadata}
        reports.add(path + '/metrics')

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            route = urllib.parse.urlsplit(self.path).path
            if route not in routes:
                self.send_error(404)
                return
            body = json.dumps(routes[route]).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            # Acknowledge the optional Iceberg scan report. No catalog writes.
            if self.path not in reports:
                self.send_error(405)
                return
            self.send_response(204)
            self.end_headers()

    return Handler


def scan_metrics(result, stats):
    counts = [op['connectorMetrics'][COUNTER]['total'] for op in stats['operatorSummaries']
              if COUNTER in op.get('connectorMetrics', {})]
    # Trino omits this metric when no rows are skipped, including with the index off.
    return dict(queryId=result['id'], fingerprint=trino['fingerprint'](result['rows'][0]),
                executionTime=stats['executionTime'], wallSeconds=result['wallSeconds'],
                cpuTimeMillis=result['stats']['cpuTimeMillis'],
                physicalInputBytes=result['stats']['physicalInputBytes'],
                physicalInputPositions=stats['physicalInputPositions'],
                **{COUNTER:sum(counts) if counts else None})


def check_pair(qid, expected, off, on):
    if any(row['fingerprint'] != expected for row in (off, on)):
        raise RuntimeError(f'{qid} differs from the Spark reference')
    skipped = off['physicalInputPositions'] - on['physicalInputPositions']
    if off[COUNTER] not in (0, None) or off['physicalInputPositions'] <= 0:
        raise RuntimeError(f'{qid} invalid index-off baseline')
    if qid == 'Q52':
        if skipped or on[COUNTER] not in (0, None):
            raise RuntimeError('Q52 unexpectedly pruned pages on the unsorted control')
    elif skipped <= 0 or skipped != on[COUNTER]:
        raise RuntimeError(f'{qid} missing or inconsistent Parquet skipping evidence')
    return skipped


def compare(reference, output, clients, snapshot):
    rows = read(reference/'query-validation.json')
    baseline = read(reference/'manifest.json')['repetitions']
    counts = {r['query']:r['repetitions'] for r in read(reference/'summary.json').get('caseMedians', [])
              if r['table']=='map' and r['case']=='base'}
    pairs = []
    for qid in PAGE_IDS:
        repetitions = counts.get(qid, baseline)
        validations = [row for row in rows if row['query'] == qid and row['validation'] == 'exact'
                       and row['case'] == 'base' and row['table'] == 'map']
        if len(validations) != repetitions or len({tuple(v['fingerprint']) for v in validations}) != 1:
            raise RuntimeError('Missing or inconsistent Spark reference for ' + qid)
        expected = validations[0]['fingerprint']
        sql = trino['translate']((reference/(qid+'-map-base.sql')).read_text(), snapshot)
        sink = trino['fingerprint_sql'](sql, clients['off'].describe(sql))
        (output/(qid+'.sql')).write_text(sql+';\n')
        (output/(qid+'-sink.sql')).write_text(sink+';\n')
        for rep in range(1, repetitions+1):
            order = ['off','on'] if rep % 2 else ['on','off']
            pair = dict(query=qid, repetition=rep, order=order, expected=expected)
            for mode in order:
                client = clients[mode]
                result = client.execute(sink)
                stats = client.request('GET', '/v1/query/'+result['id'])['queryStats']
                pair[mode] = scan_metrics(result, stats)
                write(output/f'{qid}-{rep}-{mode}.json', pair[mode])
            pair['rowsSkipped'] = check_pair(qid, expected, pair['off'], pair['on'])
            pairs.append(pair)
    return pairs


def check_snapshot(reference, output):
    state = read(reference.parent/'prepared.json')['tables']['map']
    snapshot = state['snapshot']
    if (read(reference/'status.json')['status'] != 'success' or
            read(reference/'summary.json')['snapshots']['map'] != snapshot or
            not re.fullmatch(r'bench\.events\.[a-z_][a-z0-9_]*', state['table'])):
        raise RuntimeError('Expected a successful pinned analytics MAP reference')
    table = state['table'].split('.')[-1]
    folder = reference.parent/'warehouse/events'/table/'metadata'
    hint = folder/'version-hint.text'
    version = int(hint.read_text())
    location = folder/f'v{version}.metadata.json'
    metadata = read(location)
    if (metadata['current-snapshot-id'] != snapshot or
            metadata['refs']['select_sorted']['snapshot-id'] != snapshot or
            metadata['refs']['benchmark_input']['snapshot-id'] != state['inputSnapshot']):
        raise RuntimeError('MAP snapshot or tags changed')
    handler = catalog_handler(table, location, metadata)
    with ThreadingHTTPServer(('127.0.0.1',8181), handler) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            clients = {mode:trino['Client']('http://127.0.0.1:8080', session={PROPERTY:value})
                       for mode, value in [('on','true'), ('off','false')]}
            client = clients['off']
            deadline = time.monotonic()+90
            while time.monotonic() < deadline:
                try:
                    info = client.request('GET', '/v1/info')
                    if not info['starting']:
                        break
                except (urllib.error.URLError, ConnectionError):
                    pass
                time.sleep(1)
            else:
                raise TimeoutError('Local Trino startup timed out')
            if info['nodeVersion']['version'] != read(output/'plan.json')['version']:
                raise RuntimeError('Unexpected Trino version')
            sessions = {k:c.execute(f"SHOW SESSION LIKE '{PROPERTY}'")['rows'] for k,c in clients.items()}
            write(output/'sessions.json', sessions)
            for mode, value in [('on','true'), ('off','false')]:
                if [r[:2] for r in sessions[mode]] != [[PROPERTY, value]]:
                    raise RuntimeError(f'Cannot verify {PROPERTY}={value}')
            refs = f"""SELECT snapshot_id FROM bench.events."{table}$refs" WHERE name='select_sorted'"""
            if client.execute(refs)['rows'] != [[snapshot]]:
                raise RuntimeError('Trino cannot see the pinned MAP snapshot')
            pairs = compare(reference, output, clients, snapshot)
            if int(hint.read_text()) != version or client.execute(refs)['rows'] != [[snapshot]]:
                raise RuntimeError('MAP metadata changed during comparison')
            write(output/'summary.json', dict(table=state['table'], snapshot=snapshot, pairs=pairs))
        finally:
            server.shutdown()


if __name__ == '__main__':
    dest = Path('/out')
    try:
        check_snapshot(HERE.parent, dest)
        write(dest/'status.json', dict(status='success'))
    except Exception as error:
        write(dest/'status.json', dict(status='failed', reason=str(error)[:1500]))
        raise

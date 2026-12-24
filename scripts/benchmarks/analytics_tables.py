"""One MAP generation, lossless layout projections and deterministic join inputs."""
import json
from contextlib import contextmanager
import shutil
from uuid import uuid4

HTTP = {
    'domain': ('http_request.url.domain', 'string'),
    'url': ('http_request.url.url_string', 'string'),
    'agent': ('http_request.user_agent', 'string'),
    'categories': ('http_request.url.categories', 'array<string>'),
    'headers': ('http_request.http_headers', 'array<struct<name:string,value:string>>'),
}
LOCAL_SIZES = ('smoke', 's', 'm')
LAYOUTS = ('map', 'nested', 'variant', 'mixed')
NAMES = dict(nested='events_nested', variant='events_variant', mixed='events_mixed',
             inventory='machine_inventory', history='machine_inventory_history',
             enrichment='event_enrichment', versions='enrichment_history',
             aligned='events_flat', domains='http_domains')
VERSION = 'analytics-v1'


def check_populations(report):
    """Reject degenerate inputs before timing the joins and set operations."""
    activity = report['halfHour']
    if not (min(activity['firstOnly'], activity['secondOnly'], activity['both']) > 0
            and activity['intersectAll'] > activity['both']
            and activity['exceptAll'] > activity['firstOnly']):
        raise RuntimeError('Q60/Q61 require unmatched machines on each side, matches and duplicates')
    chain = report['correlation']
    if not (chain['network'] > chain['withDns'] >= chain['ordered'] > chain['rapid'] > 0
            and chain['dnsOnly'] > 0):
        raise RuntimeError('Q14 requires missing lookups, unused lookups, rapid and delayed contacts')
    http = report['httpJoins']
    if not 0 < http['both'] < http['inventory'] < http['enrichment'] < http['total']:
        raise RuntimeError('Q31 requires selective inventory and enrichment joins')


def mixed_variant(path, dtype='string'):
    # OCSF paths are literal dotted keys in the VARIANT object.
    return f"""try_variant_get(extra,"$['{path}']",'{dtype}')"""


def project_http(mixed):
    """Move just the selected HTTP paths into native columns. Keep all other values."""
    fields, keys = [], []
    for field, (path, dtype) in HTTP.items():
        if mixed and field in ('agent', 'url'):
            continue
        keys.append("'"+path+"'")
        expression = f"element_at(attributes,'{path}')"
        if dtype != 'string':
            expression = f"from_json({expression},'{dtype}',map('mode','FAILFAST'))"
        fields.append(f"'{field}', {expression}")
    selected = "eventtype='http_activity'"
    skip = f"({selected} AND k IN ({','.join(keys)}))"
    if mixed:
        variant = f"k='metadata.extensions' OR ({selected} AND k='{HTTP['url'][0]}')"
        skip += ' OR ' + variant
    result = (f"map_filter(attributes,(k,v) -> NOT ({skip})) AS attributes, "
              f"CASE WHEN {selected} THEN named_struct({','.join(fields)}) END AS http")
    if mixed:
        result += f",ocsf_typed_attributes(eventtype,map_filter(attributes,(k,v) -> {variant})) AS extra"
    return result


def restore_map(mixed):
    pairs = []
    for field, (path, dtype) in HTTP.items():
        if mixed and field == 'agent':
            continue
        val = 'http.'+field if dtype == 'string' else f'to_json(http.{field})'
        if mixed and field == 'url':
            val = mixed_variant(path)
        pairs.append(f"'{path}',{val}")
    if mixed:
        pairs.append("'metadata.extensions',to_json(" + mixed_variant('metadata.extensions', 'variant') + ")")
    return f"map_concat(attributes,map_filter(map({','.join(pairs)}),(k,v) -> v IS NOT NULL))"


class Tables:
    rotating = False

    def table_name(self, key):
        namespace = self.map.rsplit('.', 1)[0]
        return self.map if key == 'map' else namespace + '.' + NAMES[key]

    def current(self, table):
        return int(self.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()[0])

    def verify_pins(self, state):
        keys = set(NAMES) | {'map'}
        if self.rotating:
            keys.difference_update(LAYOUTS[1:])
        if (state['version'] != VERSION or state['sourceFingerprint'] !=
                str(self.lib.dataset.Generator.inputFingerprint(self.c)) or
                set(state['tables']) != keys):
            raise RuntimeError('Incompatible analytics input')
        self.lib.dataset.Generator.verifyExistingInput(self.spark._jsparkSession, self.c)
        for key, entry in state['tables'].items():
            table = self.table_name(key)
            schema = json.loads(self.spark.table(table).schema.json())
            if entry['table'] != table or self.current(table) != entry['snapshot'] or entry['schema'] != schema:
                raise RuntimeError('Input snapshot changed: ' + table)
            tags = {'benchmark_input': entry['snapshot']}
            if key in LAYOUTS:
                if 'inputSnapshot' not in entry or entry['inputSnapshot'] == entry['snapshot']:
                    raise RuntimeError('Missing distinct sort baseline: ' + table)
                tags['benchmark_input'] = entry['inputSnapshot']
                tags['select_sorted'] = entry['snapshot']
            for tag, expected in tags.items():
                ref = self.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='{tag}'").first()
                if not ref or ref[0] != expected:
                    raise RuntimeError(f'Missing or changed {tag} tag: {table}')
        self.views = {key: f"{e['table']} VERSION AS OF {int(e['snapshot'])}"
                      for key,e in state['tables'].items()}

    def sort_events(self, key, entry):
        table = entry['table']
        order = self.c.eventSortOrder()
        limit = int(self.c.get('dataset.analytics.pageRows', '0'))
        if limit:
            self.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('write.parquet.page-row-limit'='{limit}')")
            entry['pageRowLimit'] = limit
        self.sql(f'ALTER TABLE {table} WRITE ORDERED BY {order}')
        # Use the same rewrite SQL and sort keys as the distributed benchmark.
        config = getattr(self.c, 'with')('catalog.table', table.split('.')[-1])
        config = getattr(config, 'with')('compaction.rewrite-all', 'true')
        statement = self.lib.benchmarks.Compaction.compactionSql(config)
        (self.root / f'sort-{key}.sql').write_text(statement + ';\n')
        result = self.measured('sort-'+key, lambda: self.sql(statement).collect())
        if not result or any(r.asDict().get('failed_data_files_count', 0) for r in result):
            raise RuntimeError('Sort rewrite failed for ' + table)
        snapshot = self.current(table)
        stats = self.stats(table)
        if snapshot == entry['snapshot'] or stats['rows'] != entry['stats']['rows']:
            raise RuntimeError('Expected a new sorted snapshot with the same row count: ' + table)
        self.views[key] = f'{table} VERSION AS OF {snapshot}'
        inversions = (None if getattr(self.args, 'skip_verification', False)
                      else self.verify_order(self.views[key], table, stats))
        entry.update(inputSnapshot=entry['snapshot'], inputStats=entry['stats'],
                     snapshot=snapshot, stats=stats, sortOrder=order, inversions=inversions,
                     procedure=[r.asDict() for r in result])

    def verify_order(self, view, table, stats):
        # Inspect physical row positions. A declared sort order alone cannot prove
        # that a writer actually sorted the Parquet files.
        check = self.sql(f"""WITH records AS (
              SELECT _file path, _pos pos, struct(eventtype,cid,sid,eventtime) keys
              FROM {view}),
            pairs AS (SELECT keys,lag(keys) OVER (PARTITION BY path ORDER BY pos) prev FROM records)
            SELECT count(*) rows, count_if(prev > keys) inversions FROM pairs""").first()
        if check.rows != stats['rows'] or check.inversions:
            raise RuntimeError('Incorrect physical sort order: ' + table)
        return check.inversions

    def scalar_fields(self):
        return ','.join(self.shared.ident(k) for k in self.spark.table(self.map).columns if k != 'attributes')

    def logical_digest(self, key, view):
        attrs = 'attributes' if key == 'map' else restore_map(key == 'mixed')
        digest = ('ocsf_variant_digest(to_json(attributes))' if key == 'variant'
                  else f'ocsf_typed_map_digest(eventtype,{attrs})')
        return self.consume(self.sql(f'SELECT {self.scalar_fields()},{digest} FROM {view}'))['fingerprint']

    @contextmanager
    def temporary_layout(self, key, state):
        """One run-owned layout at a time. Never reuse or drop an existing table."""
        if not self.rotating or key not in LAYOUTS[1:] or self.spark.conf.get(
                'spark.sql.catalog.bench.type') != 'hadoop':
            raise ValueError('Temporary representations require the local rotating runner')
        if shutil.disk_usage(self.root).free < state['tables']['map']['stats']['bytes'] * 2:
            raise RuntimeError('Insufficient free space for a derived layout and Spark scratch files')
        # A layout conversion still needs a reference. Compute it once from the
        # pinned sorted MAP only if this run actually requests a derived layout.
        if state.get('sortFingerprint') == 'skipped' and 'inputFingerprint' not in state:
            state['inputFingerprint'] = self.logical_digest('map', self.views['map'])
            self.save('sorted-map-fingerprint.json', dict(
                snapshot=state['tables']['map']['snapshot'], fingerprint=state['inputFingerprint']))
        name = self.table_name(key)+'_tmp_'+uuid4().hex
        attrs = ('ocsf_typed_attributes(eventtype,attributes) AS attributes' if key == 'variant'
                 else project_http(key == 'mixed'))
        fmt = 3 if key in ('variant','mixed') else 2
        query = f"SELECT {self.scalar_fields()},{attrs} FROM {self.views['map']}"
        target = self.c.number('compaction.target-file-size-bytes')
        order = self.c.eventSortOrder()
        # The input is already customer-bucketed. Sort each output partition
        # on write and verify actual Parquet positions before timing reads.
        ddl = f"""CREATE TABLE {name} USING iceberg PARTITIONED BY ({state['partitioning']})
            TBLPROPERTIES ('format-version'='{fmt}', 'write.distribution-mode'='none',
              'write.parquet.compression-codec'='zstd','write.metadata.metrics.default'='full',
              'write.target-file-size-bytes'='{target}', 'gc.enabled'='true')
            AS {query} WHERE false"""
        self.sql(ddl).collect()
        try:
            self.sql(f'ALTER TABLE {name} WRITE ORDERED BY {order}')
            write = f'INSERT INTO {name} {query}'
            (self.root/f'prepare-{key}.sql').write_text(ddl+';\n'+f'ALTER TABLE {name} WRITE ORDERED BY {order};\n'+write+';\n')
            self.write_layout(key, write)
            snapshot = self.current(name)
            table = f'{name} VERSION AS OF {snapshot}'
            stats = self.stats(name)
            self.verify_order(table, name, stats)
            actual = self.logical_digest(key, table)
            if actual != state['inputFingerprint']:
                raise RuntimeError('Temporary layout differs from the original MAP')
            self.save('layout-'+key+'.json', dict(table=name, snapshot=snapshot, stats=stats,
                      logicalFingerprint=actual, sortOrder=order, inversions=0, temporary=True,
                      sourceSnapshot=state['tables']['map']['snapshot']))
            yield table
            if self.current(name) != snapshot:
                raise RuntimeError('Temporary layout changed during queries')
        finally:
            self.sql(f'DROP TABLE {name} PURGE').collect()

    def generate_source(self):
        manifest = self.prepared.with_name('generated.json')
        if manifest.exists() or self.prepared.exists() or self.spark.catalog.tableExists(self.map):
            raise RuntimeError('Generation requires a fresh input')
        self.measured('generate-map', lambda: self.lib.dataset.Generator.prepare(
            self.spark._jsparkSession, self.c))
        source = self.current(self.map)
        generator = self.lib.dataset.Generator
        generator.verifyExistingInput(self.spark._jsparkSession, self.c)
        with manifest.open('x') as out:
            json.dump(dict(table=self.map, snapshot=source, stats=self.stats(self.map),
                           sessions=generator.generatedIndices(self.spark._jsparkSession, self.c, source),
                           sourceFingerprint=str(generator.inputFingerprint(self.c))), out, indent=2)

    def prepare_tables(self):
        if self.prepared.exists() or any(self.spark.catalog.tableExists(self.table_name(k)) for k in NAMES):
            raise RuntimeError('Choose a fresh warehouse for analytics preparation')
        manifest = self.prepared.with_name('generated.json')
        if not manifest.exists():
            self.generate_source()
        entry = json.loads(manifest.read_text())
        fingerprint = str(self.lib.dataset.Generator.inputFingerprint(self.c))
        if entry['table'] != self.map or entry['sourceFingerprint'] != fingerprint:
            raise RuntimeError('Source contract differs from the generated table')
        self.lib.dataset.Generator.verifyExistingInput(self.spark._jsparkSession, self.c)
        source = self.current(self.map)
        tag = self.sql(f"SELECT snapshot_id FROM {self.map}.refs WHERE name='benchmark_input'").first()
        if not tag or tag[0] != source or entry['snapshot'] != source:
            raise RuntimeError('Source is not at the generated benchmark_input')
        sessions = self.lib.dataset.Generator.generatedIndices(self.spark._jsparkSession, self.c, source)
        if sessions != entry['sessions'] or self.stats(self.map) != entry['stats']:
            raise RuntimeError('Generated row or session inventory changed')
        state = dict(version=VERSION, sourceFingerprint=fingerprint, sessions=sessions, tables={},
                     rotateLayouts=self.rotating)
        self.views = {}

        def pin(key, table):
            snapshot = self.current(table)
            self.views[key] = f'{table} VERSION AS OF {snapshot}'
            state['tables'][key] = dict(table=table, snapshot=snapshot, stats=self.stats(table),
                                        schema=json.loads(self.spark.table(table).schema.json()))

        pin('map', self.map)
        buckets = self.c.integer('dataset.buckets')
        spec = self.lib.dataset.Generator.partitioning(self.c)
        state['partitioning'] = spec
        aligned = f'bucket({buckets},eventid)'

        def create(key, query, partition=None):
            name = self.table_name(key)
            fmt = 3 if key in ('variant','mixed') else 2
            ddl = f'CREATE TABLE {name} USING iceberg '
            if partition:
                ddl += f'PARTITIONED BY ({partition}) '
            ddl += (f"TBLPROPERTIES ('format-version'='{fmt}', 'benchmark.source.snapshot'='{source}',"
                    f"'benchmark.input.fingerprint'='{fingerprint}', 'benchmark.layout'='{VERSION}.{key}',"
                    "'write.parquet.compression-codec'='zstd','write.metadata.metrics.default'='full',"
                    f"'write.target-file-size-bytes'='{self.c.number('dataset.fileBytes')}',"
                    "'gc.enabled'='false') AS " + query)
            self.measured('prepare-'+key, lambda: self.sql(ddl).collect())
            pin(key, name)

        events = self.views['map']
        scalar = self.scalar_fields()
        layouts = ('map',) if self.rotating else LAYOUTS
        for key in layouts[1:]:
            attrs = ('ocsf_typed_attributes(eventtype,attributes) AS attributes' if key == 'variant'
                     else project_http(key == 'mixed'))
            create(key, f'SELECT {scalar},{attrs} FROM {events}', spec)
        skip = getattr(self.args, 'skip_verification', False)
        skip_hash = getattr(self.args, 'skip_sort_fingerprint', False)
        if skip_hash:
            state['sortFingerprint'] = 'skipped'
        if not skip and not skip_hash:
            state['inputFingerprint'] = self.logical_digest('map', events)
            state['logicalFingerprints'] = {}
        for key in layouts:
            self.sort_events(key, state['tables'][key])
            if not skip and not skip_hash:
                digest = self.logical_digest(key, self.views[key])
                if digest != state['inputFingerprint']:
                    raise RuntimeError('Logical event mismatch for '+key)
                state['logicalFingerprints'][key] = digest
        self.build_dimensions(create, aligned, scalar)
        if skip:
            state['verification'] = 'skipped'
            state['distribution'] = dict(rows=state['tables']['map']['stats']['rows'],
                                         httpJoins=dict(region=self.critical_region()))
        else:
            state['distribution'] = self.validate_tables()
        for key, entry in state['tables'].items():
            if self.current(entry['table']) != entry['snapshot']:
                raise RuntimeError('Snapshot changed during preparation')
            if key != 'map':
                baseline = entry.get('inputSnapshot', entry['snapshot'])
                self.sql(f"ALTER TABLE {entry['table']} CREATE TAG benchmark_input AS OF VERSION {baseline}")
            if key in LAYOUTS:
                self.sql(f"ALTER TABLE {entry['table']} CREATE TAG select_sorted AS OF VERSION {entry['snapshot']}")
        with self.prepared.open('x') as out:
            json.dump(state, out, indent=2, default=str)

    def build_dimensions(self, create, aligned, scalar):
        events = self.views['map']
        fleet = json.loads(self.lib.dataset.Identities(self.c).fleetJson())
        self.spark.createDataFrame(fleet, 'cid string, sid string, hostname string').createOrReplaceTempView('fleet')
        create('inventory', """SELECT *, concat('dept-',pmod(xxhash64(sid),12)) department,
               concat('r',pmod(xxhash64(cid),4)) region, pmod(xxhash64(sid,1),100) risk_score,
               pmod(xxhash64(sid,2),5)=0 is_critical FROM fleet""")
        hour = self.c.get('dataset.hour').replace('T',' ').replace('Z','')
        create('history', f"""SELECT cid,sid,if(i=0,department,concat(department,'-new')) department,
               timestamp '{hour}' + i * INTERVAL 30 MINUTES valid_from,
               timestamp '{hour}' + (i+1) * INTERVAL 30 MINUTES valid_until
               FROM {self.views['inventory']} CROSS JOIN (SELECT explode(array(0,1)) i)""")
        create('enrichment', f"""SELECT eventid, pmod(xxhash64(eventid,1),100) risk_score,
               CASE WHEN pmod(xxhash64(eventid,2),10)<8 THEN 'common'
               ELSE concat('rare-',pmod(xxhash64(eventid,3),64)) END classification
               FROM {events} WHERE pmod(xxhash64(eventid),5)<>0""", aligned)
        create('versions', f"""SELECT eventid,version, risk_score + version - 1 risk_score
               FROM {self.views['enrichment']}
               LATERAL VIEW explode(if(pmod(xxhash64(eventid,4),2)=0,array(1,2),array(1))) v AS version""")
        create('aligned', f'SELECT {scalar} FROM {events}', aligned)
        create('domains', f"""SELECT DISTINCT element_at(attributes,'http_request.url.domain') domain
               FROM {events} WHERE eventtype='http_activity'""")

    def critical_region(self):
        region = self.sql(f"""SELECT m.region,count(*) n FROM {self.views['inventory']} m JOIN {self.views['map']} e
            ON e.cid=m.cid AND e.sid=m.sid WHERE m.is_critical GROUP BY m.region ORDER BY n DESC,m.region LIMIT 1""").first()
        if not region:
            raise RuntimeError('No matching critical machine for Q24')
        return region['region']

    def validate_tables(self):
        t = self.views
        events = t['map']
        def one(query):
            return self.sql(query).first().asDict()
        report = one(f"""SELECT count(*) rows, count(distinct cid) customers, count(distinct sid) machines,
            count(distinct eventid) ids,min(eventtime) earliest,max(eventtime) latest FROM {events}""")
        report['classes'] = {r[0]:r[1] for r in self.sql(
            f'SELECT eventtype,count(*) FROM {events} GROUP BY eventtype').collect()}
        hour = self.c.get('dataset.hour').replace('T',' ').replace('Z','')
        report['halfHour'] = one(f"""WITH machines AS (
            SELECT cid,sid,count_if(eventtime < timestamp '{hour}' + INTERVAL 30 MINUTES) a,
                   count_if(eventtime >= timestamp '{hour}' + INTERVAL 30 MINUTES) b
            FROM {events} GROUP BY cid,sid)
            SELECT count_if(b=0) firstOnly,count_if(a=0) secondOnly,count_if(a>0 AND b>0) both,
                   sum(least(a,b)) intersectAll,sum(greatest(a-b,0)) exceptAll FROM machines""")
        # A single conditional aggregate independently checks the three-way join.
        report['correlation'] = one(f"""WITH identities AS (
            SELECT cid,sid,if(eventtype='process_activity',process__pid,actor__process__pid) pid,
                   min(if(eventtype='process_activity',eventtime,null)) launched,
                   min(if(eventtype='dns_activity',eventtime,null)) resolved,
                   min(if(eventtype='network_activity',eventtime,null)) contacted
            FROM {events} WHERE (eventtype='process_activity' AND activity_id=1)
              OR eventtype IN ('dns_activity','network_activity') GROUP BY 1,2,3),
            stages AS (SELECT *,contacted>=launched network,
                   resolved>=launched AND contacted>=resolved
                   AND contacted<launched + INTERVAL 5 MINUTES in_window FROM identities)
            SELECT count_if(network) network,count_if(network AND resolved IS NOT NULL) withDns,
                   count_if(resolved IS NOT NULL AND contacted IS NULL) dnsOnly,
                   count_if(in_window) ordered,
                   count_if(in_window AND contacted<=resolved + INTERVAL 1 SECOND) rapid FROM stages""")
        region = self.critical_region()
        report['httpJoins'] = one(f"""SELECT count(*) total,count(m.sid) inventory,
            count(x.eventid) enrichment,count_if(m.sid IS NOT NULL AND x.eventid IS NOT NULL) both
            FROM {events} e LEFT JOIN {t['inventory']} m ON e.sid=m.sid AND e.cid=m.cid
            AND m.is_critical AND m.region={self.shared.literal(region)}
            LEFT JOIN {t['enrichment']} x ON x.eventid=e.eventid WHERE e.eventtype='http_activity'""")
        report['httpJoins']['region'] = region
        check_populations(report)
        report['customersByVolume'] = [r[0] for r in self.sql(
            f'SELECT count(*) n FROM {events} GROUP BY cid ORDER BY n').collect()]
        report['partitions'] = [r.asDict(recursive=True) for r in self.sql(f"""SELECT partition,count(*) files,
            sum(file_size_in_bytes) bytes,sum(record_count) rows FROM {self.map}.files
            GROUP BY partition ORDER BY partition""").collect()]
        headers = "http.headers"
        if self.rotating:
            path, dtype = HTTP['headers']
            headers = f"from_json(element_at(attributes,'{path}'),'{dtype}',map('mode','FAILFAST'))"
        report['headers'] = one(f"""SELECT count_if(h is null) missing,
            count_if(size(h)=0) empty, max(size(h)) longest FROM (
              SELECT {headers} h FROM {t.get('nested',events)} WHERE eventtype='http_activity')""")
        report['enrichment'] = one(f"""SELECT count(*) rows,count(distinct eventid) ids
            FROM {t['enrichment']}""")
        report['inventory'] = one(f"SELECT count(*) rows,count(distinct sid) machines FROM {t['inventory']}")
        report['missingMachines'] = one(f"""SELECT count(*) n FROM {events} e
            LEFT ANTI JOIN {t['inventory']} m ON e.cid=m.cid AND e.sid=m.sid""")['n']
        report['networkPorts'] = {str(r[0]):r[1] for r in self.sql(f"""SELECT dst_endpoint__port,count(*)
            FROM {events} WHERE eventtype='network_activity' GROUP BY dst_endpoint__port""").collect()}
        report['references'] = one(f"""WITH findings AS (
            SELECT cid,sid,element_at(from_json(element_at(attributes,'finding_info.related_events'),
            'array<struct<uid:string>>'),1).uid uid FROM {events}
            WHERE eventtype IN ('detection_finding','vulnerability_finding'))
            SELECT count(*) total,count(e.eventid) linked FROM findings f LEFT JOIN {events} e
            ON f.cid=e.cid AND f.sid=e.sid AND f.uid=e.eventid AND e.eventtype='process_activity' AND e.activity_id=1""")
        enrich = report['enrichment']
        fleet = report['inventory']
        if not (report['rows'] == report['ids'] and len(report['classes']) == 14
                and report['missingMachines'] == 0 and len(report['networkPorts']) > 1
                and report['headers']['missing'] and report['headers']['empty'] and report['headers']['longest'] > 1
                and 0 < enrich['rows'] == enrich['ids'] < report['rows']
                and fleet['rows'] == fleet['machines'] == self.c.integer('dataset.customers') * self.c.integer('dataset.systemsPerCustomer')
                and report['references']['total'] == report['references']['linked'] > 0):
            raise RuntimeError('Invalid event, inventory, enrichment or finding keys')
        return report

"""Opt-in variants on the pinned local analytics inputs. No SQL runs during timing here."""
from collections import Counter
import csv
import json
import re
from urllib.parse import urlsplit

from analytics_tables import HTTP
from analytics_timing import PHASES

# One basis point is 0.01 percent. Use integer counts for the bounded fixture.
BASIS_POINTS = (0, 1, 10, 100, 1000, 10000)
DENSITIES = (1, 10, 50, 100)


def sweep_ranges(ids):
    """Central, unsorted event-ID intervals. The empty interval has two distinct bounds."""
    keys = sorted(ids)
    if len(keys) < 10000 or len(set(keys)) != len(keys):
        raise ValueError('Selectivity sweep requires at least 10,000 distinct event IDs')
    for bp in BASIS_POINTS:
        size = len(keys) * bp // 10000
        start = (len(keys) - size) // 2
        if size:
            yield bp, keys[start], keys[start+size-1], keys[start:start+size]
        else:
            yield bp, keys[start-1], keys[start], []


def page_geometry(groups, locations):
    """Verify alignment using both MAP offset indexes, including file-relative row positions."""
    pages, cutoffs, sizes = {}, {}, {}
    for group in groups:
        path, first = group['path'], group['first']
        if first != sizes.get(path, 0):
            raise ValueError('Discontinuous row groups')
        sizes[path] = first + group['rows']
        columns = group['payloadPages']
        if set(columns) != {'key','value'} or len(columns['key']) != len(columns['value']):
            raise ValueError('Missing or unaligned MAP indexes')
        for key, value in zip(columns['key'], columns['value']):
            start, end = value['first'], value['end']
            if (start != first or end <= start or end > sizes[path] or
                    (key['first'],key['end']) != (start,end)):
                raise ValueError('Unaligned MAP page boundaries')
            pages[path,start] = dict(first=start, end=end, keyBytes=key['bytes'], valueBytes=value['bytes'])
            # Only complete 100-row pages in a contiguous prefix enter the density test.
            if start == cutoffs.get(path, 0) and end-start == 100:
                cutoffs[path] = end
            first = end
        if first != sizes[path]:
            raise ValueError('Incomplete MAP offset index')
    by_position = {(path,i): (path,start) for (path,start),page in pages.items()
                   for i in range(start,page['end'])}
    if set(locations.values()) != by_position.keys() or len(locations) != len(by_position):
        raise ValueError('Pinned row positions disagree with MAP page ranges')
    if sum(cutoffs.values()) < 200:
        raise ValueError('Expected multiple complete 100-row MAP pages')
    return pages, cutoffs, {eid:by_position[pos] for eid,pos in locations.items()}


def coverage(ids, pages, mapping):
    selected = {mapping[eid] for eid in ids}
    return dict(matches=len(ids), matchingFiles=len({path for path,_ in selected}),
                matchingMapPages=len(selected),
                rowsInMatchingPages=sum(pages[k]['end']-pages[k]['first'] for k in selected),
                keyPageBytes=sum(pages[k]['keyBytes'] for k in selected),
                valuePageBytes=sum(pages[k]['valueBytes'] for k in selected))


def density_filters(locations, cutoffs, literal):
    # _pos is file-relative. Only include full, verified prefixes of each file.
    limits = 'CASE _file ' + ' '.join(f'WHEN {literal(k)} THEN {n}' for k,n in sorted(cutoffs.items()))
    for density in DENSITIES:
        ids = [eid for eid,(path,pos) in locations.items()
               if pos < cutoffs.get(path,0) and pos % 100 < density]
        if len(ids) != sum(cutoffs.values()) // 100 * density:
            raise ValueError('Unexpected number of rows per MAP page')
        yield density, f'_pos < ({limits} ELSE 0 END) AND pmod(_pos,100)<{density}', ids


def regex_order(events, literal, command):
    pattern = r'(?i)([a-z0-9_]+[.])+(exe|dll|so)|--?[a-z]'
    regex = re.compile(pattern)
    hits = [e for e in events if regex.search(e.process__cmd_line if e.process__cmd_line is not None
                                            else e.actor__process__cmd_line or '')]
    counts = Counter((e.activity_id,e.severity_id) for e in hits)
    if not counts:
        raise ValueError('Need matching commands to compare predicate order')
    pair = min(counts, key=lambda k: (abs(counts[k]-len(events)*0.005), k))
    cheap = f'activity_id={pair[0]} AND severity_id={pair[1]}'
    expensive = f'{command} RLIKE {literal(pattern)}'
    expected = [(e.eventid,) for e in hits if (e.activity_id,e.severity_id) == pair]
    return cheap, expensive, expected


def selective_cases(app, params, ref):
    source, literal = params['map'], app.shared.literal
    events = {e.eventid:e for e in ref.events}
    pages, limits, mapping = app.geometry
    app.save('payload-geometry.json', dict(completePagePrefixes=limits, totalPages=len(pages),
             description='Offset index estimates for matching rows. Excludes dictionary pages and read-ahead.'))
    projections = {
        'keys': ('eventid', lambda e: (e.eventid,)),
        'map': ('eventid,'+params['attribute_payload']+' AS attributes', lambda e: (e.eventid,e.attributes)),
        'wide': (params['wide_fields'], lambda e: e[:-len(HTTP)])}

    def variants(name, where, ids, widths):
        stats = coverage(ids, pages, mapping)
        for width in widths:
            fields, project = projections[width]
            case = name+'-'+width
            number = 9 if width == 'keys' else 10
            ref.expected[number,case] = [project(events[k]) for k in ids]
            yield f'Q{number:02}', 'map', case, f'SELECT {fields} FROM {source} WHERE {where}', stats

    for bp, low, high, ids in sweep_ranges(events):
        left, right = ('>=','<=') if bp else ('>','<')
        where = f'eventid {left} {literal(low)} AND eventid {right} {literal(high)}'
        yield from variants(f'sweep-{bp}bp', where, ids, projections)
    for n, where, ids in density_filters(app.locations, limits, literal):
        yield from variants(f'per-page-{n}', where, ids, ('keys','map'))

    # Same payload and cardinality as Q51, spread over unsorted event IDs.
    window = [row[0] for row in ref.expected[51]]
    control = [row[0] for row in ref.expected[52,'payload']]
    if len(window) != len(control) or len({mapping[k] for k in window}) >= len({mapping[k] for k in control}):
        raise ValueError('Expected a more scattered control with equal cardinality')
    app.save('payload-locality.json', dict(clustered=coverage(window,pages,mapping),
                                         scattered=coverage(control,pages,mapping)))
    sql = ("SELECT eventid,to_json(map_from_entries(array_sort(map_entries(attributes)))) payload "
           f"FROM {source} WHERE eventid>={params['page_low']} AND eventid<{params['page_high']}")
    yield 'Q52', 'map', 'payload', sql, coverage(control,pages,mapping)

    latest = [events[r[1]] for r in ref.expected[19]]
    if len(latest) != 100:
        raise ValueError('Need 100 events for Top N')
    for name in ('keys','wide'):
        fields = 'eventid,eventtime' if name == 'keys' else params['wide_fields']
        ref.expected[19,name] = [(e.eventid,e.eventtime) if name == 'keys' else e[:-len(HTTP)] for e in latest]
        sql = (f"SELECT {fields} FROM {source} WHERE cid={params['customer']} "
               "ORDER BY eventtime DESC,eventid ASC LIMIT 100")
        yield 'Q19', 'map', name, sql, coverage([e.eventid for e in latest],pages,mapping)

    cheap, expensive, rows = regex_order(ref.events, literal, params['command'])
    for name, predicates in [('scalar-first',(cheap,expensive)), ('regex-first',(expensive,cheap))]:
        ref.expected[8,name] = rows
        sql = f"SELECT eventid FROM {source} WHERE " + ' AND '.join(predicates)
        yield 'Q08', 'map', name, sql, dict(matches=len(rows))


def nested_cases(params, ref, layouts):
    """Compare Q35's one leaf to the entire HTTP projection and a repeated child."""
    http = [e for e in ref.events if e.eventtype == 'http_activity']
    def encode(text, names=False):
        if text is None:
            return None
        values = json.loads(text)
        if names:
            values = [h['name'] for h in values]
        return json.dumps(values, separators=(',',':'), ensure_ascii=False)

    ref.expected[35,'http'] = [(e.eventid,e.domain,e.agent,e.url,encode(e.categories),encode(e.headers))
                               for e in http]
    ref.expected[35,'names'] = [(e.eventid,encode(e.headers,True)) for e in http]
    ref.expected[35,'headers'] = [(e.eventid,encode(e.headers)) for e in http]
    for layout, fields in layouts:
        for case, expr in [('http','{domain},{agent},{url},to_json({categories}),to_json({headers})'),
                           ('names','to_json({headers}.name)' if layout in ('nested','mixed')
                            else 'to_json(transform({headers},h -> h.name))'),
                           ('headers','to_json({headers})')]:
            sql = f"SELECT eventid,{expr.format(**fields)} FROM {params[layout]} WHERE eventtype='http_activity'"
            yield 'Q35', layout, case, sql, dict(matches=len(http))


def consumed_execution(dataset, collected):
    """Read the actual Spark 4.1 execution after the action, without rerunning SQL."""
    if collected:
        return dataset.queryExecution()
    # Dataset.javaRDD materializes a separate QueryExecution with row conversion.
    # Its accumulators belong to that execution, not Dataset.queryExecution().
    field = dataset.getClass().getDeclaredField('rddQueryExecution')
    field.setAccessible(True)
    execution = field.get(dataset)
    if execution is None:
        raise RuntimeError('Missing executed Spark 4.1 RDD plan')
    return execution


def comet_metrics(node):
    values = {}
    metrics = node.metrics()
    for key in ('output_rows','bytes_scanned','num_splits','elapsed_compute'):
        metric = metrics.get(key)
        if metric.isDefined():
            values[key] = int(metric.get().value())
    return values


def physical_evidence(root):
    """Count distinct Spark plan nodes, including scans in pruning subqueries."""
    scans, seen, operators = [], set(), Counter()
    comet = []

    def walk(node, in_subquery):
        plan_id = node.id()
        if plan_id in seen:
            return
        seen.add(plan_id)
        kind = node.getClass().getSimpleName()
        operators[kind] += 1
        if kind.startswith('Comet'):
            metrics = comet_metrics(node)
            comet.append(dict(operator=kind, metrics=metrics))
            if kind == 'CometIcebergNativeScanExec':
                schema = node.originalPlan().scan().readSchema()
                scans.append(dict(operator=kind, readSchema=schema.simpleString(), columnar=node.supportsColumnar(),
                                  subquery=in_subquery, metrics=metrics,
                                  nativeScanExecuted=any(metrics.get(k,0)>0 for k in
                                                         ('output_rows','bytes_scanned','num_splits'))))
        if kind in ('BatchScanExec','FileSourceScanExec'):
            schema = node.scan().readSchema() if kind == 'BatchScanExec' else node.requiredSchema()
            scans.append(dict(operator=kind, readSchema=schema.simpleString(),
                              columnar=node.supportsColumnar(), subquery=in_subquery))
        # A broadcast reused by the join can be built inside a runtime filter.
        # Its underlying scan is then absent from the ordinary children.
        for nodes, nested in ((node.children(), in_subquery), (node.subqueries(), True)):
            children = nodes.iterator()
            while children.hasNext():
                walk(children.next(), nested)

    walk(root, False)
    aggregates = ('HashAggregateExec', 'ObjectHashAggregateExec', 'SortAggregateExec', 'CometHashAggregateExec')
    return scans, dict(aggregateNodes=sum(operators[k] for k in aggregates),
                       unionNodes=operators['UnionExec']+operators['CometUnionExec'],
                       windowNodes=operators['WindowExec']+operators['CometWindowExec'],
                       sortNodes=operators['SortExec']+operators['CometSortExec'],
                       shuffleExchanges=operators['ShuffleExchangeExec']+operators['CometShuffleExchangeExec'],
                       **(dict(cometOperators=comet) if comet else {}),
                       subqueryScans=sum(s['subquery'] for s in scans),
                       reusedExchanges=operators['ReusedExchangeExec'],
                       reusedSubqueries=operators['ReusedSubqueryExec'],
                       cacheScans=operators['InMemoryTableScanExec'])


def trace_summary(ranges, groups):
    """Count Hadoop bytes returned and unique overlap with MAP value data pages."""
    result = dict(files=len(ranges), calls=sum(r['calls'] for r in ranges.values()),
                  bytes=sum(r['bytes'] for r in ranges.values()))
    observed = {}
    for path, data in ranges.items():
        merged = []
        for start,end in sorted(data['ranges']):
            if merged and start <= merged[-1][1]:
                merged[-1][1] = max(merged[-1][1], end)
            else:
                merged.append([start,end])
        observed[path] = merged
    result['uniqueBytes'] = sum(b-a for intervals in observed.values() for a,b in intervals)
    for group in groups:
        path = urlsplit(group['path']).path
        if path not in observed or 'payloadPages' not in group:
            continue
        result.setdefault('mapValuePagesTouched',0)
        result.setdefault('mapValuePageBytes',0)
        for page in group['payloadPages']['value']:
            start, end = page['offset'], page['offset']+page['bytes']
            overlap = sum(max(0,min(end,b)-max(start,a)) for a,b in observed[path])
            result['mapValuePagesTouched'] += int(overlap > 0)
            result['mapValuePageBytes'] += overlap
    return result


def write_csv(path, results):
    """Flat comparison table. Unavailable counters stay blank."""
    with path.open('w',newline='') as stream:
        writer = csv.writer(stream)
        hit_fields = ['matches','matchingFiles','matchingMapPages','rowsInMatchingPages','valuePageBytes',
                      'listSize','matchingDomains','sqlBytes','sqlCreationSeconds','policyThresholds','branchCount',
                      'windowPartitions','largestWindowRows']
        read_fields = ['files','calls','bytes','uniqueBytes','mapValuePagesTouched','mapValuePageBytes']
        plan_fields = ['aggregateNodes','subqueryScans','reusedExchanges','reusedSubqueries','cacheScans',
                       'windowNodes','sortNodes','shuffleExchanges','unionNodes']
        tasks = ['inputBytes','executorCpuNs','shuffleReadBytes','shuffleWriteBytes',
                 'memoryBytesSpilled','diskBytesSpilled','maxTaskPeakExecutionMemoryBytes']
        writer.writerow(['label','outputRows','wallSeconds',*PHASES,'columnarScans','totalScans',*hit_fields,
                         *['local'+k[0].upper()+k[1:] for k in read_fields],*tasks,*plan_fields])
        for r in results:
            scans = r['scans']
            writer.writerow([r['label'],r['fingerprint'][0],r['wallSeconds'],*(r[k] for k in PHASES),
                             sum(s['columnar'] for s in scans),len(scans),
                             *(r['evidence'].get(k) for k in hit_fields),
                             *((r['localReads'] or {}).get(k) for k in read_fields),
                             *(r['taskMetrics'].get(k) for k in tasks),
                             *(r['plan'].get(k) for k in plan_fields)])

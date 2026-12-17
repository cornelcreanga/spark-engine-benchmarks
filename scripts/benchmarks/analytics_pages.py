"""Calibrate page predicates and inspect the pinned local MAP Parquet files."""
from collections import defaultdict

PAGE_IDS = ('Q49', 'Q50', 'Q51', 'Q52', 'Q53')
FILTER_COLUMNS = {'eventtype', 'cid', 'sid', 'eventtime', 'eventid'}


def select_pages(events):
    times = defaultdict(list)
    machines = defaultdict(set)
    ids = []
    for e in events:
        ids.append(e.eventid)
        if e.eventtype == 'file_activity':
            times[e.cid, e.sid].append(e.eventtime)
            machines[e.cid].add(e.sid)
    candidates = [k for k in times if len(machines[k[0]]) >= 3 and len(set(times[k])) >= 2]
    if not candidates or len(ids) != len(set(ids)):
        raise ValueError('Page probes need unique event IDs, three machines and distinct times')
    cid, sid = min(candidates, key=lambda k: (-len(times[k]), k))
    active = sorted(machines[cid])
    # Choose the middle 5% of the machine's run, keeping timestamp ties together.
    run = times[cid, sid]
    distinct = sorted(set(run))
    width = max(1, len(distinct) // 20)
    middle = (len(distinct) - width) // 2
    start, end = distinct[middle], distinct[middle + width]
    hits = sum(start <= t < end for t in run)
    # A central range avoids the tails where even random pages could be pruned.
    ids.sort()
    lower = (len(ids) - hits) // 2
    return dict(cid=cid, sid=sid, sids=[active[0], active[-1]], machineRows=len(run),
                start=start.isoformat(' '), end=end.isoformat(' '), windowRows=hits,
                low=ids[lower], high=ids[lower + hits], totalRows=len(events))


def page_parameters(selection, literal):
    params = {'page_' + k: literal(selection[k]) for k in ('cid','sid','start','end','low','high')}
    params['page_sids'] = ','.join(map(literal, selection['sids']))
    return params


def point_candidates(groups, partitions, point):
    """Conservative Parquet min/max eligibility, independent of actual reader behavior."""
    remaining = groups
    result = {}
    for stage,column,value in [('base','eventid',point['id']), ('tenant','cid',point['cid']),
                               ('kind','eventtype',point['kind']), ('machine','sid',point['sid'])]:
        if stage == 'tenant':
            remaining = [g for g in remaining if partitions[g['path']] == partitions[point['path']]]
        remaining = [g for g in remaining if column not in g['bounds']
                     or g['bounds'][column][0] <= value <= g['bounds'][column][1]]
        files = {g['path'] for g in remaining}
        if point['path'] not in files:
            raise RuntimeError('Q17 target outside candidate files')
        result[stage] = dict(candidateFiles=len(files), candidateRowGroups=len(remaining))
    return result


def inspect_pages(app, paths, payload=False, *, points=False, pages_required=True):
    parquet = app.jvm.org.apache.parquet.hadoop
    conf = app.spark._jsc.hadoopConfiguration()
    groups = []
    for path in sorted(paths):
        source = parquet.util.HadoopInputFile.fromPath(app.jvm.org.apache.hadoop.fs.Path(path), conf)
        reader = parquet.ParquetFileReader.open(source)
        try:
            first = 0
            for index, group in enumerate(reader.getRowGroups()):
                pages, payloads, limits = {}, {}, {}
                for col in group.getColumns():
                    name = col.getPath().toDotString()
                    if points and name in ('eventid','cid','eventtype','sid'):
                        stats = col.getStatistics()
                        if stats and stats.hasNonNullValue():
                            limits[name] = (stats.genericGetMin().toStringUsingUTF8(),
                                            stats.genericGetMax().toStringUsingUTF8())
                    if not pages_required:
                        if len(limits) == 4:
                            break
                        continue
                    if payload and name in ('attributes.key_value.key', 'attributes.key_value.value'):
                        offsets = reader.readOffsetIndex(col)
                        if offsets is None:
                            raise RuntimeError(f'Missing MAP offset index for {path}')
                        payloads[name.split('.')[-1]] = [
                            dict(first=first+offsets.getFirstRowIndex(i),
                                 end=first+offsets.getLastRowIndex(i,group.getRowCount())+1,
                                 offset=offsets.getOffset(i), bytes=offsets.getCompressedPageSize(i))
                            for i in range(offsets.getPageCount())]
                    if name not in FILTER_COLUMNS:
                        continue
                    bounds = reader.readColumnIndex(col)
                    offsets = reader.readOffsetIndex(col)
                    if bounds is None or offsets is None or bounds.getMinValues().size() != offsets.getPageCount():
                        raise RuntimeError(f'Missing or inconsistent Parquet indexes for {name} in {path}')
                    pages[name] = offsets.getPageCount()
                if pages_required and pages.keys() != FILTER_COLUMNS:
                    raise RuntimeError(f'Missing page filter columns in {path}')
                item = dict(path=path, rowGroup=index, rows=group.getRowCount(), indexedPages=pages)
                if points:
                    item['bounds'] = limits
                if payload:
                    item.update(first=first, payloadPages=payloads)
                groups.append(item)
                first += group.getRowCount()
        finally:
            reader.close()
    if pages_required and not any(min(g['indexedPages'].values()) > 1 for g in groups):
        raise RuntimeError('No row group has multiple indexed pages for every filter column')
    return groups


def central_bounds(prefixes, total, hits):
    """Select two zero-based global ranks using ranks local to event-ID prefixes."""
    if not 0 < hits < total:
        raise ValueError('Expected a nonempty proper subset of the input')
    lo = (total - hits) // 2
    ranks = []
    offset = 0
    for prefix, rows in sorted(prefixes):
        for target in (lo, lo + hits):
            if offset <= target < offset + rows:
                ranks.append((prefix, target - offset + 1))
        offset += rows
    if offset != total or len(ranks) != 2:
        raise ValueError('Event-ID histogram differs from the prepared input')
    return ranks


def distributed_pages(app, source, total):
    """Match select_pages using bounded aggregates, without collecting the event IDs."""
    lit = app.shared.literal
    by_machine = f"""SELECT cid,sid,count(*) n,count(DISTINCT eventtime) times
                      FROM {source} WHERE eventtype='file_activity' GROUP BY cid,sid"""
    candidate = app.sql(f"""WITH machines AS ({by_machine}),
        customers AS (SELECT cid,min(sid) first_sid,max(sid) last_sid
                      FROM machines GROUP BY cid HAVING count(*)>=3)
        SELECT * FROM machines JOIN customers USING (cid) WHERE times>=2
        ORDER BY n DESC,cid,sid LIMIT 1""").first()
    if not candidate:
        raise ValueError('No suitable file activity for page probes')
    width = max(1, candidate.times // 20)
    middle = (candidate.times - width) // 2
    counts = app.sql(f"""WITH moments AS (
        SELECT eventtime,count(*) n FROM {source} WHERE eventtype='file_activity'
        AND cid={lit(candidate.cid)} AND sid={lit(candidate.sid)} GROUP BY eventtime),
        positions AS (SELECT *,row_number() OVER (ORDER BY eventtime) pos FROM moments)
        SELECT min(eventtime) start_time,max(eventtime) end_time,
            sum(if(pos<={middle+width},n,0)) hits FROM positions
        WHERE pos BETWEEN {middle+1} AND {middle+width+1}""").first()
    # Event IDs are UUIDs. A three-digit histogram bounds the driver to 4096 counts.
    prefixes = app.sql(f"""SELECT substr(eventid,1,3) prefix,count(*) n
                            FROM {source} GROUP BY substr(eventid,1,3)""").collect()
    ranks = central_bounds(prefixes, total, counts.hits)
    filters = ' OR '.join(f'(prefix={lit(key)} AND pos={pos})' for key,pos in ranks)
    chosen = ','.join(lit(key) for key,_ in ranks)
    boundaries = app.sql(f"""WITH sample AS (
            SELECT eventid,substr(eventid,1,3) prefix FROM {source}
            WHERE substr(eventid,1,3) IN ({chosen})),
        ranked AS (SELECT *,row_number() OVER (PARTITION BY prefix ORDER BY eventid) pos FROM sample)
        SELECT eventid FROM ranked WHERE {filters} ORDER BY eventid""").collect()
    low, high = (row.eventid for row in boundaries)
    return dict(cid=candidate.cid, sid=candidate.sid, sids=[candidate.first_sid,candidate.last_sid],
                machineRows=candidate.n, start=counts.start_time.isoformat(' '),
                end=counts.end_time.isoformat(' '), windowRows=counts.hits, low=low, high=high,
                totalRows=total)

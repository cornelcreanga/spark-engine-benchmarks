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


def inspect_pages(app, paths, payload=False):
    parquet = app.jvm.org.apache.parquet.hadoop
    conf = app.spark._jsc.hadoopConfiguration()
    groups = []
    for path in sorted(paths):
        source = parquet.util.HadoopInputFile.fromPath(app.jvm.org.apache.hadoop.fs.Path(path), conf)
        reader = parquet.ParquetFileReader.open(source)
        try:
            first = 0
            for index, group in enumerate(reader.getRowGroups()):
                pages, payloads = {}, {}
                for col in group.getColumns():
                    name = col.getPath().toDotString()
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
                if pages.keys() != FILTER_COLUMNS:
                    raise RuntimeError(f'Missing page filter columns in {path}')
                item = dict(path=path, rowGroup=index, rows=group.getRowCount(), indexedPages=pages)
                if payload:
                    item.update(first=first, payloadPages=payloads)
                groups.append(item)
                first += group.getRowCount()
        finally:
            reader.close()
    if not any(min(g['indexedPages'].values()) > 1 for g in groups):
        raise RuntimeError('No row group has multiple indexed pages for every filter column')
    return groups

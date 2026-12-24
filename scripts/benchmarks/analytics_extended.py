"""Deterministic panels and numeric checks for the opt-in analytics queries."""
from contextlib import contextmanager
import json
import math


# The direct reference projects the event payload without executing a join.
SKEW_JOIN_FIELDS = (
    'eventid', 'cid', 'sid', 'cloud__provider', 'cloud__region',
    'metadata__log_name', 'metadata__product__uid', 'metadata__reporter__name',
    'device__interface_uid', 'device__region', 'device__instance_uid', 'device__vendor_name',
    'device__container__image__uid', 'device__container__image__name', 'actor__process__cpid',
)


@contextmanager
def filter_settings(session, qid, case):
    """Change one optimizer setting at a time outside the measured interval."""
    key = {'Q66':'spark.sql.optimizer.dynamicPartitionPruning.enabled',
           'Q67':'spark.sql.optimizer.runtime.bloomFilter.enabled'}.get(qid)
    if not key or case.endswith('-literal'):
        yield {}
        return
    original = session.conf.get(key)
    value = 'false' if case.endswith('-off') else 'true'
    session.conf.set(key, value)
    try:
        yield {key:value}
    finally:
        session.conf.set(key, original)


def cohorts(rows, literal):
    # Machine names repeat across tenants. Each sid selects exactly one cid.
    buckets = sorted({r.bucket for r in rows})
    groups = []
    for n in sorted({min(x,len(buckets)) for x in (1,5,25,len(buckets))}):
        selected = sorted((r.cid,r.sid) for r in rows if r.bucket in buckets[:n])
        groups.append(dict(label=f'buckets-{n}', customers=','.join(literal(cid) for cid,_ in selected),
                           machine_ids=','.join(literal(sid) for _,sid in selected),
                           evidence=dict(buckets=buckets[:n], customers=len(selected))))
    return groups


def lookups(hits, literal):
    if len(set(hits)) != 100:
        raise ValueError('Q75 requires 100 distinct event IDs')
    # Short, unique misses keep the SQL text within the coordinator query limit.
    # Calibration checks that all real IDs are longer.
    misses = [f'x{i:x}' for i in range(100000)]
    for size, n in [(10000,10), (50000,10), (100000,10), (10000,100)]:
        keys = misses[:size-n]
        for j,hit in enumerate(hits[:n]):
            keys.insert(j*(size//n),hit)
        yield dict(label=f'ids-{size}-hits-{n}',event_ids=','.join(map(literal,keys)),
                   hit_ids=','.join(map(literal,hits[:n])),evidence=dict(listSize=size, hits=n))


def predicates(edges):
    if not edges or sorted(set(edges)) != edges:
        raise ValueError('Q82 needs strictly increasing band boundaries')
    return [f'b < {edges[0]}', *(f'b >= {a} AND b < {b}' for a,b in zip(edges,edges[1:])),
            f'b >= {edges[-1]}']


def traffic_panel(edges, thresholds):
    """Use exactly the same interval boundaries and strict comparison in both forms."""
    scalar, conditional = [], []
    for i,(predicate,threshold) in enumerate(zip(predicates(edges),thresholds,strict=True),1):
        count = f'(SELECT count(*) FROM traffic WHERE {predicate})'
        scalar.append(f'CASE WHEN {count} > {threshold} THEN (SELECT avg(rx) FROM traffic WHERE {predicate}) '
                      f'ELSE (SELECT avg(tx) FROM traffic WHERE {predicate}) END AS band{i}')
        conditional.append(f'CASE WHEN count(CASE WHEN {predicate} THEN 1 END) > {threshold} '
                           f'THEN avg(CASE WHEN {predicate} THEN rx END) '
                           f'ELSE avg(CASE WHEN {predicate} THEN tx END) END AS band{i}')
    # Repeat the last count verbatim as an extra output so it cannot be folded away.
    return dict(label=f'bands-{len(thresholds)}', scalar_bands=',\n'.join(scalar),
                conditional_bands=',\n'.join(conditional),
                duplicate_bands=',\n'.join([*scalar,count+' AS repeated_count']),
                evidence=dict(edges=edges,thresholds=thresholds))


def calibrate_bands(app, source):
    traffic = f"(SELECT traffic__bytes AS b FROM {source} WHERE eventtype='network_activity') traffic"
    # Start at the minimum to include an empty first band. Interior boundaries
    # are observed byte values so equality is exercised on every populated band.
    levels = sorted({i/(n-1) for n in (5,10,20) for i in range(n-1)})
    points = ','.join(f'{x}D' for x in levels)
    values = app.sql(f'SELECT percentile_approx(b,array({points}),10000) FROM {traffic}').first()[0]
    quantiles = dict(zip(levels,values,strict=True))
    boundaries = [[int(quantiles[i/(n-1)]) for i in range(n-1)] for n in (5,10,20)]
    expr = ','.join('count_if('+p+')' for edges in boundaries for p in predicates(edges))
    populations = iter(app.sql(f'SELECT {expr} FROM {traffic}').first())
    panels = []
    for edges in boundaries:
        counts = [next(populations) for _ in range(len(edges)+1)]
        if counts[0] or not all(counts[1:]):
            raise ValueError('Q82 requires an empty first band and populated remaining bands')
        thresholds = [max(0,k-(i%2)) for i,k in enumerate(counts)]
        panel = traffic_panel(edges, thresholds)
        panel['evidence']['counts'] = counts
        panels.append(panel)
    return panels


def calibrate(app, p, ids):
    source, inv, enrich = p['map'],p['inventory'],p['enrichment']
    lit = app.shared.literal
    if 'Q66' in ids:
        rows = app.sql(f"""WITH customers AS (
            SELECT DISTINCT cid, _partition.cid_bucket AS bucket FROM {source})
            SELECT cid,bucket,min(sid) AS sid FROM customers JOIN {inv} USING (cid)
            GROUP BY cid,bucket""").collect()
        p['cohorts'] = cohorts(rows,lit)
    if 'Q67' in ids or 'Q71' in ids:
        def distribution(view):
            return dict(app.sql(f'SELECT risk_score,count(*) FROM {view} GROUP BY risk_score').collect())
        def cutoff(histogram, fraction):
            kept = 0
            total = sum(histogram.values())
            for risk in sorted(histogram,reverse=True):
                kept += histogram[risk]
                if kept >= total*fraction:
                    return risk,kept/total
        scores = distribution(enrich)
        if 'Q67' in ids:
            p['risk_levels'] = [dict(label=f'risk-{floor}',risk_floor=floor,evidence=dict(buildFraction=share))
                                for floor,share in (cutoff(scores,f) for f in (.05,.75))]
        if 'Q71' in ids:
            machines = distribution(inv)
            p['join_floors'] = []
            for label,a,b in [('inventory',.15,.85),('enrichment',.85,.15)]:
                m,m_share = cutoff(machines,a)
                x,x_share = cutoff(scores,b)
                if (m_share-x_share)*(a-b) <= 0:
                    raise ValueError('Q71 did not reverse selectivity')
                p['join_floors'].append(dict(label=label,inventory_floor=m,enrichment_floor=x,
                    evidence=dict(inventoryFraction=m_share,enrichmentFraction=x_share)))
    if 'Q70' in ids:
        port = app.sql(f"""SELECT dst_endpoint__port AS port FROM {source}
            WHERE dst_endpoint__port IS NOT NULL GROUP BY dst_endpoint__port
            ORDER BY count(*) DESC,port LIMIT 1""").first()[0]
        build = f'SELECT {int(port)} AS k UNION ALL SELECT {int(port)}'
        p['blocked_port'] = port
        p['exclusions'] = [dict(label='null',blocked=build+' UNION ALL SELECT CAST(NULL AS INT)'),
                           dict(label='nonnull',blocked=build),
                           dict(label='empty',blocked='SELECT CAST(NULL AS INT) AS k WHERE false')]
    if 'Q75' in ids:
        if app.sql(f'SELECT min(length(eventid)) FROM {source}').first()[0] <= 6:
            raise ValueError('Q75 synthetic misses could collide with event IDs')
        hits = app.sql(f'SELECT eventid FROM {source} ORDER BY eventid LIMIT 100').collect()
        p['lookups'] = list(lookups([r.eventid for r in hits],lit))
    if 'Q76' in ids:
        # Keep verification samples bounded and insensitive to shuffle order.
        # The timing-only Java runner drains raw arrays instead.
        for kind in ('set','list'):
            p['path_'+kind] = f'sha2(to_json(array_sort(collect_{kind}(file__path))),256)'
    if 'Q81' in ids:
        for risk in (50,0):
            low,high = app.sql(f"""WITH minutes AS (
              SELECT e.cid,e.sid,date_trunc('minute',e.eventtime) AS t,count(*) AS n
              FROM {source} e JOIN {inv} m ON e.cid=m.cid AND e.sid=m.sid
              JOIN {enrich} x ON x.eventid=e.eventid
              WHERE e.eventtype='network_activity' AND m.is_critical AND x.risk_score >= {risk}
              GROUP BY e.cid,e.sid,date_trunc('minute',e.eventtime))
              SELECT min(hits),max(hits) FROM (SELECT sum(n) OVER (PARTITION BY cid,sid ORDER BY t
              RANGE BETWEEN INTERVAL 4 MINUTES PRECEDING AND CURRENT ROW) hits FROM minutes) bursts""").first()
            if high is not None and low < high:
                p.update(risk_floor=risk,burst_floor=(low+high+1)//2)
                break
        else:
            raise ValueError('Q81 needs positive and negative burst examples')
    if 'Q82' in ids:
        p['traffic_bands'] = calibrate_bands(app,source)
    if 'Q86' in ids:
        domains = app.sql(f"""SELECT element_at(e.attributes,'http_request.url.domain') AS domain
            FROM {source} e JOIN {inv} m ON e.cid=m.cid AND e.sid=m.sid
            WHERE e.eventtype='http_activity' AND m.is_critical
            GROUP BY 1 ORDER BY count(*) DESC,domain LIMIT 10""").collect()
        p['selected_domains'] = ','.join(lit(r.domain) for r in domains if r.domain is not None)


def numeric_row(output, size):
    if int(output['fingerprint'][0]) != 1 or len(output['samples']) != 1:
        raise RuntimeError('Expected exactly one aggregate row')
    row = json.loads(output['samples'][0])
    if len(row) != size:
        raise RuntimeError('Wrong number of aggregate outputs')
    return row


def check_averages(expected, output, duplicate=False):
    values = numeric_row(output,len(expected))
    if duplicate:
        if values[-1] != expected[-1]:
            raise RuntimeError('Q82 repeated count differs from band population')
        expected,values = expected[:-1],values[:-1]
    for reference,actual in zip(expected,values):
        if reference == actual:
            continue
        if reference is None or actual is None or not math.isclose(reference,actual,rel_tol=1e-9,abs_tol=1e-9):
            raise RuntimeError('Q82 band average differs from conditional control')
    return dict(bands=len(values),tolerance=1e-9)


def check_latency(histogram, case, output):
    values = numeric_row(output,2)
    total = sum(n for _,n in histogram)
    for p,value in zip((.5,.95),values):
        if case == 'approx':
            low = sum(n for x,n in histogram if x < value)
            high = sum(n for x,n in histogram if x <= value)
            error = math.ceil(total/10000)
            if low == high or low > p*total+error or high < p*total-error:
                raise RuntimeError('Q79 approximate percentile outside rank tolerance')
        else:
            pos = (total-1)*p
            left = right = None
            end = 0
            for x,n in histogram:
                end += n
                if left is None and end > math.floor(pos):
                    left = x
                if end > math.ceil(pos):
                    right = x
                    break
            if not math.isclose(value,left+(right-left)*(pos-math.floor(pos)),abs_tol=1e-9):
                raise RuntimeError('Q79 incorrect exact percentile')
    return dict(nonNull=total,distinct=len(histogram),accuracy=10000 if case=='approx' else 'exact')

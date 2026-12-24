"""Independent, bounded controls for the opt-in queries on the smoke fixture."""
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import timedelta
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import json
from statistics import stdev

from analytics_extended import SKEW_JOIN_FIELDS
from analytics_reference import counts, group, machine
from analytics_tables import HTTP


def ranks(values):
    """SQL RANK in descending order with nulls last."""
    ordered = sorted(values, key=lambda v: (v is not None, v), reverse=True)
    return {v:i for i,v in reversed(list(enumerate(ordered,1)))}


def minute(e):
    return (*machine(e), e.eventtime.replace(second=0,microsecond=0))


def numbered(rows):
    previous, session = None, 0
    for e in sorted(rows,key=lambda x:(x.eventtime,x.eventid)):
        if previous is None or e.eventtime-previous > timedelta(seconds=30):
            session += 1
        yield (*machine(e),e.eventid,session)
        previous = e.eventtime


def band_outputs(events, panel):
    evidence = panel['evidence']
    bands = [[] for _ in evidence['thresholds']]
    for e in events:
        if e.traffic__bytes is not None:
            bands[bisect_right(evidence['edges'],e.traffic__bytes)].append(e)
    result = []
    for rows,threshold in zip(bands,evidence['thresholds'],strict=True):
        values = [e.traffic__bytes_in if len(rows)>threshold else e.traffic__bytes_out for e in rows]
        nonnull = [v for v in values if v is not None]
        result.append(sum(nonnull)/len(nonnull) if nonnull else None)
    return result,len(bands[-1])


def skew_join_rows(events):
    # Evaluate the first UUID byte numerically, independently of SQL string comparison.
    return [(*(getattr(e, key) for key in SKEW_JOIN_FIELDS),
             'unknown' if int(e.eventid[:2], 16) < 51 else e.eventtype) for e in events]


def extended_rows(events, fleet, history, scores, versions, p, ids):
    out = {}
    kinds = group(events,lambda e:e.eventtype)
    net, dns = kinds['network_activity'], kinds['dns_activity']
    files, http = kinds['file_activity'], kinds['http_activity']
    if 'Q88' in ids:
        out[88] = skew_join_rows(events)
    if 'Q64' in ids:
        out[64],out[64,'full'] = [],[]
        for key,rows in group(events,machine).items():
            ordered = sorted(sorted(rows,key=lambda e:e.eventid),key=lambda e:e.eventtime,reverse=True)
            result = [(*key,e.eventid,e.eventtime,i) for i,e in enumerate(ordered,1)]
            out[64].extend(result[:10])
            out[64,'full'].extend(result)
    if 'Q65' in ids:
        full = []
        for cid,rows in group(net,lambda e:e.cid).items():
            hits = Counter(e.dst_endpoint__ip for e in rows if e.dst_endpoint__ip is not None)
            rank = ranks(hits.values())
            full.extend((cid,ip,n,rank[n]) for ip,n in hits.items())
        out[65,'full'] = full
        out[65] = [r for r in full if r[-1]<=10]
    for panel in p.get('cohorts',[]):
        selected = set(panel['customers'].replace("'",'').split(','))
        expected = counts((e.eventtype,) for e in events if e.cid in selected)
        for suffix in ('base','off','literal'):
            out[66,panel['label']+'-'+suffix] = expected
    for panel in p.get('risk_levels',[]):
        groups = defaultdict(list)
        for e in events:
            x = scores.get(e.eventid)
            if x and x.risk_score>=panel['risk_floor']:
                groups[e.eventtype].append(x.risk_score)
        for suffix in ('base','off'):
            out[67,panel['label']+'-'+suffix] = [(k,len(v),sum(v)) for k,v in groups.items()]
    if 'Q68' in ids:
        out[68] = counts((*machine(e),e.file__path) for e in files)
        out[68,'machine'] = counts(machine(e) for e in files)
    if 'Q69' in ids:
        contacts = group(net,machine)
        out[69] = [(d.eventid,n.eventid) for d in dns for n in contacts[machine(d)]
                   if d.eventtime<=n.eventtime<d.eventtime+timedelta(seconds=5)]
    if 'Q70' in ids:
        ports = [(e.eventid,e.dst_endpoint__port) for e in events]
        allowed = [r for r in ports if r[1]!=p['blocked_port']]
        for suffix in ('base','anti','exists'):
            out[70,'empty-'+suffix] = ports
            out[70,'null-'+suffix] = [] if suffix=='base' else allowed
            out[70,'nonnull-'+suffix] = [r for r in allowed if r[1] is not None] if suffix=='base' else allowed
    for panel in p.get('join_floors',[]):
        groups = defaultdict(list)
        for e in http:
            m,x = fleet[machine(e)],scores.get(e.eventid)
            if x and m.risk_score>=panel['inventory_floor'] and x.risk_score>=panel['enrichment_floor']:
                groups[m.department,x.classification].append(x.risk_score)
        for suffix in ('base','reversed'):
            out[71,panel['label']+'-'+suffix] = [(*k,len(v),sum(v)) for k,v in groups.items()]
    if 'Q72' in ids:
        out[72] = [row for rows in group(events,machine).values() for row in numbered(rows)]
    if 'Q73' in ids:
        out[73] = [(*k,n*(n-1)//2) for k,n in Counter(map(minute,net)).items() if n>1]
    if 'Q74' in ids or 'Q76' in ids:
        out[74],out[76],out[76,'list'] = [],[],[]
        for cid,rows in group(files,lambda e:e.cid).items():
            paths = [e.file__path for e in rows if e.file__path is not None]
            distinct = {(e.sid,e.file__path) for e in rows if e.sid is not None and e.file__path is not None}
            out[74].append((cid,len({e.eventid for e in rows}),len(set(paths)),len(distinct)))
            for key,values in [(76,set(paths)),((76,'list'),paths)]:
                text = json.dumps(sorted(values),ensure_ascii=False,separators=(',',':'))
                out[key].append((cid,hashlib.sha256(text.encode()).hexdigest()))
        for i,name in enumerate(('events','paths','machine_paths'),1):
            out[74,name] = [(r[0],r[i]) for r in out[74]]
    for panel in p.get('lookups',[]):
        selected = sorted(events,key=lambda e:e.eventid)[:panel['evidence']['hits']]
        for suffix in ('base','semi'):
            out[75,panel['label']+'-'+suffix] = [(e.eventid,e.cid,e.sid,e.eventtime) for e in selected]
    if 'Q77' in ids or 'Q78' in ids:
        categories, pairs, first = [],[],defaultdict(list)
        for e in http:
            headers = json.loads(e.headers or '[]') or []
            for c in json.loads(e.categories or '[]') or []:
                categories.append((c,))
                pairs.extend((c,h['name']) for h in headers)
            head = headers[0] if headers else {}
            name = head.get('name')
            first[name.strip().lower() if name is not None else None].append(head.get('value'))
        out[77],out[77,'categories'] = counts(pairs),counts(categories)
        out[78] = [(k,len(v),sum(len(s) for s in v if s is not None)
                    if any(s is not None for s in v) else None) for k,v in first.items()]
    if 'Q79' in ids:
        out[79] = sorted(Counter(e.http_response__latency for e in http if e.http_response__latency is not None).items())
    if 'Q80' in ids:
        out[80] = []
        for e in events:
            if e.eventid in versions:
                v = max(versions[e.eventid],key=lambda x:x.version)
                out[80].append((*e[:-len(HTTP)],v.version,v.risk_score,1))
    if 'Q81' in ids:
        eligible = Counter(minute(e) for e in net if fleet[machine(e)].is_critical and e.eventid in scores
                           and scores[e.eventid].risk_score>=p['risk_floor'])
        out[81] = []
        for cid,sid,t in eligible:
            total = sum(eligible[cid,sid,t-timedelta(minutes=i)] for i in range(5))
            if total>=p['burst_floor']:
                out[81].append((cid,sid,t,total))
        if not 0<len(out[81])<len(eligible):
            raise RuntimeError('Q81 needs both positive and negative examples')
    for panel in p.get('traffic_bands',[]):
        averages,last = band_outputs(net,panel)
        for suffix in ('base','conditional','duplicate'):
            out[82,panel['label']+'-'+suffix] = averages + ([last] if suffix=='duplicate' else [])
    if 'Q83' in ids:
        launches = {machine(e) for e in kinds['process_activity'] if e.activity_id==1}
        out[83] = fleet.keys() & launches & set(map(machine,dns+net))
    if 'Q84' in ids:
        sums = Counter()
        for e in net:
            for level in (0,1,3,7):
                sums[e.cid if level<7 else None,e.sid if level<3 else None,
                     e.dst_endpoint__port if level==0 else None,level] += e.traffic__bytes
        out[84] = []
        def rank_partition(k):
            cid,sid,_,level = k
            return level,cid if level in (0,1) else None,sid if level==0 else None
        for rows in group(sums,rank_partition).values():
            rank = ranks(sums[k] for k in rows)
            out[84].extend((*k,sums[k],rank[sums[k]]) for k in rows if rank[sums[k]]<=10)
    if 'Q85' in ids:
        lookups,contacts = Counter(map(minute,dns)),Counter(map(minute,net))
        d,n = Counter(),Counter()
        out[85] = []
        for k in sorted(lookups.keys() | contacts.keys()):
            d[k[:2]] += lookups[k]
            n[k[:2]] += contacts[k]
            out[85].append((*k,d[k[:2]] or None,n[k[:2]] or None))
    if 'Q86' in ids:
        domains = set(p['selected_domains'].replace("'",'').split(','))
        results = defaultdict(list)
        for e in http:
            m,x = fleet[machine(e)],scores.get(e.eventid)
            if m.is_critical and e.domain in domains:
                dept, = [h.department for h in history[machine(e)] if h.valid_from<=e.eventtime<h.valid_until]
                v = versions[e.eventid] if x and x.risk_score>=50 else []
                results[m.region,dept,e.domain].append(v)
        out[86] = []
        for key,rows in results.items():
            risks = [v.risk_score for vs in rows for v in vs]
            out[86].append((*key,sum(max(1,len(vs)) for vs in rows),len(rows),sum(risks) if risks else None))
    if 'Q87' in ids:
        metrics = {}
        for key,rows in group(net,machine).items():
            total = sum(e.traffic__bytes for e in rows)
            share = Decimal(sum(e.traffic__bytes_out for e in rows))/total if total else None
            deviation = Decimal(str(stdev(e.traffic__bytes for e in rows))) if len(rows)>1 else None
            metrics[key] = (share.quantize(Decimal('1e-10'),ROUND_HALF_UP) if share is not None else None,
                            deviation.quantize(Decimal('.001'),ROUND_HALF_UP) if deviation is not None else None)
        a,b = [ranks(v) for v in zip(*metrics.values())]
        out[87] = [(*k,str(x) if x is not None else None,str(y) if y is not None else None,a[x],b[y])
                   for k,(x,y) in metrics.items() if min(a[x],b[y])<=10]
    return out

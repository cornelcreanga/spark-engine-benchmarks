"""Small, independent relational reference for the local Iceberg fixture.

Read the pinned inputs once. Spark supplies the canonical opaque payload digest
used in wide outputs. Filtering, grouping, joins and result hashes run in Python.
"""
import json
import re
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict, deque
from datetime import datetime, timedelta
from fractions import Fraction

from analytics_planning import CUSTOMERS, EVENT_TYPES, THRESHOLDS
from analytics_tables import HTTP
from analytics_suites import EXTRA
from analytics_extended import check_averages, check_latency
from cdc_model import row_hash


def fingerprint(rows):
    n = left = right = 0
    for row in rows:
        a, b = row_hash(row, range(len(row)))
        left += a
        right += b
        n += 1
    return [str(n), str(left), str(right)]


def group(rows, key):
    groups = defaultdict(list)
    for row in rows:
        groups[key(row)].append(row)
    return groups


def counts(keys):
    return [(*key, n) for key, n in Counter(keys).items()]


def check_estimates(rates, output):
    if int(output['fingerprint'][0]) != 1 or len(output['samples']) != 1:
        raise RuntimeError('Expected a single Q29 estimate')
    machines, p95 = json.loads(output['samples'][0])
    n = len(rates)
    # Include the entire rank interval of a tied value.
    if (abs(machines - n) > max(1, n * .10) or p95 not in rates or
            bisect_left(rates, p95) > n * .97 or bisect_right(rates, p95) < n * .93):
        raise RuntimeError(f'Q29 estimates outside tolerance: {machines}, {p95}')
    return dict(exactMachines=n, relativeError=abs(machines-n)/n, p95=p95,
                rank=[bisect_left(rates, p95)/n, bisect_right(rates, p95)/n])


def machine(e):
    return e.cid, e.sid


def above_mean_traffic(network, customer=None, excluded_peer=None):
    """Compare machine totals to the exact mean of network-active peers."""
    totals = Counter()
    for event in network:
        if customer is None or event.cid == customer:
            totals[machine(event)] += event.traffic__bytes
    peers = defaultdict(list)
    for (cid, sid), value in totals.items():
        if sid != excluded_peer:
            peers[cid].append(value)
    stats = {cid: (sum(values), len(values)) for cid, values in peers.items()}
    means = {cid: Fraction(total, count) for cid, (total, count) in stats.items()}
    return [(cid, sid, value, *stats[cid]) for (cid, sid), value in totals.items()
            if cid in means and value > means[cid]]


def sparse_events(events):
    return {(e.eventtime, e.eventid, e.eventtype, e.severity_id) for e in events
            if e.eventid.endswith(('0000', '0001'))}


def check_unordered_limit(eligible, rows):
    """Accept any valid subset of qualifying events from the pinned input."""
    if rows is None or len(rows) != min(100, len(eligible)):
        raise RuntimeError('Q54 wrong number of rows')
    if len({r[1] for r in rows}) != len(rows) or not eligible.issuperset(rows):
        raise RuntimeError('Q54 duplicate event or row outside the filtered input')
    return dict(eligibleRows=len(eligible), validatedRows=len(rows), orderRequired=False)


def peak(events):
    window = deque()
    total = maximum = 0
    for e in sorted(events, key=lambda x: (x.eventtime, x.eventid)):
        window.append(4 <= e.severity_id <= 6)
        total += window[-1]
        if len(window) > 100:
            total -= window.popleft()
        maximum = max(maximum, total)
    return maximum


def time_peak(events):
    """A peak can only increase at a qualifying timestamp. Include both endpoints and all peers."""
    times = sorted(e.eventtime for e in events if 4 <= e.severity_id <= 6)
    span = timedelta(minutes=5)
    return max((bisect_right(times,t) - bisect_left(times,t-span) for t in times), default=0)


def boolean_matches(events):
    # A true disjunct qualifies even when the other comparison evaluates to NULL.
    return [(e.eventid,) for e in events if e.dst_endpoint__port == 443 or
            (e.severity_id is not None and 4 <= e.severity_id <= 6)]


def timeline(events):
    return sorted(events, key=lambda e: (e.eventtime, e.eventid))


def network_neighbors(network):
    """Independent adjacency and peer-group ranks for Q58."""
    previous, following, destination = {}, {}, {}
    ranks = []
    for rows in group(network, machine).values():
        ids = [e.eventid for e in timeline(rows)]
        previous.update(zip(ids, [None] + ids[:-1]))
        following.update(zip(ids, ids[1:] + [None]))
        peers = group(rows, lambda e: e.severity_id)
        rank = 1
        for dense, severity in enumerate(sorted(peers, reverse=True), start=1):
            ranks.extend((e.eventid, rank, dense) for e in peers[severity])
            rank += len(peers[severity])
    for rows in group(network, lambda e: e.dst_endpoint__ip).values():
        ids = [e.eventid for e in timeline(rows)]
        destination.update(zip(ids, ids[1:] + [None]))
    return {58: [(i, prev, following[i]) for i,prev in previous.items()],
            (58,'destination'): [(i, prev, destination[i]) for i,prev in previous.items()],
            (58,'ranks'): ranks}


def running_traffic(network, key):
    partitions = group(network, key)
    result = []
    for rows in partitions.values():
        total = 0
        for e in timeline(rows):
            total += e.traffic__bytes
            result.append((e.eventid,total))
    return result, dict(windowPartitions=len(partitions),
                        largestWindowRows=max(map(len, partitions.values()), default=0))


def machine_activity(events, start):
    """Reconcile the same machine keys as counts, sets and multisets."""
    split = start + timedelta(minutes=30)
    first = Counter(machine(e) for e in events if e.eventtime < split)
    second = Counter(machine(e) for e in events if e.eventtime >= split)
    return {
        60: [(*key, first.get(key), second.get(key)) for key in first.keys() | second.keys()],
        61: first.keys() & second.keys(),
        (61,'intersect-all'): list((first & second).elements()),
        (61,'except'): first.keys() - second.keys(),
        (61,'except-all'): list((first - second).elements()),
    }


def risk_report(events, fleet):
    """Score each active machine directly, independent of the SQL truth table."""
    incoming, outgoing = Counter(), Counter()
    errors = set()
    for event in events:
        if event.eventtype == 'network_activity':
            incoming[machine(event)] += event.traffic__bytes_in
            outgoing[machine(event)] += event.traffic__bytes_out
        elif event.eventtype == 'http_activity' and event.http_response__code >= 400:
            errors.add(machine(event))
    departments = defaultdict(list)
    for key in incoming:
        device = fleet[key]
        score = (device.risk_score + 8 * device.is_critical
                 + 6 * (outgoing[key] > incoming[key]) + 4 * (key in errors))
        departments[device.department].append((score, 2 if device.is_critical else 1))
    return [(dept, len(machines),
             *(sum(weight for score,weight in machines if score >= t) for t in THRESHOLDS))
            for dept,machines in departments.items()]


def union_report(events, customers):
    """Aggregate once by key, independent of branch boundaries."""
    totals = defaultdict(list)
    for event in events:
        if event.cid in customers and event.eventtype in EVENT_TYPES:
            totals[event.cid, event.eventtype].append(event.severity_id)
    if len(totals) != CUSTOMERS * len(EVENT_TYPES):
        raise RuntimeError('Q63 customer panel has empty groups')
    return [(*key, len(values), sum(values)) for key,values in totals.items()]


class Reference:
    def __init__(self, app, params):
        self.expected = {}
        self.hashes = {}
        self.evidence = {}
        # Read array text directly from MAP, independently of from_json and the other layouts.
        fields = ','.join(f"element_at(attributes,'{path}') AS {name}"
                          for name, (path, _) in HTTP.items())
        events = app.sql(f"SELECT {params['wide_fields']},{fields} FROM {app.views['map']}").collect()
        self.events = events
        standard = set(app.choice['ids']).difference(EXTRA)
        if standard:
            self.calculate(app, params, events)
        self.joins(app, params, events)
        if standard:
            self.http(app, params, [e for e in events if e.eventtype == 'http_activity'])
        if 'page_cid' in params:
            self.pages(app, params, events)

    def pages(self, app, params, events):
        chosen = app.page_selection
        start, end = [datetime.fromisoformat(chosen[k]) for k in ('start', 'end')]
        tenant = [e for e in events if e.eventtype == 'file_activity' and e.cid == chosen['cid']]
        run = [e for e in tenant if e.sid == chosen['sid']]
        window = [e for e in run if start <= e.eventtime < end]
        control = [e for e in events if chosen['low'] <= e.eventid < chosen['high']]
        separated = [e for e in tenant if e.sid in chosen['sids']]
        if not window or len(control) != len(window) or len(window) >= len(run):
            raise RuntimeError('Invalid page index selectivity')
        for qid, rows in [(49, run), (50, window), (52, control), (53, separated)]:
            self.expected[qid] = [(len(rows), sum(e.severity_id for e in rows))]
        # The wide reference uses an opaque digest. Q51 consumes the actual MAP.
        scope = f"sid={params['page_sid']}"
        if 'selective-decoding' in app.choice['diagnostics']:
            scope += f" OR (eventid>={params['page_low']} AND eventid<{params['page_high']})"
        payloads = dict(app.sql(f"SELECT eventid,attributes FROM {app.views['map']} WHERE {scope}").toLocalIterator())
        if 'selective-decoding' in app.choice['diagnostics']:
            self.expected[52,'payload'] = [(e.eventid, payloads[e.eventid]) for e in control]
        self.expected[51] = [(e.eventid, payloads[e.eventid]) for e in window]

    def calculate(self, app, p, events):
        out = self.expected
        by_type = group(events, lambda e: e.eventtype)
        launch = [e for e in by_type['process_activity'] if e.activity_id == 1]
        net = by_type['network_activity']
        http = by_type['http_activity']
        customer = p['customer'][1:-1]
        start, end = [datetime.fromisoformat(p[k][1:-1]) for k in ('start', 'end')]
        window = [e for e in events if e.cid == customer and start <= e.eventtime < end]
        if not window:
            raise RuntimeError('Empty projection interval')
        times = Counter((e.cid, e.sid, e.eventtime.replace(second=0, microsecond=0)) for e in events)
        out[1] = counts((e.cid, e.eventtype, e.eventtime.replace(second=0, microsecond=0)) for e in events)
        top = counts((e.cid, e.process__file__name) for e in launch)
        out[2] = sorted(top, key=lambda r: (-r[2], r[0], r[1]))[:100]
        targets = group(net, lambda e: (e.dst_endpoint__ip, e.dst_endpoint__port))
        out[3] = [(*key, len({e.sid for e in rows}), len(rows)) for key, rows in targets.items()]
        launches = group(launch, lambda e: (*machine(e), e.process__pid))
        networks = group(net, lambda e: (*machine(e), e.actor__process__pid))
        dns = group(by_type['dns_activity'], lambda e: (*machine(e), e.actor__process__pid))
        five = timedelta(minutes=5)
        out[4], out[12], out[14] = [], [], []
        for key, rows in launches.items():
            first = min(e.eventtime for e in rows)
            contacts = [e.eventtime for e in networks.get(key, [])]
            for e in rows:
                if not any(e.eventtime <= t < e.eventtime + five for t in contacts):
                    out[12].append((e.eventid, *key, e.eventtime))
            if contacts and first <= min(contacts):
                out[4].append((*key, len(contacts)))
                if key in dns:
                    resolved = min(e.eventtime for e in dns[key])
                    if (first <= resolved <= min(contacts) < first + five
                            and min(contacts) - resolved <= timedelta(seconds=1)):
                        out[14].append((*key, first, resolved, min(contacts), len(dns[key]), len(contacts)))
        previous = {}
        out[5] = []
        for key, n in sorted(times.items()):
            old = previous.get(key[:2])
            out[5].append((*key, n, n-old if old is not None else None))
            previous[key[:2]] = n
        out[6] = [(sum(e.domain == p['shredded_value'][1:-1] for e in http),
                   sum(e.agent == p['residual_value'][1:-1] for e in http))]
        out[7] = [e[:-len(HTTP)] for e in window]
        rules = json.loads((app.assets/'regex-rules.json').read_text())
        commands = [e.process__cmd_line if e.process__cmd_line is not None else e.actor__process__cmd_line
                    for e in events]
        out[8] = [tuple(sum(pattern.search(c or '') is not None for c in commands)
                        for pattern in (re.compile(rule['pattern']) for rule in rules))]
        activity, severity = map(int, re.fullmatch(r'activity_id=(\d+) AND severity_id=(\d+)',
                                                   p['late_predicate']).groups())
        out[10] = [(e.eventid, e.attributes) for e in events
                   if (e.activity_id, e.severity_id) == (activity, severity)]
        out[9] = [(len(out[10]),)]
        hunt = re.compile(app.powershell_hunt['pattern'])
        out[11] = [(e.eventid, e.eventtime, e.cid, e.sid, e.process__file__name, e.process__cmd_line)
                   for e in launch if e.process__file__name in ('powershell.exe','powershell','pwsh.exe','pwsh')
                   and hunt.search(e.process__cmd_line or '')]
        out[13] = counts((e.eventtype, HTTP[k][0]) for e in http for k in ('domain','agent')
                         if e[k] is not None)
        out[15] = []
        out[16] = [(len(events),)]
        out[16, 'numeric'] = [(sum(e.activity_id for e in events), sum(e.severity_id for e in events))]
        for tier,point in p.get('points', {}).items():
            rows = [(e.eventid, e.attributes) for e in events if e.eventid == point['id']]
            if len(rows) != 1:
                raise RuntimeError('Q17 requires exactly one row per target')
            for stage in ('base','tenant','kind','machine'):
                out[17,tier+'-'+stage] = rows
        out[18] = out[7]
        for width in (2, 20, 200):
            out[18, str(width)] = [r[:width] for r in out[7]]
        tenant = [e for e in events if e.cid == customer]
        latest = sorted(sorted(tenant, key=lambda e: e.eventid), key=lambda e: e.eventtime, reverse=True)
        out[19] = [(e.eventtime, e.eventid, e.eventtype, e.severity_id) for e in latest[:100]]
        if 'Q54' in app.choice['ids']:
            self.eligible = sparse_events(events)
        if 'Q55' in app.choice['ids']:
            out[55] = [(e.eventid,) for e in http if e.domain in app.watchlist]
        if 'Q56' in app.choice['ids']:
            out[56] = above_mean_traffic(net)
            out[56, 'filtered'] = above_mean_traffic(net, customer, p['machine'][1:-1])
        if 'Q57' in app.choice['ids']:
            out[57] = boolean_matches(events)
        if 'Q58' in app.choice['ids']:
            out.update(network_neighbors(net))
        if 'Q59' in app.choice['ids']:
            for case,key in [('base',lambda e: e.dst_endpoint__port),
                             ('endpoint',lambda e: (e.dst_endpoint__ip,e.dst_endpoint__port))]:
                out[59,case], self.evidence['Q59',case] = running_traffic(net,key)
        if {'Q60','Q61'}.intersection(app.choice['ids']):
            out.update(machine_activity(events, start))
        if 'Q63' in app.choice['ids']:
            out[63] = union_report(events, p['union_customers'])
        out[20] = [(cid, len({e.eventid for e in rows}), len({e.sid for e in rows}))
                   for cid, rows in group(events, lambda e: e.cid).items()]
        if 'Q21' in app.choice['ids']:
            machines = group(events, machine)
            out[21] = [(*key, peak(rows)) for key, rows in machines.items()]
            out[21,'range-5m'] = [(*key, time_peak(rows)) for key, rows in machines.items()]
        if 'file_pattern' in p:
            files = Counter(e.file__name.lower() for e in by_type['file_activity']
                            if e.file__path.endswith(p['file_pattern'][2:-1]))
            out[22] = sorted(((k, v) for k,v in files.items() if v >= p['file_min']),
                             key=lambda r: (-r[1], r[0]))[:100]
        self.rates = sorted(Counter(e.sid for e in events).values())
        out[30] = [(*row[:3], 0, row[3]) for row in out[1]]
        out[30] += counts((e.cid, e.eventtype, None, 1) for e in events)
        out[30] += counts((e.cid, None, None, 3) for e in events) + [(None, None, None, 7, len(events))]
        out[45] = [(cid, sum(e.traffic__bytes_in + e.traffic__bytes_out for e in rows),
                    sum(e.traffic__bytes for e in rows if e.dst_endpoint__port == 443))
                   for cid, rows in group(net, lambda e: e.cid).items()]
        out[46] = sorted((e.eventtime, e.eventid, e.cid, e.sid) for e in events)
        out[47] = {(e.eventid,) for e in http + tenant}

    def joins(self, app, p, events):
        def read(name):
            return app.sql('SELECT * FROM ' + app.views[name]).collect()

        out = self.expected
        fleet = {machine(m): m for m in read('inventory')}
        if 'Q62' in app.choice['ids']:
            out[62] = risk_report(events, fleet)
        people = group(read('history'), machine)
        scores = {x.eventid: x for x in read('enrichment')}
        versions = group(read('versions'), lambda x: x.eventid)
        if set(app.choice['ids']).intersection(EXTRA):
            from analytics_extended_reference import extended_rows
            out.update(extended_rows(events, fleet, people, scores, versions, p, app.choice['ids']))
            if not set(app.choice['ids']).difference(EXTRA):
                return
        out[23] = counts((fleet[machine(e)].department, e.eventtype) for e in events)
        selected = {k for k,m in fleet.items() if m.is_critical and m.region == p['region'][1:-1]}
        out[24] = out[33] = counts((e.eventtype,) for e in events if machine(e) in selected)
        for q in (25, 31):
            risks = defaultdict(list)
            for e in events:
                if e.eventid in scores and (q == 25 or (e.eventtype == 'http_activity' and machine(e) in selected)):
                    x = scores[e.eventid]
                    risks[e.cid if q == 25 else fleet[machine(e)].department, x.classification].append(x.risk_score)
            out[q] = [(*k, len(v), sum(v)) for k,v in risks.items()]
        out[32] = out[25]
        out[26] = [(k, len(v), max(x.risk_score for x in v)*len(v) - sum(x.risk_score for x in v))
                   for k,v in group(scores.values(), lambda x: x.classification).items()]
        cutoff = datetime.fromisoformat(p['start'][1:-1]) + timedelta(minutes=1)
        out[27] = fleet.keys() - {machine(e) for e in events if e.eventtime < cutoff}
        out[28] = [tuple(max(rows, key=lambda x: x.version)) for rows in versions.values()]
        out[34] = counts((m.department,) for e in events for m in people[machine(e)]
                         if m.valid_from <= e.eventtime < m.valid_until)
        if sum(n for _, n in out[34]) != len(events):
            raise RuntimeError('Invalid inventory validity intervals')

    def http(self, app, p, http):
        out = self.expected
        chosen = p['chosen_domain'][1:-1]
        out[35] = [(e.eventid, e.domain) for e in http]
        out[36] = [(sum(e.domain == chosen for e in http),)]
        out[37] = [(sum('store' in json.loads(e.categories) for e in http),)]
        out[38] = []
        chars, hosts = defaultdict(list), []
        tenants = {e.cid: [] for e in http}
        domains = {r.domain for r in app.sql('SELECT * FROM ' + app.views['domains']).collect()}
        for e in http:
            headers = json.loads(e.headers) if e.headers else None
            tags = None
            if headers is not None:
                tags = json.dumps([h['value'].upper() for h in headers if h['name'].startswith('X-Tag-')],
                                  separators=(',', ':'))
                tenants[e.cid].append(sum(len(h['value']) for h in headers))
                for h in headers:
                    chars[h['name']].append(len(h['value']))
                    if h['name'] == 'Host' and h['value'] in domains:
                        hosts.append((h['value'],))
            out[38].append((e.eventid, tags))
        out[39] = [(k, len(v), sum(v)) for k,v in chars.items()]
        out[40] = [(k, sum(v) if v else None) for k,v in tenants.items()]
        out[41] = [(*k, len(v), sum(len(e.url) for e in v))
                   for k,v in group(http, lambda e: (e.domain, e.agent)).items()]
        out[42] = [(e.eventid, e.domain, e.agent, e.url) for e in http if e.domain == chosen]
        out[43] = counts(hosts)
        urls = [(k, len({e.url for e in v}), sum(e.http_response__body_length for e in v))
                for k,v in group(http, lambda e: e.domain).items()]
        out[44] = sorted(urls, key=lambda r: (-r[1], r[0]))[:100]
        out[48] = []
        for cid, rows in group(http, lambda e: e.cid).items():
            total = sum(e.http_response__latency for e in rows)
            n = sum(e.http_response__latency * len(rows) > total for e in rows)
            if n:
                out[48].append((cid, n))

    def check(self, qid, case, frame, output, collected=None):
        q = int(qid[1:])
        if q == 54:
            return check_unordered_limit(self.eligible, collected)
        if q == 29:
            return check_estimates(self.rates, output)
        if q == 79:
            return check_latency(self.expected[79],case,output)
        if q == 82:
            return check_averages(self.expected[82,case],output,case.endswith('-duplicate'))
        key = (q, case) if (q, case) in self.expected else q
        rows = self.expected[key]
        if key not in self.hashes:
            self.hashes[key] = fingerprint(rows)
        if self.hashes[key] != list(map(str, output['fingerprint'])):
            raise RuntimeError(f"{qid} mismatch: expected {self.hashes[key]}, got {output['fingerprint']}")
        if q in (2, 19, 22, 44, 46) and (collected if collected is not None else frame.collect()) != rows:
            raise RuntimeError(f'{qid} failed ordered comparison')
        return 'exact'

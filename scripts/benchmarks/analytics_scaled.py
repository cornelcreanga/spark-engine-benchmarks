"""Scale checks without collecting the event table on the driver."""
from analytics_queries import cases, suite
from analytics_extended import SKEW_JOIN_FIELDS, check_averages, check_latency
from analytics_planning import CUSTOMERS, EVENT_TYPES
from analytics_reference import check_estimates, fingerprint


# Use an independent expression for the pre-sort control, without the measured LIMIT.
SPARSE_EVENTS = "substr(eventid, -4) IN ('0000', '0001')"


def reference_case(qid, case):
    """Choose one control for equivalent cases, independent of physical layout."""
    if qid in ('Q66','Q67','Q71','Q82'):
        suffix = {'Q66':'literal','Q82':'conditional'}.get(qid,'base')
        return qid, case.rsplit('-',1)[0]+'-'+suffix
    if qid == 'Q88':
        return qid, 'direct'
    if qid == 'Q75':
        return qid, case.split('-hits-')[1].split('-')[0]+'-hits'
    if qid in ('Q73','Q78','Q80','Q83','Q85'):
        return qid, {'Q73':'grouped','Q78':'typed','Q80':'narrow'}.get(qid,'combined')
    if qid == 'Q62':
        return qid, 'compact'
    if qid == 'Q63':
        return qid, 'branches-1'
    if qid == 'Q17':
        return qid, case.split('-')[0] + '-base'
    if qid in ('Q55', 'Q57') or (qid == 'Q56' and case != 'filtered') or (
            qid == 'Q58' and case == 'reverse'):
        return qid, 'base' if qid != 'Q55' else 'in-10'
    return {'Q32': 'Q25', 'Q33': 'Q24'}.get(qid, qid), case


def check_order(frame, expected):
    """Validate all Q46 sort keys, returning only bounds and a count per partition."""
    def partition(rows):
        first = previous = None
        total = 0
        for row in rows:
            key = row[0], row[1]
            if previous is not None and previous >= key:
                raise ValueError('Q46 sort inversion or duplicate within partition')
            if first is None:
                first = key
            previous = key
            total += 1
        if total:
            yield first, previous, total

    parts = frame.rdd.mapPartitions(partition).collect()
    if (sum(part[2] for part in parts) != expected or
            any(a[1] >= b[0] for a,b in zip(parts, parts[1:]))):
        raise RuntimeError('Q46 ordering or cardinality differs across partitions')


class ScaleReference:
    """Compare with Spark over the pre-sort MAP, plus independent invariants.

    Same-engine differential checks catch layout and sort regressions. They do
    not replace the smoke fixture's independent Python implementation of SQL.
    """
    def __init__(self, app, state, params):
        self.app = app
        self.params = params
        self.evidence = {}
        self.hashes = {}
        self.averages = {}
        self.ordered = {}
        self.checked_order = False
        self.controls = {}
        src = state['tables']['map']
        self.source = f"{src['table']} VERSION AS OF {src['inputSnapshot']}"
        distribution = state['distribution']
        self.rows = distribution['rows']
        self.enriched_http = distribution['httpJoins']['both']
        halves = distribution['halfHour']
        self.cardinality = {
            ('Q14','base'): distribution['correlation']['rapid'],
            ('Q60','base'): halves['firstOnly'] + halves['secondOnly'] + halves['both'],
            ('Q61','base'): halves['both'], ('Q61','except'): halves['firstOnly'],
            ('Q61','intersect-all'): halves['intersectAll'], ('Q61','except-all'): halves['exceptAll'],
            ('Q63','branches-1'): CUSTOMERS * len(EVENT_TYPES),
        }
        ids = set(app.choice['ids'])
        if 'Q88' in ids:
            self.cardinality['Q88','direct'] = self.rows
            self.controls['Q88','direct'] = f"""SELECT {','.join(SKEW_JOIN_FIELDS)},
                CASE WHEN substr(eventid,1,2) < '33' THEN 'unknown' ELSE eventtype END AS resolved_type
                FROM {self.source}"""
        if 'Q22' in ids:
            self.cardinality['Q22','base'] = min(100, app.filename_selection['kept'])
        if 'Q29' in ids:
            self.rates = sorted(r.n for r in app.sql(
                f'SELECT count(*) n FROM {self.source} GROUP BY sid').collect())
        if 'Q54' in ids:
            self.eligible = app.sql(
                f"SELECT count(*) FROM {self.source} WHERE {SPARSE_EVENTS}").first()[0]
        if 'Q59' in ids:
            for case,fields in [('base','dst_endpoint__port'),('endpoint','dst_endpoint__ip,dst_endpoint__port')]:
                self.evidence['Q59',case] = app.sql(f"""SELECT count(*) windowPartitions,
                        max(n) largestWindowRows FROM (SELECT count(*) n FROM {self.source}
                        WHERE eventtype='network_activity' GROUP BY {fields})""").first().asDict()
        if 'Q79' in ids:
            self.latency = app.sql(f"""SELECT http_response__latency,count(*) FROM {self.source}
                WHERE eventtype='http_activity' AND http_response__latency IS NOT NULL
                GROUP BY http_response__latency ORDER BY http_response__latency""").collect()
        needed = ids | {base for variant,base in [('Q32','Q25'),('Q33','Q24')] if variant in ids}
        for query in suite(app.assets,ids):
            qid = query['id']
            if qid not in needed:
                continue
            # Re-render the logical operation against the original MAP snapshot.
            values = dict(params, map=self.source)
            for _,case,template,rendered in cases(dict(query, layouts=['map']),values,app.shared):
                if qid == 'Q75':
                    key = reference_case(qid,case)
                    if case.endswith('-base'):
                        self.controls[key] = template.format(**dict(rendered,event_ids=rendered['hit_ids']))
                    self.cardinality[key] = rendered['evidence']['hits']
                    continue
                if qid == 'Q70':
                    port = params['blocked_port']
                    predicate = f'dst_endpoint__port <> {port}'
                    if case.startswith('empty-'):
                        predicate = 'true'
                    elif not case.endswith('-base'):
                        predicate += ' OR dst_endpoint__port IS NULL'
                    elif case == 'null-base':
                        predicate = 'false'
                    self.controls[qid,case] = f'SELECT eventid,dst_endpoint__port FROM {self.source} WHERE {predicate}'
                    continue
                if reference_case(qid,case) != (qid,case):
                    continue
                self.controls[qid,case] = template.format(**rendered)
        self.controls['Q26','unhinted'] = f"""SELECT classification,count(*),
            max(risk_score)*count(*)-sum(risk_score) FROM {params['enrichment']} GROUP BY classification"""
        self.controls['Q28','base'] = f"""SELECT eventid,max(version),max_by(risk_score,version)
            FROM {params['versions']} GROUP BY eventid"""
        self.controls['Q46','base'] = f'SELECT eventtime,eventid,cid,sid FROM {self.source}'

    def prepare(self, qid, case):
        key = reference_case(qid, case)
        if qid in ('Q29','Q54','Q79') or key in self.hashes or key in self.averages:
            return
        text = self.controls[key]
        print('Checking control', *key, flush=True)
        frame = self.app.sql(text)
        if qid == 'Q82':
            values = list(frame.first())
            self.averages[key] = values
            self.app.save('-'.join(key)+'-control.json',dict(sql=text,averages=values))
            return
        if qid in ('Q02','Q19','Q22','Q44'):
            rows = frame.collect()  # Each of these templates has LIMIT 100.
            self.ordered[key] = rows
            result = fingerprint(rows)
        elif qid == 'Q31':
            rows = frame.collect()  # At most 12 departments × 65 classifications.
            if sum(row.n for row in rows) != self.enriched_http:
                raise RuntimeError('Q31 group counts disagree with prepared HTTP join selectivity')
            result = fingerprint(rows)
        else:
            result = self.app.consume(frame)['fingerprint']
        self.hashes[key] = result
        self.app.save('-'.join(key)+'-control.json', dict(sql=text, fingerprint=result))

    def check(self, qid, case, frame, output, collected=None):
        if qid == 'Q29':
            return check_estimates(self.rates, output)
        if qid == 'Q54':
            if collected is None or len(collected) != min(100,self.eligible):
                raise RuntimeError('Q54 incorrect result count')
            ids = {row[1] for row in collected}
            if len(ids) != len(collected):
                raise RuntimeError('Q54 duplicate event')
            if ids:
                values = ','.join(map(self.app.shared.literal, sorted(ids)))
                expected = self.app.sql(f"""SELECT eventtime,eventid,eventtype,severity_id
                    FROM {self.source} WHERE {SPARSE_EVENTS} AND eventid IN ({values})""").collect()
                if set(expected) != set(collected):
                    raise RuntimeError('Q54 returned a row outside the filtered input')
            return dict(eligibleRows=self.eligible, validatedRows=len(ids), orderRequired=False)
        key = reference_case(qid, case)
        if qid == 'Q79':
            return check_latency(self.latency,case,output)
        if qid == 'Q82':
            expected = self.averages[key]
            if case.endswith('-duplicate'):
                panel = next(p for p in self.params['traffic_bands'] if case == p['label']+'-duplicate')
                expected = expected + [panel['evidence']['counts'][-1]]
            return check_averages(expected,output,case.endswith('-duplicate'))
        expected = 1 if qid == 'Q17' else self.cardinality.get(key)
        if expected is not None and int(output['fingerprint'][0]) != expected:
            raise RuntimeError(f'{qid} {case} disagrees with the prepared cardinality')
        if self.hashes[key] != output['fingerprint']:
            raise RuntimeError(f'{qid} {case} differs from control {key}')
        if key in self.ordered and (collected if collected is not None else frame.collect()) != self.ordered[key]:
            raise RuntimeError(f'{qid} returned the wrong ordering')
        if qid == 'Q46' and not self.checked_order:
            check_order(frame, self.rows)
            self.checked_order = True
        if qid == 'Q16' and case == 'base' and output['samples'] != [f'[{self.rows}]']:
            raise RuntimeError('Q16 count differs from the prepared table')
        if qid in ('Q50','Q51','Q52'):
            count = int(output['fingerprint'][0] if qid=='Q51' else output['samples'][0][1:].split(',')[0])
            if count != self.app.page_selection['windowRows']:
                raise RuntimeError('Page probes differ in selectivity')
        return dict(control='-'.join(key), comparison='distributed fingerprint')

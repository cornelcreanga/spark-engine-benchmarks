"""SQL rendering and validation for local and distributed analytics."""
import hashlib
import json
import re
import time
from collections import Counter
from itertools import count, islice

from analytics_pages import PAGE_IDS, distributed_pages, inspect_pages, page_parameters, select_pages
from analytics_suites import SUITES, selection
from analytics_diagnostics import (nested_cases, page_geometry, physical_evidence, selective_cases,
                                   trace_summary, coverage, write_csv)
from analytics_tables import HTTP, LAYOUTS, mixed_variant


def suite(folder):
    queries = []
    for path in ('queries.json','analytics-v1.json'):
        queries.extend(json.loads((folder/path).read_text()))
    if tuple(q['id'] for q in queries) != SUITES['full']:
        raise ValueError('Query registry must match the full suite in ID order')
    return queries


def domain_lists(domains, sizes):
    """Keep the same hits, interleaved with distinct misses in a stable order."""
    present = {d for d in domains if d is not None}
    if not sizes or sizes != sorted(set(sizes)) or not 0 < sizes[0] < len(present):
        raise ValueError('Q55 needs increasing sizes and both matching and nonmatching domains')

    def rank(domain):
        return hashlib.sha256(domain.encode()).digest()

    hits = sorted(present, key=rank)[:sizes[0]]
    candidates = (f'd{i}.example' for i in count(1))
    misses = list(islice((d for d in candidates if d not in present), sizes[-1] - len(hits)))
    return {size: sorted(hits + misses[:size-len(hits)], key=rank) for size in sizes}


def join_evidence(plan):
    """Report operators observed in the static Spark plan, independent of SQL hints."""
    return dict(joins=re.findall(r'\b(\w+Join)\b', plan),
                eventIdExchanges=len(re.findall(r'Exchange hashpartitioning\(eventid#', plan)))


class Queries:
    distributed = False

    def selected(self):
        queries = suite(self.assets)
        self.choice = selection(getattr(self.args, 'suite', None), self.args.query_ids)
        self.save('suite-selection.json', self.choice)
        self.save('query-suite.json', queries)
        return [q for q in queries if q['id'] in self.choice['ids']]

    def calibration(self, queries):
        self.check_regex_fixtures()
        self.late_filter = self.choose_late_filter()
        self.zero_match = self.choose_zero_match()
        self.powershell_selection = self.powershell_population()
        self.save('late-filter-selection.json', self.late_filter)
        self.save('zero-match-selection.json', self.zero_match)
        source = self.views['map']
        rows = self.sql(f"""SELECT element_at(attributes,'http_request.url.domain') domain,
                        element_at(attributes,'http_request.user_agent') agent,count(*) n
                        FROM {source} WHERE eventtype='http_activity' GROUP BY domain,agent""").collect()
        keys = {}
        for role, name in [('shredded','domain'), ('residual','agent')]:
            counts = Counter()
            for row in rows:
                counts[row[name]] += row.n
            chosen = min(counts, key=lambda val: (-counts[val],val))
            keys[role] = dict(key=HTTP[name][0], sqlType='string', value=chosen,
                              scope="eventtype='http_activity'", expectedMatches=counts[chosen])
        # These roles are template placeholders only. No physical shredding claim.
        self.save('http-keys.json', list(keys.values()))
        params = self.parameters(keys, False)
        probe = self.sql(f'SELECT eventid,cid,sid,eventtype FROM {source} ORDER BY eventid LIMIT 1').first()
        region = self.sql(f"""SELECT region,count(*) n FROM {self.views['inventory']} m JOIN {source} e
                ON e.cid=m.cid AND e.sid=m.sid WHERE is_critical GROUP BY region ORDER BY n DESC,region""").first()
        if not region:
            raise RuntimeError('No matching critical machine for Q24')
        file = self.sql(f"""SELECT file__name,count(*) n FROM {source} WHERE eventtype='file_activity'
                        GROUP BY file__name HAVING count(*)>=2 ORDER BY n DESC,file__name LIMIT 1""").first()
        if not file:
            raise RuntimeError('No recurring filename for Q22')
        lit = self.shared.literal
        params.update(self.views)
        params.update(id=lit(probe.eventid), cid=lit(probe.cid), sid=lit(probe.sid),
                      kind=lit(probe.eventtype), region=lit(region.region),
                      chosen_domain=lit(keys['shredded']['value']),
                      file_pattern=lit('%.'+file.file__name.rsplit('.',1)[-1]))
        for query in queries:
            if 'listSizes' in query:
                lists = domain_lists((r.domain for r in rows), query['listSizes'])
                self.watchlist = set(lists[min(lists)])
                for size, names in lists.items():
                    params[f'domains_{size}'] = ','.join(map(lit, names))
                self.save('domain-list-selection.json', dict(
                    sizes=list(lists), matchingDomains=sorted(self.watchlist),
                    httpRows=sum(r.n for r in rows), matchingRows=sum(r.n for r in rows if r.domain in self.watchlist)))
        if any(q['id'] in PAGE_IDS for q in queries):
            if self.distributed:
                total = self.stats(self.map)['rows']
                self.page_selection = distributed_pages(self, source, total)
                paths = {r[0] for r in self.sql(f'SELECT file_path FROM {self.map}.files').collect()}
            else:
                events = self.sql(f'SELECT eventid,eventtime,eventtype,cid,sid,_file path,_pos pos FROM {source}').collect()
                total = len(events)
                self.page_selection = select_pages(events)
                self.locations = {e.eventid:(e.path,e.pos) for e in events}
                paths = {e.path for e in events}
            self.save('page-index-selection.json', self.page_selection)
            groups = inspect_pages(self, paths, 'selective-decoding' in self.choice['diagnostics'])
            self.page_groups = groups
            if 'selective-decoding' in self.choice['diagnostics']:
                self.geometry = page_geometry(groups, self.locations)
            if sum(g['rows'] for g in groups) != total:
                raise RuntimeError('Page index inventory disagrees with the pinned row count')
            self.save('page-index-pages.json', groups)
            params.update(page_parameters(self.page_selection, lit))
        self.save('parameters.json',params)
        return params

    def run_queries(self, state):
        from analytics_reference import Reference, fingerprint
        queries = self.selected()
        if not self.distributed and state['distribution']['rows'] > 50000:
            raise ValueError('The local reference is bounded to 50,000 rows')
        params = self.calibration(queries)
        if self.distributed:
            from analytics_scaled import ScaleReference
            reference = ScaleReference(self, state, params)
        else:
            reference = Reference(self, params)
        summary = []
        features = {q['id']:q['feature'] for q in queries}
        runs = self.workload(queries, params, reference)
        if getattr(self, 'rotating', False):
            runs = self.rotating_workload(queries, params, reference, state)
        for qid, layout, case, text, evidence in runs:
            name = '-'.join([qid,layout,case])
            (self.root/(name+'.sql')).write_text(text+';\n')
            if self.distributed:
                reference.prepare(qid, case)
            for rep in range(1-self.args.warmups, self.args.repetitions+1):
                label = f'{name}-{rep}' if rep else name+'-warmup'
                print('Executing',label,flush=True)
                details = dict(evidence)

                def execute():
                    start = time.perf_counter()
                    frame = self.sql(text)
                    if qid == 'Q55':
                        details['sqlCreationSeconds'] = time.perf_counter() - start
                    if qid in ('Q19','Q54'):
                        # The terminal collect lets Spark stop requesting partitions.
                        # Save this exact result for validation, since a rerun may
                        # return a different valid subset without ORDER BY.
                        rows = frame.collect()
                        output = dict(fingerprint=fingerprint(rows), samples=[str(r) for r in rows[:1]])
                        return frame, output, rows
                    return frame, self.consume(frame), None

                reads = None
                trace = self.lib.benchmarks.LocalReadTrace if self.args.trace_reads else None
                if trace:
                    trace.begin()
                try:
                    frame, output, collected = self.measured(label, execute, query=qid, table=layout,
                                                             case=case, warmup=rep==0, repetition=rep)
                finally:
                    if trace:
                        ranges = json.loads(trace.finish())
                        self.save(label+'-reads.json', ranges)
                        reads = trace_summary(ranges, getattr(self, 'page_groups', []))
                physical = frame._jdf.queryExecution().executedPlan()
                plan = physical.toString()
                scans, operators = physical_evidence(physical)
                (self.root/(label+'.plan.txt')).write_text(plan)
                self.save(label+'-output.json',output)
                if case == 'base':
                    feature = features[qid]
                    self.shared.check_late_filter_output(feature, output, self.late_filter)
                    self.shared.check_powershell_hunt(feature, output, self.powershell_selection)
                verdict = reference.check(qid, case, frame, output, collected)
                if not rep:
                    continue
                summary.append(dict(label=label, query=qid, case=case, table=layout, evidence=details,
                                    plan={**join_evidence(plan), **operators},
                                    scans=scans, localReads=reads,
                                    fingerprint=output['fingerprint'], validation=verdict))
                self.save('query-validation.json',summary)
        self.save('powershell-hunt-selection.json',self.powershell_selection)
        self.report(state, summary)

    def rotating_workload(self, queries, params, reference, state):
        for layout in LAYOUTS:
            batch = [dict(q, layouts=[layout]) for q in queries if layout in q.get('layouts',['map'])]
            if not batch:
                continue
            if layout == 'map':
                yield from self.workload(batch, params, reference)
            else:
                with self.temporary_layout(layout, state) as table:
                    yield from self.workload(batch, dict(params, **{layout:table}), reference)

    def workload(self, queries, params, reference):
        hits = {}
        if 'selective-decoding' in self.choice['diagnostics']:
            pages, _, mapping = self.geometry
            for number in (10,15,17,51):
                hits[f'Q{number:02}'] = coverage([r[0] for r in reference.expected[number]], pages, mapping)
            hits['Q09'] = hits['Q10']
            hits['Q52'] = coverage([r[0] for r in reference.expected[52,'payload']], pages, mapping)
        for query in queries:
            qid = query['id']
            for layout, case, template, rendered in cases(query, params, self.shared):
                layout = {'Q26':'enrichment', 'Q28':'versions', 'Q32':'aligned'}.get(qid, layout)
                text = self.shared.render_query_sql(dict(query,sql=template),rendered)
                details = reference.evidence.get((qid,case), hits.get(qid,{}))
                if 'listSizes' in query:
                    details = dict(listSize=rendered['list_size'], sqlBytes=len(text.encode()),
                                   matchingDomains=len(self.watchlist))
                yield qid, layout, case, text, details
        for diagnostic in self.choice['diagnostics']:
            if diagnostic == 'selective-decoding':
                variants = selective_cases(self, params, reference)
            elif diagnostic == 'nested':
                layouts = ((layout,layout_fields(layout,params,self.shared)) for layout in LAYOUTS)
                variants = nested_cases(params, reference, layouts)
            elif diagnostic == 'storage':
                from analytics_storage import storage_cases
                variants = storage_cases(self, params, reference)
            else:
                raise ValueError('Unknown diagnostic')
            for qid,layout,case,text,details in variants:
                if (int(qid[1:]),case) not in reference.expected:
                    raise RuntimeError('Missing reference for '+case)
                yield qid,layout,case,text,dict(diagnostic=diagnostic, **details)

    def report(self, state, summary):
        measured = {r['label']:r for r in map(json.loads,self.records.read_text().splitlines()) if 'query' in r and not r['warmup']}
        if len(measured) != len(summary) or set(measured) != {r['label'] for r in summary}:
            raise RuntimeError('Missing or duplicated query measurements')
        results = [dict(row, wallSeconds=measured[row['label']]['wallSeconds'],
                        taskMetrics=measured[row['label']]['taskMetrics']) for row in summary]
        if self.args.trace_reads and not any(r['localReads']['bytes'] for r in results):
            raise RuntimeError('No local Hadoop Parquet reads captured for this selection')
        write_csv(self.root/'diagnostics.csv',results)
        self.save('diagnostics.json',dict(selection=self.choice, results=results, unavailable=[
            'valuesDecoded','valuesSkipped','pagesDecompressed','decoderCpuTime','remoteRequests','remoteBytes',
            'cteMaterializedBytes'],
            notes='Page coverage describes matching rows in the files. Scan schemas are physical plan evidence. '
                  'Task input bytes and CPU include other work and do not establish selective decoding.'))
        self.save('summary.json',dict(queries=len(self.choice['ids']), cases=len(summary)//self.args.repetitions,
                  executions=len(summary), validated=len(summary), suites=self.choice['suites'],
                  version=state['version'], snapshots={k:v['snapshot'] for k,v in state['tables'].items()},
                  warmupsPerCase=self.args.warmups, repetitions=self.args.repetitions,
                  validation=('Spark control queries on the pre-sort MAP, equivalent queries and bounded checks.'
                              if self.distributed else 'Bounded Python reference over pinned inputs. Timings are local diagnostics.')))


def layout_fields(layout, params, shared):
    if layout not in LAYOUTS:
        raise ValueError('Unknown representation')
    values = dict(params, table=params[layout])
    for name,(path,dtype) in HTTP.items():
        if layout == 'mixed' and name == 'url':
            expr = mixed_variant(path)
        elif layout == 'mixed' and name == 'agent':
            expr = shared.attr_expr(path)
        elif layout in ('nested','mixed'):
            expr = 'http.'+name
        elif layout == 'variant':
            expr = shared.attr_expr(path,True,dtype)
        else:
            expr = shared.attr_expr(path)
            if dtype != 'string':
                expr = f"from_json({expr},'{dtype}',map('mode','FAILFAST'))"
        values[name] = expr
    return values


def cases(query, params, shared):
    for layout in query.get('layouts',['map']):
        values = layout_fields(layout,params,shared)
        if 'listSizes' in query:
            for size in query['listSizes']:
                yield layout, f'in-{size}', query['sql'], dict(
                    values, list_size=size, domain_list=values[f'domains_{size}'])
        elif 'widths' in query:
            for width in query['widths']:
                fields = values['wide_fields'] if width == 'all' else ','.join(values['wide_fields'].split(',')[:width])
                yield layout, str(width), query['sql'], dict(values,projection=fields)
        else:
            yield layout, 'base', query['sql'], values
            for name, sql in query.get('variants',{}).items():
                yield layout, name, sql, values
            for name, suffix in query.get('suffixes',{}).items():
                yield layout, name, query['sql']+suffix, values

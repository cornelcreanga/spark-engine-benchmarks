"""SQL rendering and validation for local and distributed analytics."""
import hashlib
import json
import re
import time
from collections import Counter
from itertools import count, islice

from analytics_pages import PAGE_IDS, distributed_pages, inspect_pages, page_parameters, point_candidates, select_pages
from analytics_planning import THRESHOLDS, policy_columns, union_panel, union_sql
from analytics_suites import ALL_IDS, EXTRA, SUITES, selection
from analytics_extended import calibrate, filter_settings
from analytics_timing import (case_medians, phase_intervals, repetition_target, timing_breakdown,
                              write_medians)
from analytics_diagnostics import (nested_cases, page_geometry, physical_evidence, selective_cases,
                                   trace_summary, coverage, write_csv, consumed_execution)
from analytics_tables import HTTP, LAYOUTS, mixed_variant


def suite(folder, requested=()):
    queries = []
    for path in ('queries.json','analytics-v1.json'):
        queries.extend(json.loads((folder/path).read_text()))
    if tuple(q['id'] for q in queries) != SUITES['full']:
        raise ValueError('Query registry must match the full suite in ID order')
    if set(requested).intersection(EXTRA):
        queries.extend(json.loads((folder/'analytics-extended.json').read_text()))
        if tuple(q['id'] for q in queries) != ALL_IDS:
            raise ValueError('Unexpected extended query registry')
    for query in queries:
        if 'analyticsPredicate' in query:
            query['sql'] += ' AND ' + query.pop('analyticsPredicate')
            query['description'] += ' Require the first contact within one second after the first lookup.'
    return queries


def restrict_layout(queries, choice, layout):
    """Select the cases for a single derived representation on a rotating run."""
    if layout not in LAYOUTS[1:] or choice['diagnostics']:
        raise ValueError('Layout retries require a standard derived layout')
    ids = [q['id'] for q in queries if q['id'] in choice['ids'] and layout in q.get('layouts', [])]
    if not ids:
        raise ValueError('No selected queries use this layout')
    return dict(choice, ids=ids, onlyLayout=layout)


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


def point_panel(app, source, tiers):
    """Return one row per volume quartile boundary, using one bounded aggregate per customer."""
    candidates = ','.join(
        f"min(if(eventid>='{pivot}' AND eventid<'d',struct(eventid,sid,eventtype,_file),null)) AS {tier}"
        for tier,pivot in zip(tiers,'48b',strict=True))
    rows = app.sql(f"""SELECT cid,count(*) n,{candidates} FROM {source}
                       GROUP BY cid ORDER BY n,cid""").collect()
    if len(rows) < len(tiers):
        raise RuntimeError('Q17 requires at least three customers')
    panel = {}
    for i,tier in enumerate(tiers,1):
        rank = i*len(rows)//4
        row = rows[rank]
        point = row[tier]
        if not point:
            raise RuntimeError('No interior UUID for Q17 ' + tier)
        panel[tier] = dict(cid=row.cid, customerRows=row.n, customerRank=rank+1,
                           id=point.eventid, sid=point.sid, kind=point.eventtype, path=point['_file'])
    return panel


def filename_selection(app, source, small):
    """Use a histogram so the driver never receives all file names or occurrence counts."""
    row = app.sql(f"""WITH names AS (
        SELECT regexp_extract(file__path,'[.]([a-zA-Z0-9]+)$',1) suffix,
               lower(file__name) filename,count(*) hits
        FROM {source} WHERE eventtype='file_activity' GROUP BY 1,2),
        frequencies AS (
            SELECT suffix,hits,count(*) n FROM names WHERE suffix<>'' GROUP BY suffix,hits),
        thresholds AS (
            SELECT suffix,hits,sum(n) OVER (PARTITION BY suffix) total,
                   sum(n) OVER (PARTITION BY suffix ORDER BY hits DESC) kept FROM frequencies)
        SELECT suffix,hits,total,kept,total-kept rejected FROM thresholds
        WHERE hits>=2 AND kept<total
        ORDER BY (kept>=1000) DESC, total DESC, abs(5*kept-3*total), suffix,hits LIMIT 1""").first()
    if not row or (not small and row.kept < 1000):
        raise RuntimeError('Q22 needs a selective HAVING with at least 1,000 survivors on scaled inputs')
    return row.asDict()


class Queries:
    distributed = False

    def selected(self):
        self.choice = selection(getattr(self.args, 'suite', None), self.args.query_ids)
        queries = suite(self.assets, self.choice['ids'])
        only = getattr(self.args, 'only_layout', None)
        if only:
            if not self.rotating:
                raise ValueError('Layout retries require rotating layouts')
            self.choice = restrict_layout(queries, self.choice, only)
        self.save('suite-selection.json', self.choice)
        self.save('query-suite.json', queries)
        return [q for q in queries if q['id'] in self.choice['ids']]

    def calibration(self, queries, state):
        exporting = getattr(self.args, 'phase', None) == 'export'
        if all(q['id'] in EXTRA for q in queries):
            # Avoid unrelated payload, regex and late-filter scans on large MAP inputs.
            params = dict(self.views, wide_fields=self.scalar_fields() +
                          ',ocsf_typed_map_digest(eventtype,attributes) AS attributes')
            calibrate(self, params, self.choice['ids'])
            self.save('parameters.json',params)
            return params
        if exporting:
            self.powershell_hunt = json.loads((self.assets/'powershell-hunt.json').read_text())
        else:
            self.check_regex_fixtures()
        self.late_filter = self.choose_late_filter()
        self.zero_match = self.choose_zero_match()
        if not exporting:
            self.powershell_selection = self.powershell_population()
            self.powershell_selection.update(expectedMatches=(state['sessions'] + 65_535) // 65_536,
                note='One positive per 65,536 launches, including one on the small correctness fixture.')
            self.save('powershell-hunt-selection.json', self.powershell_selection)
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
        lit = self.shared.literal
        params.update(self.views)
        distribution = state['distribution']
        params.update(region=lit(distribution['httpJoins']['region']),
                      chosen_domain=lit(keys['shredded']['value']))
        for query in queries:
            if query['id'] == 'Q63':
                params['union_customers'] = union_panel(self, source)
            if 'points' in query:
                params['points'] = point_panel(self, source, query['points'])
            if query['id'] == 'Q22':
                selected = filename_selection(self, source, distribution['rows'] <= 50000)
                self.filename_selection = selected
                self.save('filename-selection.json', selected)
                params.update(file_pattern=lit('%.'+selected['suffix']), file_min=selected['hits'])
            if 'listSizes' in query:
                lists = domain_lists((r.domain for r in rows), query['listSizes'])
                self.watchlist = set(lists[min(lists)])
                for size, names in lists.items():
                    params[f'domains_{size}'] = ','.join(map(lit, names))
                self.save('domain-list-selection.json', dict(
                    sizes=list(lists), matchingDomains=sorted(self.watchlist),
                    httpRows=sum(r.n for r in rows), matchingRows=sum(r.n for r in rows if r.domain in self.watchlist)))
        pages = any(q['id'] in PAGE_IDS for q in queries)
        if pages:
            if self.distributed:
                self.page_selection = distributed_pages(self, source, distribution['rows'])
            else:
                events = self.sql(f'SELECT eventid,eventtime,eventtype,cid,sid,_file path,_pos pos FROM {source}').collect()
                self.page_selection = select_pages(events)
                self.locations = {e.eventid:(e.path,e.pos) for e in events}
            self.save('page-index-selection.json', self.page_selection)
            params.update(page_parameters(self.page_selection, lit))
        if not exporting and (pages or 'points' in params):
            snapshot = state['tables']['map']['snapshot']
            partitions = dict(self.sql(f"""SELECT file_path,partition FROM {self.map}.files
                                      VERSION AS OF {snapshot} WHERE content=0""").collect())
            groups = inspect_pages(self, partitions, 'selective-decoding' in self.choice['diagnostics'],
                                   points='points' in params, pages_required=pages)
            self.page_groups = groups
            if 'selective-decoding' in self.choice['diagnostics']:
                self.geometry = page_geometry(groups, self.locations)
            if sum(g['rows'] for g in groups) != distribution['rows']:
                raise RuntimeError('Row group inventory disagrees with the pinned row count')
            if pages:
                self.save('page-index-pages.json', groups)
            if 'points' in params:
                self.point_stats = {tier:point_candidates(groups, partitions, point)
                                    for tier,point in params['points'].items()}
                self.save('point-selection.json', dict(points=params['points'], stages=self.point_stats))
        if set(self.choice['ids']).intersection(EXTRA):
            calibrate(self, params, self.choice['ids'])
        self.save('parameters.json',params)
        return params

    def run_queries(self, state):
        from analytics_reference import Reference, fingerprint
        queries = self.selected()
        if not self.distributed and state['distribution']['rows'] > 50000:
            raise ValueError('The local reference is bounded to 50,000 rows')
        params = self.calibration(queries, state)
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
            times = []
            policy = self.args.sampling
            for rep in range(1-self.args.warmups, policy['maxRepetitions']+1):
                label = f'{name}-{rep}' if rep else name+'-warmup'
                print('Executing',label,flush=True)
                details = dict(evidence)

                def execute():
                    start = time.perf_counter()
                    frame = self.reader.sql(text) if self.args.engine=='comet' else self.sql(text)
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
                    reader = self.reader if self.args.engine == 'comet' else self.spark
                    with filter_settings(reader, qid, case) as settings:
                        details.update(settings)
                        (frame, output, collected), record = self.measured(
                            label, execute, query=qid, table=layout, case=case, warmup=rep==0,
                            repetition=rep, return_record=True)
                finally:
                    if trace:
                        ranges = json.loads(trace.finish())
                        self.save(label+'-reads.json', ranges)
                        reads = trace_summary(ranges, getattr(self, 'page_groups', []))
                execution = consumed_execution(frame._jdf, collected is not None)
                intervals = phase_intervals(execution)
                if collected is None:
                    intervals.extend(phase_intervals(frame._jdf.queryExecution()))
                timing = timing_breakdown(record['wallSeconds'], record['taskMetrics'], intervals)
                physical = execution.executedPlan()
                plan = physical.toString()
                if qid in ('Q66','Q67'):
                    details.update(dynamicPruningInPlan='dynamicpruning' in plan.lower(),
                                   runtimeBloomFilterInPlan='bloom_filter' in plan.lower())
                scans, operators = physical_evidence(physical)
                (self.root/(label+'.plan.txt')).write_text(plan)
                self.save(label+'-output.json',output)
                if case == 'base' and qid not in EXTRA:
                    feature = features[qid]
                    self.shared.check_late_filter_output(feature, output, self.late_filter)
                    self.shared.check_powershell_hunt(feature, output, self.powershell_selection)
                verdict = reference.check(qid, case, frame, output, collected)
                if not rep:
                    continue
                summary.append(dict(label=label, query=qid, case=case, table=layout, evidence=details,
                                    repetition=rep, **timing,
                                    plan={**join_evidence(plan), **operators},
                                    scans=scans, localReads=reads,
                                    fingerprint=output['fingerprint'], validation=verdict))
                self.save('query-validation.json',summary)
                times.append(record['wallSeconds'])
                if rep == repetition_target(policy, times):
                    break
        if hasattr(self, 'powershell_selection'):
            self.save('powershell-hunt-selection.json',self.powershell_selection)
        self.report(state, summary)

    def rotating_workload(self, queries, params, reference, state):
        only = self.choice.get('onlyLayout')
        for layout in ((only,) if only else LAYOUTS):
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
            for number in (10,15,51):
                hits[f'Q{number:02}'] = coverage([r[0] for r in reference.expected[number]], pages, mapping)
            hits['Q09'] = hits['Q10']
            hits['Q52'] = coverage([r[0] for r in reference.expected[52,'payload']], pages, mapping)
        for query in queries:
            qid = query['id']
            for layout, case, template, rendered in cases(query, params, self.shared):
                layout = {'Q26':'enrichment', 'Q28':'versions', 'Q32':'aligned'}.get(qid, layout)
                text = self.shared.render_query_sql(dict(query,sql=template),rendered)
                details = reference.evidence.get((qid,case), hits.get(qid,{}))
                if 'panel' in query:
                    details = dict(rendered.get('evidence', {}), sqlBytes=len(text.encode()))
                if 'points' in query:
                    tier, stage = case.split('-')
                    details = dict(params['points'][tier], **self.point_stats[tier][stage])
                    if 'selective-decoding' in self.choice['diagnostics']:
                        details.update(coverage([details['id']], pages, mapping))
                if 'listSizes' in query:
                    details = dict(listSize=rendered['list_size'], sqlBytes=len(text.encode()),
                                   matchingDomains=len(self.watchlist))
                if qid == 'Q62':
                    details = dict(sqlBytes=len(text.encode()), policyThresholds=len(THRESHOLDS))
                if qid == 'Q63':
                    details = dict(sqlBytes=len(text.encode()), branchCount=rendered['branch_count'])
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
        records = [r for r in map(json.loads,self.records.read_text().splitlines()) if 'query' in r and not r['warmup']]
        measured = {r['label']:r for r in records}
        if (len(records) != len(measured) or len(measured) != len(summary)
                or set(measured) != {r['label'] for r in summary}):
            raise RuntimeError('Missing or duplicated query measurements')
        results = [dict(row, wallSeconds=measured[row['label']]['wallSeconds'],
                        taskMetrics=measured[row['label']]['taskMetrics']) for row in summary]
        if self.args.trace_reads and not any(r['localReads']['bytes'] for r in results):
            raise RuntimeError('No local Hadoop Parquet reads captured for this selection')
        medians = case_medians(results, self.args.sampling)
        write_medians(self.root/'case-medians.csv', medians)
        write_csv(self.root/'diagnostics.csv',results)
        self.save('diagnostics.json',dict(selection=self.choice, results=results, unavailable=[
            'valuesDecoded','valuesSkipped','pagesDecompressed','decoderCpuTime','remoteRequests','remoteBytes',
            'cteMaterializedBytes'],
            notes='Page coverage describes matching rows in the files. Scan schemas are physical plan evidence. '
                  'Task input bytes and CPU include other work and do not establish selective decoding.'))
        self.save('summary.json',dict(queries=len(self.choice['ids']), cases=len(medians),
                  executions=len(summary), validated=len(summary), suites=self.choice['suites'],
                  sampling=self.args.sampling, caseMedians=medians,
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
        if 'panel' in query:
            for entry in params[query['panel']]:
                for name, sql in {'base':query['sql'], **query['variants']}.items():
                    yield layout, entry['label']+'-'+name, sql, dict(values, **entry)
        elif query['id'] == 'Q62':
            for name in ('compact', 'expanded'):
                yield layout, name, query['sql'], dict(values, policy_columns=policy_columns(name == 'expanded'))
        elif 'branchCounts' in query:
            for n in query['branchCounts']:
                sql = union_sql(query['sql'], values['table'], values['union_customers'], n, shared.literal)
                yield layout, f'branches-{n}', '{statement}', dict(values, statement=sql, branch_count=n)
        elif 'points' in query:
            for tier in query['points']:
                point = params['points'][tier]
                probe = {k:shared.literal(point[k]) for k in ('id','cid','sid','kind')}
                for stage,suffix in {'base':'', **query['suffixes']}.items():
                    yield layout, tier+'-'+stage, query['sql']+suffix, dict(values, **probe)
        elif 'listSizes' in query:
            for size in query['listSizes']:
                yield layout, f'in-{size}', query['sql'], dict(
                    values, list_size=size, domain_list=values[f'domains_{size}'])
        elif 'widths' in query:
            for width in query['widths']:
                fields = values['wide_fields'] if width == 'all' else ','.join(values['wide_fields'].split(',')[:width])
                yield layout, str(width), query['sql'], dict(values,projection=fields)
        else:
            yield layout, query.get('defaultCase', 'base'), query['sql'], values
            for name, sql in query.get('variants',{}).items():
                yield layout, name, sql, values
            for name, suffix in query.get('suffixes',{}).items():
                yield layout, name, query['sql']+suffix, values

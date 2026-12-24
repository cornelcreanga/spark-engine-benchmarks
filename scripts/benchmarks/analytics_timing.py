"""Repetition policy and elapsed-time diagnostics for Spark analytics cases."""
import csv
import math
from collections import defaultdict
from statistics import median


def add_sampling_options(parser):
    parser.add_argument('--short-query-seconds', type=float,
                        help='Extend cases below this initial median in seconds (S and M: 5, smoke: 0). Zero disables.')
    parser.add_argument('--short-repetitions', type=int, choices=range(2, 11),
                        help='Total measured runs for a short case (default 5, at least the baseline)')


def sampling_policy(args, scaled):
    minimum = args.repetitions
    threshold = args.short_query_seconds
    if threshold is None:
        threshold = 5.0 if scaled else 0.0
    if not math.isfinite(threshold) or threshold < 0:
        raise ValueError('--short-query-seconds must be finite and nonnegative')
    if args.short_repetitions is not None and (not threshold or args.short_repetitions <= minimum):
        raise ValueError('--short-repetitions requires a positive threshold and must exceed --repetitions')
    maximum = (args.short_repetitions or max(5, minimum)) if threshold else minimum
    return dict(minRepetitions=minimum, maxRepetitions=maximum, shortQuerySeconds=threshold)


def repetition_target(policy, times):
    """Decide once, on just the first measured samples. A warm-up never enters times."""
    minimum = policy['minRepetitions']
    if len(times) >= minimum and median(times[:minimum]) < policy['shortQuerySeconds']:
        return policy['maxRepetitions']
    return minimum


def phase_intervals(execution):
    phases = execution.tracker().phases().iterator()
    intervals = []
    while phases.hasNext():
        pair = phases.next()
        if pair._1() in ('parsing', 'analysis', 'optimization', 'planning'):
            phase = pair._2()
            intervals.append((phase.startTimeMs(), phase.endTimeMs()))
    return intervals


def timing_breakdown(wall, tasks, intervals):
    """Partition elapsed time using Spark driver timestamps, with task time taking precedence."""
    missing = dict(planningSeconds=None, taskSpanSeconds=None, otherSeconds=None)
    start, end = tasks.get('firstTaskLaunchMs'), tasks.get('lastTaskFinishMs')
    if start is None and end is None and tasks['taskAttempts'] == 0:
        start = end = 0
    if start is None or end is None or end < start or (end-start)/1000 > wall:
        return missing
    span = (end-start)/1000
    if not intervals or any(b < a for a,b in intervals):
        return dict(missing, taskSpanSeconds=span)
    # Dataset.javaRDD adds a second QueryExecution. Merge overlapping tracker
    # intervals from both executions before removing time inside the task span.
    planning_ms = 0
    previous = 0
    for a,b in sorted(intervals):
        a = max(a, previous)
        if b > a:
            planning_ms += b-a - max(0, min(b,end)-max(a,start))
            previous = b
    planning = planning_ms/1000
    if planning + span > wall + 0.001:  # Spark timestamps have millisecond resolution.
        return dict(missing, taskSpanSeconds=span)
    planning = min(planning, wall-span)
    return dict(planningSeconds=planning, taskSpanSeconds=span, otherSeconds=wall-span-planning)


PHASES = ('planningSeconds', 'taskSpanSeconds', 'otherSeconds')


def case_medians(results, policy):
    groups = defaultdict(list)
    for result in results:
        groups[result['query'], result['table'], result['case']].append(result)
    summaries = []
    for (query, table, case), rows in groups.items():
        rows.sort(key=lambda r:r['repetition'])
        times = [r['wallSeconds'] for r in rows]
        target = repetition_target(policy, times)
        if [r['repetition'] for r in rows] != list(range(1, target+1)):
            raise RuntimeError(f'Incomplete repetitions for {query}-{table}-{case}')
        item = dict(query=query, table=table, case=case, repetitions=len(rows),
                    initialMedianSeconds=median(times[:policy['minRepetitions']]),
                    medianSeconds=median(times), minSeconds=min(times), maxSeconds=max(times))
        for name in PHASES:
            samples = [r[name] for r in rows]
            item['median'+name[0].upper()+name[1:]] = median(samples) if None not in samples else None
        summaries.append(item)
    return summaries


def write_medians(path, summaries):
    with path.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(summaries[0]))
        writer.writeheader()
        writer.writerows(summaries)

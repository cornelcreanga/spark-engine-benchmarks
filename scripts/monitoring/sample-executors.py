#!/usr/bin/env python3
"""Optional Java thread dumps and bounded per-node async-profiler wall recordings.

Imported by monitor-utilization.py. Collection runs independently of utilization
polling; only explicit running executor identities are accepted. No env values,
request payloads, heap dumps, or credentials are requested.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import shlex
import subprocess
import threading
import time


PROFILER = '/opt/async-profiler/bin/asprof'
STAGE_FIELDS = ('stageId', 'attemptId', 'name', 'status', 'submissionTime', 'completionTime',
                'numTasks', 'numActiveTasks', 'numCompleteTasks', 'numCompletedIndices',
                'numFailedTasks', 'numKilledTasks', 'inputBytes', 'outputBytes',
                'shuffleReadBytes', 'shuffleWriteBytes', 'executorRunTime')
PID = r'''pid=$(jcmd -J-Xms16m -J-Xmx128m -l | awk '/(CoarseGrainedExecutorBackend|KubernetesExecutorBackend)/ && !/sun.tools.jcmd/ {print $1; exit}');
if [ -z "$pid" ]; then
    for entry in /proc/[0-9]*/cmdline; do
        base=${entry%/cmdline}
        executable=$(readlink "$base/exe" 2>/dev/null) || continue
        case "$executable" in */java) ;; *) continue ;; esac
        command=$(tr '\000' ' ' < "$entry" 2>/dev/null) || continue
        case "$command" in *CoarseGrainedExecutorBackend*|*KubernetesExecutorBackend*) pid=${base#/proc/}; break ;; esac
    done
fi
test -n "$pid" || { echo 'Executor JVM not found' >&2; exit 2; };'''


def now():
    return datetime.now(timezone.utc).isoformat()


def running_executors(pods):
    return sorted((p for p in pods.values()
                   if p.get('metadata', {}).get('labels', {}).get('spark-role') == 'executor'
                   and p.get('status', {}).get('phase') == 'Running'
                   and p.get('spec', {}).get('nodeName')), key=lambda p: p['metadata']['name'])


class Sampler:
    def __init__(self, output, command, namespace, dump_interval=15, wall_seconds=60,
                 wall_period=120, max_windows=4):
        if dump_interval < 5 or wall_seconds < 5 or wall_period < wall_seconds or max_windows < 1:
            raise ValueError('Sampling needs dump interval >=5s, wall duration >=5s, period >=duration and max windows >=1')
        self.directory = Path(output) / 'executor-sampling'
        self.directory.mkdir(parents=True, exist_ok=True)
        self.command, self.namespace = command, namespace
        self.dump_interval, self.wall_seconds = dump_interval, wall_seconds
        self.wall_period, self.max_windows = wall_period, max_windows
        self.lock, self.stopped = threading.Lock(), threading.Event()
        self.pods, self.active, self.next_window, self.windows = {}, {}, {}, {}
        self.drivers, self.application_ids = {}, {}
        self.stage_snapshots, self.stage_unavailable = 0, 0
        self.errors, self.dumps, self.profiles = 0, 0, 0
        self.deadline = None
        self.thread = threading.Thread(target=self.loop, name='executor-sampling', daemon=True)
        self.timeline_thread = threading.Thread(target=self.timeline_loop, name='spark-stage-timeline', daemon=True)
        self.thread.start()
        self.timeline_thread.start()

    def offer(self, pods):
        with self.lock:
            self.pods = {p['metadata']['name']: p for p in running_executors(pods)}
            self.drivers = {p['metadata']['name']: p for p in pods.values()
                            if p.get('metadata', {}).get('labels', {}).get('spark-role') == 'driver'
                            and p.get('status', {}).get('phase') == 'Running'}

    def api(self, path):
        timeout = min(3, max(0.1, self.deadline - time.monotonic())) if self.deadline else 3
        if self.deadline and time.monotonic() >= self.deadline:
            raise TimeoutError('Sampler shutdown deadline reached')
        result = subprocess.run(self.command + ['get', '--raw', path], capture_output=True,
                                text=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError(result.stderr[-1000:])
        return json.loads(result.stdout)

    def collect_stages(self, driver):
        name = driver['metadata']['name']
        record = dict(observedAt=now(), driverPod=name)
        base = '/api/v1/namespaces/' + self.namespace + '/pods/' + name + ':4040/proxy/api/v1/applications'
        try:
            app = self.application_ids.get(name)
            if not app:
                applications = self.api(base)
                if not applications:
                    raise RuntimeError('Spark UI has no application yet')
                app = str(applications[0]['id'])
                self.application_ids[name] = app
            stages = self.api(base + '/' + app + '/stages?status=active&details=false')
            if not isinstance(stages, list):
                raise RuntimeError('Spark stages response is not a list')
            safe = [{k: v[:256] if isinstance(v, str) else v for k, v in stage.items()
                     if k in STAGE_FIELDS and (v is None or isinstance(v, (str, int, float, bool)))}
                    for stage in stages[:256]]
            record.update(status='ok', sparkApplicationId=app, stages=safe,
                          activeStagesReturned=len(stages), truncated=len(stages) > len(safe))
            with self.lock:
                self.stage_snapshots += 1
        except Exception as exc:
            self.application_ids.pop(name, None)  # rediscover if driver/UI restarted
            record.update(status='unavailable', error=str(exc)[-1000:])
            with self.lock:
                self.stage_unavailable += 1
        with self.lock:
            with (self.directory / 'stage-timeline.jsonl').open('a') as file:
                file.write(json.dumps(record) + '\n')

    def timeline_loop(self):
        # Separate from both utilization polling and profiler/dump work: neither
        # slow attach commands nor a not-yet-ready UI can delay the other streams.
        try:
            while not self.stopped.is_set():
                tick = time.monotonic()
                with self.lock:
                    drivers = list(self.drivers.values())
                for driver in drivers:
                    if not self.stopped.is_set():
                        self.collect_stages(driver)
                self.stopped.wait(max(0, 15 - (time.monotonic() - tick)))
        except Exception as exc:
            self.record('error', operation='stageTimelineLoop', error=str(exc))

    def record(self, kind, **fields):
        with self.lock:
            with (self.directory / 'events.jsonl').open('a') as file:
                file.write(json.dumps(dict(observedAt=now(), kind=kind, **fields)) + '\n')
            if kind == 'error':
                self.errors += 1

    def exec(self, pod, script, output=None):
        timeout = min(6, max(0.1, self.deadline - time.monotonic())) if self.deadline else 6
        if self.deadline and time.monotonic() >= self.deadline:
            raise TimeoutError('Sampler shutdown deadline reached')
        names = [c['name'] for c in pod['spec']['containers']]
        container = next((n for n in names if 'spark' in n), names[0])
        cmd = self.command + ['-n', self.namespace, 'exec', pod['metadata']['name'],
                              '-c', container, '--', 'sh', '-ec', script]
        if output:
            with Path(output).open('wb') as file:
                result = subprocess.run(cmd, stdout=file, stderr=subprocess.PIPE, timeout=timeout)
            body = ''
        else:
            result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
            body = result.stdout.decode(errors='replace')
        if result.returncode:
            raise RuntimeError(result.stderr.decode(errors='replace')[-2000:])
        return body

    def identity(self, pod):
        return dict(pod=pod['metadata']['name'], node=pod['spec']['nodeName'],
                    executor=pod['metadata'].get('labels', {}).get('spark-exec-id'))

    def dump(self, pod):
        identity = self.identity(pod)
        stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ')
        path = self.directory / (identity['pod'] + '-' + stamp + '.threads.txt')
        try:
            self.exec(pod, PID + '\njcmd -J-Xms16m -J-Xmx128m "$pid" Thread.print -l', path)
            with self.lock:
                self.dumps += 1
            self.record('threadDump', **identity, file=path.name)
        except Exception as exc:
            self.record('error', operation='threadDump', **identity, error=str(exc))

    def start_profile(self, pod):
        identity = self.identity(pod)
        node = identity['node']
        count = self.windows.get(node, 0) + 1
        stem = identity['pod'] + '-wall-' + str(count)
        remote = '/tmp/benchmark-' + stem
        start = now()
        try:
            self.exec(pod, PID + '\n' + PROFILER + ' start -e wall -t -i 50ms --cstack dwarf --timeout '
                      + str(self.wall_seconds) + ' -f ' + shlex.quote(remote + '.jfr') + ' "$pid"')
            self.active[node] = dict(pod=pod, remote=remote, stem=stem, startedAt=start,
                                     finishAt=time.monotonic() + self.wall_seconds + 2)
            self.windows[node] = count
            self.next_window[node] = time.monotonic() + self.wall_period
            self.record('wallStart', **identity, startedAt=start, durationSeconds=self.wall_seconds,
                        intervalMilliseconds=50, stackMode='dwarf', file=stem + '.jfr')
        except Exception as exc:
            self.next_window[node] = time.monotonic() + self.wall_period
            self.record('error', operation='wallStart', **identity, error=str(exc))

    def finish_profile(self, profile, partial=False):
        pod, remote, stem = profile['pod'], profile['remote'], profile['stem']
        identity = self.identity(pod)
        try:
            if partial:
                # An auto-timeout may have stopped it already. Ignore that stop's
                # result only; fetching/validating the recording still must succeed.
                try:
                    self.exec(pod, PID + '\n' + PROFILER + ' stop -f ' + shlex.quote(remote + '.jfr') + ' "$pid"')
                except Exception:
                    pass
            target = self.directory / (stem + '.jfr')
            self.exec(pod, 'test -s ' + shlex.quote(remote + '.jfr') + '; cat ' + shlex.quote(remote + '.jfr'), target)
            if target.stat().st_size < 32:
                raise RuntimeError('Wall recording empty or truncated')
            self.record('wallRecording', **identity, startedAt=profile['startedAt'],
                        finishedAt=now(), partial=partial, file=target.name, bytes=target.stat().st_size)
            with self.lock:
                self.profiles += 1
            # Convert offline after the measured job; avoid extra executor JVM/CPU pressure.
            self.exec(pod, 'rm -f ' + ' '.join(shlex.quote(remote + '.' + ext) for ext in ['jfr', 'html', 'collapsed']))
        except Exception as exc:
            self.record('error', operation='wallFinish', **identity, error=str(exc), partial=partial)

    def parallel(self, action, values):
        with ThreadPoolExecutor(max_workers=5) as pool:
            list(pool.map(action, values))

    def loop(self):
        next_dump = 0
        try:
            while not self.stopped.is_set():
                tick = time.monotonic()
                with self.lock:
                    pods = list(self.pods.values())
                due = [node for node, p in self.active.items() if tick >= p['finishAt']]
                self.parallel(self.finish_profile, [self.active.pop(node) for node in due])
                if tick >= next_dump:
                    self.parallel(self.dump, pods)
                    next_dump = tick + self.dump_interval
                selected = {}
                for pod in pods:
                    node = pod['spec']['nodeName']
                    if node not in self.active and tick >= self.next_window.get(node, 0) and self.windows.get(node, 0) < self.max_windows:
                        selected.setdefault(node, pod)
                self.parallel(self.start_profile, selected.values())
                self.write_summary()
                self.stopped.wait(1)
        except Exception as exc:
            self.record('error', operation='samplerLoop', error=str(exc))
        finally:
            self.parallel(lambda p: self.finish_profile(p, partial=True), list(self.active.values()))
            self.active.clear()
            self.write_summary()

    def write_summary(self):
        value = dict(status='partial' if self.errors else 'ok' if self.dumps or self.profiles else 'unavailable',
                     errors=self.errors, threadDumps=self.dumps, wallRecordings=self.profiles,
                     windowsStartedByNode=self.windows, activeWindows=len(self.active),
                     stageSnapshots=getattr(self, 'stage_snapshots', 0),
                     stageUnavailableSnapshots=getattr(self, 'stage_unavailable', 0),
                     stageTimelineStatus=('partial' if getattr(self, 'stage_unavailable', 0) else 'ok') if getattr(self, 'stage_snapshots', 0) else 'unavailable',
                     notes='Wall samples include idle/background threads and are not blocked Spark-task time. Native symbols may be incomplete. Async S3 requests can run on different worker threads: socket/epoll/future waits alone do not prove S3 latency. Correlate UTC windows with Spark stages, request metrics and client instrumentation. Sampling overhead must be measured; no CPU-only profiling is used. Failed/terminated executors may lose their final window.')
        (self.directory / 'summary.json').write_text(json.dumps(value, indent=2) + '\n')

    def close(self):
        self.deadline = time.monotonic() + 3.5
        self.stopped.set()
        self.thread.join(timeout=4)
        self.timeline_thread.join(timeout=max(0, self.deadline - time.monotonic()))
        if self.thread.is_alive() or self.timeline_thread.is_alive():
            self.record('error', operation='shutdown', error='Sampler exceeded shutdown deadline')
        self.write_summary()

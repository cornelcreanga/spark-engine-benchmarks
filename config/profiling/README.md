Executor sampling is optional and independent of utilization collection. Build
an amd64 engine image with `image.extraDockerfile` pointing to
`async-profiler.Dockerfile` and retain the JDK tools already present in the Spark
base image. The official async-profiler 4.6 archive is pinned by SHA256.

Enable the following benchmark properties:

```properties
monitoring.enabled=true
monitoring.executorSampling.enabled=true
monitoring.executorSampling.wallSeconds=60
monitoring.executorSampling.wallPeriodSeconds=120
monitoring.executorSampling.maxWindowsPerNode=4
```

`scripts/monitoring/sample-executors.py` is launched as an independent worker by the
utilization collector. It requests Java `Thread.print -l` dumps from all running
executors every 15 seconds and selects one running executor per node for bounded
wall-clock profiling. `asprof` runs as the executor user with `-e wall -t -i 50ms
--cstack dwarf`. No perf-event capability, privileged pod, Java method
instrumentation or heap dump is requested. Profiling is never performed on
unrelated namespace pods or drivers. Kubernetes API access needs `pods/exec`.

Each completed window is copied out immediately, before the executor disappears:
raw JFR is retained. Convert it to HTML/collapsed stacks offline after the measured job
with `scripts/monitoring/convert-executor-profiles.py`; conversion never adds another JVM to
the executor during measurement. UTC window times,
executor/pod/node identities, failures and coverage are retained in
`utilization/executor-sampling/events.jsonl` and `summary.json`. Shutdown attempts
to stop and copy active partial recordings with a bounded four-second budget.
Pod termination or copying/conversion failures are reported; final-window loss is
possible. A failed optional sampler does not stop the benchmark or utilization
collector. Profile files and Java dumps are diagnostic artifacts and should not
be made public automatically.

Wall-clock samples include blocked and sleeping threads, including native-only
workers when stack unwinding is supported. An unprivileged local Docker smoke
test verified a JNI-created, unattached pthread sleeping in a named C function,
as well as Java CPU and sleep threads. Actual Comet native symbols must still be
verified in the engine smoke test; stripped libraries can leave unknown frames.

Do not turn the fraction of all-thread wall samples in `epoll`, a parked Tokio
worker or a future into a percentage of job time waiting on S3. Async I/O can run
on another thread; thread pools may be idle without blocking any task. Correlate
profiles with Spark stage/task timestamps, S3 server request metrics, network
counters and native/client request instrumentation. Sampling alone cannot
separate server latency, connection-pool wait, DNS/TLS or retry backoff.

The profiler and repeated thread dumps have nonzero overhead. Measure it in a
smoke/control run and use identical sampling settings for comparisons. Keep the
number of profiled executors/windows bounded, particularly with large native
thread pools and DWARF unwinding.

An independent lightweight thread also polls the running driver's Spark UI
through the Kubernetes pod proxy every 15 seconds. It discovers the Spark
application ID once and requests only active-stage summaries with `details=false`.
`stage-timeline.jsonl` retains UTC observation times, driver/application identity,
stage/attempt ID, a bounded stage name, status, submission/completion timestamps,
task counts and aggregate input/output/shuffle/executor-run-time counters. It
does not retain task-detail maps, SQL plans or executor environment values.
UI startup, missing applications or failed requests are recorded as unavailable;
an empty list of active stages is a successful snapshot. The sampling summary
reports stage-timeline availability separately from profiler failures.

The timeline cannot reconstruct short stages that start and finish between
polls; use the Spark event log for exact stage intervals. Neither profiling work
nor a slow/unready Spark UI blocks utilization polling. This collector needs
Kubernetes `pods/proxy` access as well as `pods/exec`; it does not expose a public
Spark UI endpoint or create AWS resources.

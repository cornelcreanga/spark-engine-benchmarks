package dev.sparkbench.benchmarks;

import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.scheduler.*;

import java.util.*;

final class TaskCounters extends SparkListener {
    private final String jobGroup;
    private final Map<String, Integer> executors = new HashMap<>();
    final Map<String, List<QueryMetrics.TaskSample>> tasksByStage = new LinkedHashMap<>();
    private long elapsedMs, missingMetrics, ignoredAttempts;
    private long firstLaunchMs = Long.MAX_VALUE, lastFinishMs = Long.MIN_VALUE;
    private long tasks,
            cpuNs,
            runMs,
            gcMs,
            memorySpill,
            diskSpill,
            shuffleRead,
            shuffleWrite,
            shuffleFetchWaitMs,
            shuffleWriteNs,
            shuffleRemoteRead,
            shuffleLocalRead,
            shuffleRemoteReadToDisk,
            input,
            output,
            peakTaskMemory;
    volatile long finished;

    TaskCounters() {
        this(null);
    }

    TaskCounters(String jobGroup) {
        this.jobGroup = jobGroup;
    }

    public double finishedSeconds(long start) {
        return (finished - start) / 1e9;
    }

    @Override
    public synchronized void onStageSubmitted(SparkListenerStageSubmitted event) {
        if (jobGroup != null
                && event.properties() != null
                && jobGroup.equals(event.properties().getProperty("spark.jobGroup.id"))) {
            StageInfo stage = event.stageInfo();
            tasksByStage.put(stage.stageId() + "." + stage.attemptNumber(), new ArrayList<>());
        }
    }

    @Override
    public synchronized void onTaskEnd(SparkListenerTaskEnd event) {
        TaskInfo info = event.taskInfo();
        TaskMetrics m = event.taskMetrics();
        // A failed or cancelled query can still be draining tasks after the next query starts.
        if (jobGroup != null) {
            var runs = tasksByStage.get(event.stageId() + "." + event.stageAttemptId());
            if (runs == null) {
                ignoredAttempts++;
                return;
            }
            runs.add(
                    new QueryMetrics.TaskSample(
                            info.index(),
                            info.attemptNumber(),
                            executors.computeIfAbsent(
                                    info.executorId(), ignored -> executors.size()),
                            info.successful(),
                            info.launchTime(),
                            info.finishTime(),
                            m == null ? null : m.executorRunTime(),
                            m == null ? null : m.executorCpuTime(),
                            m == null ? null : m.inputMetrics().bytesRead(),
                            m == null ? null : m.shuffleReadMetrics().totalBytesRead(),
                            m == null ? null : m.diskBytesSpilled()));
        }
        // Both timestamps come from the driver. Parallel tasks overlap in wall time.
        firstLaunchMs = Math.min(firstLaunchMs, info.launchTime());
        lastFinishMs = Math.max(lastFinishMs, info.finishTime());
        elapsedMs += info.finishTime() - info.launchTime();
        if (m == null) {
            missingMetrics++;
            return;
        }
        tasks++;
        cpuNs += m.executorCpuTime();
        runMs += m.executorRunTime();
        gcMs += m.jvmGCTime();
        memorySpill += m.memoryBytesSpilled();
        diskSpill += m.diskBytesSpilled();
        shuffleRead += m.shuffleReadMetrics().totalBytesRead();
        shuffleWrite += m.shuffleWriteMetrics().bytesWritten();
        shuffleFetchWaitMs += m.shuffleReadMetrics().fetchWaitTime();
        shuffleWriteNs += m.shuffleWriteMetrics().writeTime();
        shuffleRemoteRead += m.shuffleReadMetrics().remoteBytesRead();
        shuffleLocalRead += m.shuffleReadMetrics().localBytesRead();
        shuffleRemoteReadToDisk += m.shuffleReadMetrics().remoteBytesReadToDisk();
        input += m.inputMetrics().bytesRead();
        output += m.outputMetrics().bytesWritten();
        peakTaskMemory = Math.max(peakTaskMemory, m.peakExecutionMemory());
    }

    public synchronized Map<String, Object> queryValues() {
        Map<String, Object> result = values();
        result.put("taskElapsedMs", elapsedMs);
        result.put("taskAttemptsWithoutMetrics", missingMetrics);
        if (jobGroup != null) result.put("ignoredTaskAttempts", ignoredAttempts);
        if (firstLaunchMs != Long.MAX_VALUE) {
            result.put("firstTaskLaunchMs", firstLaunchMs);
            result.put("lastTaskFinishMs", lastFinishMs);
        }
        return result;
    }

    public synchronized Map<String, Object> values() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("taskAttempts", tasks);
        m.put("executorCpuNs", cpuNs);
        m.put("executorRunMs", runMs);
        m.put("jvmGcMs", gcMs);
        m.put("memoryBytesSpilled", memorySpill);
        m.put("diskBytesSpilled", diskSpill);
        m.put("shuffleReadBytes", shuffleRead);
        m.put("shuffleWriteBytes", shuffleWrite);
        m.put("shuffleFetchWaitMs", shuffleFetchWaitMs);
        m.put("shuffleWriteNs", shuffleWriteNs);
        m.put("shuffleRemoteReadBytes", shuffleRemoteRead);
        m.put("shuffleLocalReadBytes", shuffleLocalRead);
        m.put("shuffleRemoteReadToDiskBytes", shuffleRemoteReadToDisk);
        m.put("inputBytes", input);
        m.put("outputBytes", output);
        m.put("maxTaskPeakExecutionMemoryBytes", peakTaskMemory);
        return m;
    }
}

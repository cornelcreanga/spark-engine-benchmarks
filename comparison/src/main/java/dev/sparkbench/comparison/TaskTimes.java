package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Aggregate task work after timing. Overlapping task durations are additive. */
final class TaskTimes {
    private TaskTimes() {}

    static void spark(ObjectNode row, Map<String, List<Long>> stageTimes) {
        JsonNode tasks = row.path("taskMetrics");
        long missing = tasks.path("taskAttemptsWithoutMetrics").asLong();
        if (tasks.path("taskAttempts").asLong() + missing == 0
                && tasks.path("ignoredTaskAttempts").asLong() > 0) return;
        if (tasks.path("taskAttempts").isIntegralNumber())
            row.put("taskCount", tasks.get("taskAttempts").asLong() + missing);
        if (tasks.path("taskElapsedMs").isNumber())
            row.put("taskElapsedSeconds", tasks.get("taskElapsedMs").doubleValue() / 1000);
        if (missing == 0) {
            if (tasks.path("executorRunMs").isNumber())
                work(row, tasks.get("executorRunMs").doubleValue() / 1000);
            if (tasks.path("executorCpuNs").isNumber())
                row.put("taskCpuSeconds", tasks.get("executorCpuNs").doubleValue() / 1e9);
        }
        stageTimes.forEach(
                (id, ms) -> stage(row, id, ms.stream().map(t -> t / 1000d).sorted().toList()));
    }

    private static void work(ObjectNode row, double seconds) {
        row.put("taskRunSeconds", seconds);
        double wall = row.path("wallSeconds").asDouble();
        if (wall > 0) row.put("averageParallelism", seconds / wall);
    }

    // Trino query info uses Airlift durations with a unit chosen independently for each value.
    private static final Pattern DURATION =
            Pattern.compile("([0-9]+(?:[.][0-9]+)?)(ns|us|µs|ms|s|m|h|d)");

    private static Double seconds(JsonNode value) {
        var match = DURATION.matcher(value.asText(""));
        if (!match.matches()) return null;
        double scale =
                switch (match.group(2)) {
                    case "ns" -> 1e-9;
                    case "us", "µs" -> 1e-6;
                    case "ms" -> 1e-3;
                    case "s" -> 1;
                    case "m" -> 60;
                    case "h" -> 3600;
                    case "d" -> 86400;
                    default -> throw new AssertionError();
                };
        double seconds = Double.parseDouble(match.group(1)) * scale;
        return Double.isFinite(seconds) ? seconds : null;
    }

    static void trino(ObjectNode row, JsonNode info) {
        JsonNode stats = info.path("queryStats");
        Double scheduled = seconds(stats.path("totalScheduledTime"));
        Double cpu = seconds(stats.path("totalCpuTime"));
        if (scheduled != null) work(row, scheduled);
        if (cpu != null) row.put("taskCpuSeconds", cpu);
        int expected = stats.path("totalTasks").asInt(-1);
        if (expected >= 0) row.put("taskCount", expected);

        // In Trino 484 the flat stage list includes the coordinator. Each task can run many
        // drivers, so elapsed task lifetimes and scheduled driver work are distinct measures.
        JsonNode stages = info.at("/stages/stages");
        if (!stages.isArray()) return;
        int count = 0;
        double elapsed = 0;
        for (JsonNode stage : stages) {
            List<Double> successful = new ArrayList<>();
            boolean complete = true;
            for (JsonNode task : stage.path("tasks")) {
                Double duration = seconds(task.at("/stats/elapsedTime"));
                if (duration != null) {
                    count++;
                    elapsed += duration;
                }
                if ("FINISHED".equals(task.at("/taskStatus/state").asText())) {
                    Double run = seconds(task.at("/stats/totalScheduledTime"));
                    if (run != null) successful.add(run);
                    else complete = false;
                }
            }
            String id = stage.path("stageId").asText();
            if (complete
                    && stage.path("tasks").size() == stage.at("/stageStats/totalTasks").asInt(-1))
                stage(
                        row,
                        id.substring(id.lastIndexOf('.') + 1),
                        successful.stream().sorted().toList());
        }
        if (count == expected) row.put("taskElapsedSeconds", elapsed);
    }

    /** Compare successful tasks only with their peers in the same stage attempt. */
    private static void stage(ObjectNode row, String id, List<Double> sorted) {
        int n = sorted.size();
        if (n == 0) return;
        double median = (sorted.get((n - 1) / 2) + sorted.get(n / 2)) / 2;
        double max = sorted.get(n - 1);
        var stage = row.withArray("taskStages").addObject();
        stage.put("stage", id)
                .put("successfulTasks", n)
                .put("p50RunSeconds", median)
                .put("p95RunSeconds", sorted.get((int) Math.ceil(0.95 * n) - 1))
                .put("maxRunSeconds", max);
        if (n >= 2 && median > 0) {
            double ratio = max / median;
            stage.put("maxToMedian", ratio);
            if (ratio > row.path("maxStageTaskRatio").asDouble())
                row.put("maxStageTaskRatio", ratio);
        }
    }
}

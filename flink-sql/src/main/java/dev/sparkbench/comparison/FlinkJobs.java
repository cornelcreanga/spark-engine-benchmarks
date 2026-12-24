package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeoutException;

/** Inspect Flink's archived job and subtask statistics only outside the SQL timer. */
final class FlinkJobs {
    private static final Set<String> TERMINAL = Set.of("FINISHED", "FAILED", "CANCELED");
    private final HttpClient http =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final URI server;
    private final int slots;

    FlinkJobs(String host, int port, int slots) {
        this.server = URI.create("http://" + host + ":" + port);
        this.slots = slots;
    }

    private JsonNode get(String path) throws IOException, InterruptedException {
        var res =
                http.send(
                        HttpRequest.newBuilder(server.resolve(path))
                                .timeout(Duration.ofSeconds(15))
                                .build(),
                        HttpResponse.BodyHandlers.ofInputStream());
        try (var in = res.body()) {
            if (res.statusCode() != 200)
                throw new IOException("Flink REST returned " + res.statusCode());
            return JSON.readTree(in);
        }
    }

    void awaitIdle(boolean startup) throws Timing.IsolationException {
        long end = System.nanoTime() + Duration.ofSeconds(startup ? 300 : 60).toNanos();
        try {
            do {
                try {
                    var info = get("/overview");
                    require(
                            FlinkSql.VERSION.equals(info.path("flink-version").asText()),
                            "Unexpected Flink server version");
                    if (info.path("taskmanagers").asInt() == 1
                            && info.path("slots-total").asInt() == slots
                            && info.path("slots-available").asInt() == slots
                            && info.path("jobs-running").asInt(-1) == 0) {
                        var jobs = get("/jobs").required("jobs");
                        require(jobs.isArray(), "Missing Flink job list");
                        boolean idle = true;
                        for (var job : jobs) idle &= TERMINAL.contains(job.path("status").asText());
                        if (idle) return;
                    }
                } catch (IOException unavailable) {
                    if (!startup) throw unavailable;
                }
                Thread.sleep(startup ? 1000 : 200);
            } while (System.nanoTime() < end);
            throw new TimeoutException("Missing Flink slots or active jobs");
        } catch (Exception error) {
            if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new Timing.IsolationException("Cannot confirm Flink is idle", error);
        }
    }

    void awaitTerminal(String id) throws Exception {
        long end = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        do {
            var job = get("/jobs/" + id);
            require(job.required("jid").asText().equals(id), "Wrong Flink job");
            if (TERMINAL.contains(job.path("state").asText())) return;
            Thread.sleep(200);
        } while (System.nanoTime() < end);
        throw new TimeoutException("Flink job is still active");
    }

    void evidence(String id, String name, Path out, ObjectNode row) throws Exception {
        long start = System.nanoTime();
        awaitTerminal(id);
        row.put("drainSeconds", (System.nanoTime() - start) / 1e9);
        var job = get("/jobs/" + id);
        require(
                job.required("jid").asText().equals(id)
                        && job.required("name").asText().equals(name)
                        && job.required("state").asText().equals("FINISHED"),
                "Mismatched Flink completion");
        var data = object("job", job);
        var details = data.putArray("vertices");
        for (var vertex : job.required("vertices")) {
            String key = vertex.required("id").asText();
            require(key.matches("[a-f0-9]{32}"), "Malformed Flink vertex");
            var tasks = get("/jobs/" + id + "/vertices/" + key);
            require(key.equals(tasks.path("id").asText()), "Wrong Flink vertex");
            details.add(tasks);
        }
        write(out.resolve(name + ".json"), data);
        boolean drain = false, ordered = false;
        for (var node : job.required("plan").required("nodes")) {
            String description = node.path("description").asText();
            drain |= description.contains("lake-output-drain");
            ordered |=
                    node.path("parallelism").asInt() == 1
                            && description.contains("Sort(orderBy=[eventtime ASC, eventid ASC])");
        }
        require(drain, "Missing Flink projection drain");
        if (name.startsWith("Q46-")) require(ordered, "Missing global eventtime, eventid order");
        summarize(data, row);
    }

    static void summarize(JsonNode data, ObjectNode row) {
        long start = Long.MAX_VALUE, end = -1, elapsed = 0;
        int count = 0;
        double busy = 0;
        boolean completeBusy = true;
        for (var vertex : data.required("vertices")) {
            String key = vertex.required("id").asText();
            var times = new ArrayList<Double>();
            var indices = new HashSet<Integer>();
            for (var task : vertex.required("subtasks")) {
                int index = task.required("subtask").asInt();
                long first = task.required("start-time").asLong(),
                        last = task.required("end-time").asLong();
                require(
                        task.required("status").asText().equals("FINISHED")
                                && task.required("attempt").asInt() == 0
                                && first > 0
                                && last >= first
                                && index >= 0
                                && index < vertex.required("parallelism").asInt()
                                && indices.add(index),
                        "Missing, repeated or retried Flink subtask");
                start = Math.min(start, first);
                end = Math.max(end, last);
                elapsed += last - first;
                var ms = task.at("/metrics/accumulated-busy-time");
                if (ms.isNumber() && Double.isFinite(ms.doubleValue()) && ms.doubleValue() >= 0)
                    busy += ms.doubleValue();
                else completeBusy = false;
                times.add((last - first) / 1000d);
                count++;
            }
            require(
                    times.size() == vertex.required("parallelism").asInt(),
                    "Incomplete Flink task evidence");
            TaskTimes.stage(row, key, times.stream().sorted().toList());
        }
        require(count > 0, "No Flink execution evidence");
        if (completeBusy) row.put("flinkBusySeconds", busy / 1000d);
        row.put("taskCount", count)
                .put("taskElapsedSeconds", elapsed / 1000d)
                .put("taskSpanSeconds", (end - start) / 1000d);
    }
}

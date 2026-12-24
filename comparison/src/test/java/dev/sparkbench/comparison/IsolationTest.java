package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;

import java.net.*;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

final class IsolationTest {
    private static ObjectNode request() {
        return object(
                "contract",
                Timing.CONTRACT,
                "engine",
                "trino",
                "sampling",
                LocalComparison.policy(Map.of("--repetitions", "1", "--short-query-seconds", "0")),
                "tables",
                object(),
                "statements",
                List.of(
                        object("query", "Q01", "table", "map", "case", "base", "sql", "select 1"),
                        object("query", "Q02", "table", "map", "case", "base", "sql", "select 2")));
    }

    private static void streams(Path root) throws Exception {
        Path run = Files.createDirectory(root.resolve("streams"));
        var request = request();
        try (var timing = new Timing(run)) {
            timing.measure(
                    request,
                    object(),
                    (s, r) -> object("wallSeconds", 1, "rows", 1, "queryId", s.get("query")));
        }
        Report.summarize(run, request);
        Path path = run.resolve("events.log");
        List<String> data = Files.readAllLines(path);
        for (String bad :
                List.of(
                        "overlap",
                        "wrong start",
                        "duplicate ID",
                        "missing attempt",
                        "foreign task")) {
            var lines = new ArrayList<>(data);
            switch (bad) {
                case "overlap" -> Collections.swap(lines, 2, 3);
                case "wrong start" ->
                        lines.set(
                                2,
                                lines.get(2).replace("\"startedAt\":\"", "\"startedAt\":\"wrong"));
                case "duplicate ID" ->
                        lines.set(
                                4,
                                lines.get(4).replace("\"queryId\":\"Q02\"", "\"queryId\":\"Q01\""));
                case "missing attempt" -> lines.remove(1);
                case "foreign task" ->
                        lines.set(
                                2,
                                lines.get(2)
                                        .replace(
                                                "\"rows\":1",
                                                "\"rows\":1,\"taskMetrics\":{\"ignoredTaskAttempts\":1}"));
            }
            Files.write(path, lines);
            try {
                Report.summarize(run, request);
                throw new AssertionError("Accepted " + bad);
            } catch (IllegalArgumentException expected) {
            }
        }
    }

    private static void cancel(Path root, boolean uncertain) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicInteger posts = new AtomicInteger(),
                checks = new AtomicInteger(),
                cancels = new AtomicInteger();
        server.createContext(
                "/",
                exchange -> {
                    try (exchange) {
                        String path = exchange.getRequestURI().getPath();
                        ObjectNode response;
                        int status = 200;
                        if (path.equals("/v1/statement")) {
                            int n = posts.incrementAndGet();
                            if (n == 1)
                                response =
                                        object(
                                                "id",
                                                "first",
                                                "nextUri",
                                                "http://localhost/v1/statement/first");
                            else
                                response =
                                        object(
                                                "id",
                                                "second",
                                                "error",
                                                object("errorName", "NOT_SUPPORTED"));
                        } else if (path.equals("/v1/statement/first")) {
                            if (exchange.getRequestMethod().equals("DELETE"))
                                cancels.incrementAndGet();
                            status = 503;
                            response = object();
                        } else if (path.equals("/v1/query/first")) {
                            int n = checks.incrementAndGet();
                            if (uncertain) status = 503;
                            response =
                                    object(
                                            "queryId",
                                            "first",
                                            "state",
                                            "FAILED",
                                            "finalQueryInfo",
                                            n > 1,
                                            "queryStats",
                                            object("runningTasks", n < 3 ? 1 : 0));
                        } else if (path.equals("/v1/query/second")) {
                            response =
                                    object(
                                            "queryId",
                                            "second",
                                            "state",
                                            "FAILED",
                                            "finalQueryInfo",
                                            true);
                        } else throw new AssertionError(path);
                        byte[] bytes = JSON.writeValueAsBytes(response);
                        exchange.sendResponseHeaders(status, bytes.length);
                        exchange.getResponseBody().write(bytes);
                    }
                });
        server.start();
        Path dir = Files.createDirectory(root.resolve("cancel-" + uncertain));
        try (var timing = new Timing(dir)) {
            var client =
                    new TrinoTiming(
                            URI.create("http://127.0.0.1:" + server.getAddress().getPort()));
            timing.measure(
                    request(),
                    object(),
                    (s, r) -> {
                        if (posts.get() > 0)
                            assert checks.get() >= 3 : "Second query before confirmation";
                        return client.execute(s, r, dir);
                    });
            assert !uncertain;
        } catch (Timing.IsolationException failure) {
            assert uncertain;
        } finally {
            server.stop(0);
        }
        assert posts.get() == (uncertain ? 1 : 2);
        assert cancels.get() == 1;
        assert checks.get() == (uncertain ? 1 : 3);
        assert Files.readString(dir.resolve("events.log")).contains("\"kind\":\"complete\"")
                != uncertain;
    }

    static void run(Path root) throws Exception {
        streams(root);
        cancel(root, true);
        cancel(root, false);
        var start = Instant.parse("2026-01-01T10:00:00Z");
        var metric =
                object(
                        "metadata",
                        object("labels", object("benchmark-run", "new")),
                        "timestamp",
                        start.plusSeconds(10).toString(),
                        "window",
                        "10s");
        assert Utilization.belongsToRun(metric, false, "new", start);
        assert !Utilization.belongsToRun(metric, false, "old", start);
        metric.put("window", "10.001s");
        assert !Utilization.belongsToRun(metric, true, "new", start);
        assert !Utilization.belongsToRun(metric, false, "new", start);
        var info =
                object(
                        "state",
                        "FINISHED",
                        "finalQueryInfo",
                        true,
                        "stages",
                        object(
                                "stages",
                                List.of(
                                        object(
                                                "tasks",
                                                List.of(
                                                        object(
                                                                "taskStatus",
                                                                object("state", "RUNNING")))))));
        assert !TrinoTiming.terminal(info);
        ((ObjectNode) info.at("/stages/stages/0/tasks/0/taskStatus")).put("state", "CANCELED");
        assert TrinoTiming.terminal(info);
        // A final LIMIT can leave unscheduled splits counted against an ended scan.
        var stats = info.putObject("queryStats");
        stats.put("runningTasks", 0).put("runningDrivers", 0).put("blockedDrivers", 0);
        stats.put("totalTasks", 1).put("completedTasks", 1).put("queuedDrivers", 209);
        assert !TrinoTiming.terminal(info);
        var task = (ObjectNode) info.at("/stages/stages/0/tasks/0");
        var taskStats = task.putObject("stats");
        taskStats.put("queuedDrivers", 209).put("runningDrivers", 0).put("blockedDrivers", 0);
        assert !TrinoTiming.terminal(info);
        taskStats.put("endTime", start.toString());
        assert TrinoTiming.terminal(info);
        for (String counter : List.of("runningTasks", "runningDrivers", "blockedDrivers")) {
            stats.put(counter, 1);
            assert !TrinoTiming.terminal(info);
            stats.put(counter, 0);
        }
        taskStats.put("runningDrivers", 1);
        assert !TrinoTiming.terminal(info);
        taskStats.put("runningDrivers", 0).put("queuedDrivers", 208);
        assert !TrinoTiming.terminal(info);
        taskStats.put("queuedDrivers", 209);
        stats.put("totalTasks", 2);
        assert !TrinoTiming.terminal(info);
        stats.put("totalTasks", 1);
        ((ObjectNode) task.get("taskStatus")).put("state", "FINISHED");
        assert !TrinoTiming.terminal(info);
    }
}

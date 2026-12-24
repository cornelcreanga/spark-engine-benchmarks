package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeoutException;

/** Trino consumes pages in the engine. Only the EXPLAIN report crosses the client connection. */
public final class TrinoTiming {
    private final HttpClient client =
            HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(10))
                    .version(HttpClient.Version.HTTP_1_1)
                    .build();
    private final URI base;

    TrinoTiming(URI base) {
        require(
                "http".equals(base.getScheme())
                        && base.getHost() != null
                        && base.getUserInfo() == null,
                "Invalid local coordinator URL");
        this.base = base;
    }

    public static void main(String[] args) throws Exception {
        try {
            run();
        } catch (Exception | LinkageError error) {
            FailureDetails.fatal("client", error);
            throw error;
        }
    }

    private static void run() throws Exception {
        JsonNode request = read(RUNTIME.resolve("request.json"));
        String version = request.required("version").asText();
        TrinoTiming trino = new TrinoTiming(URI.create(System.getenv("TRINO_URL")));
        try (ReadOnlyCatalog catalog =
                        new ReadOnlyCatalog(
                                Path.of("/data"),
                                request.required("tables"),
                                new InetSocketAddress(8181));
                Timing timing = new Timing(OUTPUT)) {
            trino.awaitStartup(version);
            ObjectNode runtime =
                    object(
                            "version",
                            version,
                            "workers",
                            1,
                            "bundledIceberg",
                            request.required("icebergVersion"),
                            "configuredCatalog",
                            request.required("cacheSettings"),
                            "consumer",
                            "explain-analyze");
            timing.measure(request, runtime, (s, rep) -> trino.execute(s, rep, OUTPUT));
            require(trino.ready(version), "Trino lost its worker");
        }
    }

    private JsonNode request(String method, String path, String body)
            throws IOException, InterruptedException {
        var request =
                HttpRequest.newBuilder(base.resolve(path))
                        .header("X-Trino-User", "sparkbench")
                        .header("X-Trino-Source", "sparkbench-java")
                        .header("X-Trino-Time-Zone", "UTC")
                        .header("Content-Type", "text/plain; charset=utf-8")
                        .timeout(Duration.ofSeconds(60))
                        .method(
                                method,
                                body == null
                                        ? HttpRequest.BodyPublishers.noBody()
                                        : HttpRequest.BodyPublishers.ofString(body))
                        .build();
        var result = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
        try (var stream = result.body()) {
            if (result.statusCode() / 100 != 2)
                throw new IOException("Trino HTTP status " + result.statusCode());
            return method.equals("DELETE") ? null : JSON.readTree(stream);
        }
    }

    private record Response(
            String id,
            JsonNode rows,
            JsonNode stats,
            double wall,
            JsonNode info,
            double drainSeconds) {}

    static boolean terminal(JsonNode info) {
        if (!info.path("finalQueryInfo").asBoolean()
                || !Set.of("FINISHED", "FAILED", "CANCELED").contains(info.path("state").asText()))
            return false;
        JsonNode stats = info.path("queryStats");
        long queued = stats.path("queuedDrivers").asLong();
        for (String counter : List.of("runningTasks", "runningDrivers", "blockedDrivers"))
            if (stats.path(counter).asInt(queued == 0 ? 0 : -1) != 0) return false;
        int tasks = 0;
        long canceledQueue = 0;
        for (JsonNode stage : info.at("/stages/stages"))
            for (JsonNode task : stage.path("tasks")) {
                String state = task.at("/taskStatus/state").asText();
                if (!Set.of("FINISHED", "FAILED", "CANCELED", "ABORTED").contains(state))
                    return false;
                if (queued == 0) continue;
                // A LIMIT can cancel a scan with unstarted splits. Trino 484 retains those
                // drivers in the final queue count even after the task has ended.
                JsonNode taskStats = task.path("stats");
                long pending = taskStats.path("queuedDrivers").asLong(-1);
                if (pending < 0
                        || taskStats.path("runningDrivers").asInt(-1) != 0
                        || taskStats.path("blockedDrivers").asInt(-1) != 0
                        || taskStats.path("endTime").asText("").isBlank()
                        || !(state.equals("CANCELED") || state.equals("FINISHED") && pending == 0))
                    return false;
                tasks++;
                canceledQueue += pending;
            }
        return queued == 0
                || (info.path("state").asText().equals("FINISHED")
                        && tasks == stats.path("totalTasks").asInt(-1)
                        && tasks == stats.path("completedTasks").asInt(-1)
                        && canceledQueue == queued);
    }

    private JsonNode awaitFinal(String id) throws Timing.IsolationException {
        long start = System.nanoTime();
        try {
            do {
                JsonNode info = request("GET", "/v1/query/" + id, null);
                require(id.equals(info.path("queryId").asText()), "Wrong Trino query info");
                if (terminal(info)) return info;
                Thread.sleep(100);
            } while (System.nanoTime() - start < Duration.ofMinutes(1).toNanos());
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new Timing.IsolationException("Cannot confirm Trino query completion", failure);
        }
        throw new Timing.IsolationException("Trino query did not terminate", null);
    }

    private Response query(String sql) throws Exception {
        var rows = JSON.createArrayNode();
        String next = null, id = null;
        long start = System.nanoTime();
        try {
            JsonNode page = request("POST", "/v1/statement", sql);
            String received = page.required("id").asText();
            require(received.matches("[a-zA-Z0-9_]+"), "Unexpected query ID");
            id = received;
            while (true) {
                require(id.equals(page.required("id").asText()), "Trino returned another query");
                if (page.hasNonNull("error")) throw new TrinoQueryFailure(id, page.get("error"));
                for (JsonNode row : page.path("data")) {
                    require(rows.size() < 4, "Unexpected result size");
                    rows.add(row);
                }
                if (!page.hasNonNull("nextUri")) {
                    require(
                            "FINISHED".equals(page.at("/stats/state").asText()),
                            "Incomplete Trino response");
                    long end = System.nanoTime();
                    JsonNode info = awaitFinal(id);
                    return new Response(
                            id,
                            rows,
                            page.required("stats"),
                            (end - start) / 1e9,
                            info,
                            (System.nanoTime() - end) / 1e9);
                }
                URI uri = URI.create(page.get("nextUri").asText());
                require(
                        uri.getRawPath().startsWith("/v1/statement/") && uri.getFragment() == null,
                        "Unexpected nextUri");
                next =
                        uri.getRawPath()
                                + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery());
                if (System.nanoTime() - start > Duration.ofHours(1).toNanos())
                    throw new TimeoutException();
                page = request("GET", next, null);
            }
        } catch (Timing.IsolationException unsafe) {
            throw unsafe;
        } catch (Exception error) {
            // A lost submission response can leave a live query with no safe cancellation handle.
            if (id == null)
                throw new Timing.IsolationException("Unknown Trino submission state", error);
            if (!(error instanceof TrinoQueryFailure)) {
                try {
                    request("DELETE", next != null ? next : "/v1/query/" + id, null);
                } catch (Exception ignored) {
                    error.addSuppressed(ignored);
                }
            }
            try {
                awaitFinal(id);
            } catch (Timing.IsolationException unsafe) {
                unsafe.addSuppressed(error);
                throw unsafe;
            }
            throw error;
        }
    }

    private void awaitStartup(String version) throws Exception {
        long deadline = System.nanoTime() + Duration.ofMinutes(10).toNanos();
        while (System.nanoTime() < deadline) {
            try {
                if (!request("GET", "/v1/info", null).required("starting").asBoolean()
                        && ready(version)) return;
            } catch (Timing.IsolationException unsafe) {
                throw unsafe;
            } catch (IOException e) {
                // The coordinator may refuse connections or return 503 during startup.
            }
            Thread.sleep(2000);
        }
        throw new TimeoutException("Trino startup timed out");
    }

    private boolean ready(String version) throws Exception {
        JsonNode rows =
                query(
                                "SELECT node_version,coordinator FROM system.runtime.nodes WHERE"
                                        + " state='active'")
                        .rows;
        int coordinators = 0;
        require(rows.size() <= 2, "Unexpected node count");
        for (JsonNode row : rows) {
            require(
                    version.equals(row.get(0).asText()) && row.get(1).isBoolean(),
                    "Unexpected Trino version or role");
            if (row.get(1).booleanValue()) coordinators++;
        }
        return rows.size() == 2 && coordinators == 1;
    }

    ObjectNode execute(JsonNode statement, int rep, Path output) throws Exception {
        Response result = query("EXPLAIN ANALYZE " + statement.required("sql").asText());
        require(
                result.rows.size() == 1 && result.rows.at("/0/0").isTextual(),
                "Expected one execution report");
        // Fetch final operator counters and persist evidence outside the measured interval.
        JsonNode info = result.info;
        require(
                result.id.equals(info.path("queryId").asText())
                        && info.path("finalQueryInfo").asBoolean()
                        && "FINISHED".equals(info.path("state").asText()),
                "Missing final query details");
        write(output.resolve(label(statement) + "-" + rep + ".json"), info);
        ObjectNode stats = analyze(info, statement.required("query").asText());
        stats.put("wallSeconds", result.wall).put("queryId", result.id);
        stats.put("drainSeconds", result.drainSeconds);
        TaskTimes.trino(stats, info);
        stats.set("physicalInputBytes", result.stats.get("physicalInputBytes"));
        return stats;
    }

    static ObjectNode analyze(JsonNode info, String query) {
        JsonNode stats = info.required("queryStats");
        int consumers = 0, sorts = 0;
        long rows = -1;
        for (JsonNode op : stats.required("operatorSummaries")) {
            switch (op.required("operatorType").asText()) {
                case "ExplainAnalyzeOperator" -> {
                    consumers++;
                    rows = op.required("inputPositions").asLong(-1);
                }
                case "OrderByOperator" -> sorts++;
            }
        }
        require(consumers == 1 && rows >= 0, "Missing or ambiguous Trino result operator");
        if ("Q46".equals(query)) {
            if (sorts == 0) throw new MissingGlobalOrder();
            for (JsonNode warning : info.path("warnings"))
                if ("REDUNDANT_ORDER_BY".equals(warning.at("/warningCode/name").asText()))
                    throw new MissingGlobalOrder();
        }
        ObjectNode selected = object();
        for (String field :
                List.of(
                        "queuedTime",
                        "analysisTime",
                        "planningTime",
                        "executionTime",
                        "totalScheduledTime",
                        "totalTasks",
                        "totalDrivers",
                        "queuedDrivers",
                        "totalCpuTime",
                        "physicalInputPositions",
                        "peakUserMemoryReservation",
                        "spilledDataSize",
                        "internalNetworkInputDataSize")) selected.set(field, stats.get(field));
        return object("rows", rows, "plan", object("sortNodes", sorts), "queryStats", selected);
    }

    static final class TrinoQueryFailure extends IOException {
        final ObjectNode details;

        TrinoQueryFailure(String id, JsonNode error) {
            details = FailureDetails.trino(id, error);
        }
    }

    static final class MissingGlobalOrder extends IllegalStateException {}
}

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
import java.util.List;
import java.util.concurrent.TimeoutException;

/**
 * Run the original SELECT through the engine's full-result EXPLAIN ANALYZE sink. Direct HTTP SELECT
 * responses stop reading after 10,000 rows.
 */
public final class LakeserveTiming {
    private final HttpClient http =
            HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(5))
                    .version(HttpClient.Version.HTTP_1_1)
                    .build();
    private final String host;
    private final String password;
    private final int workers;
    private final Path out;

    LakeserveTiming(String host, String password, int workers, Path out) {
        require(
                host.matches("[a-z0-9-]+") && !password.isBlank() && workers >= 2,
                "Invalid Lakeserve deployment");
        this.host = host;
        this.password = password;
        this.workers = workers;
        this.out = out;
    }

    public static void main(String[] args) throws Exception {
        try {
            var request = read(RUNTIME.resolve("request.json"));
            var engine =
                    new LakeserveTiming(
                            System.getenv("LAKESERVE_HOST"),
                            System.getenv("LAKESERVE_PASSWORD"),
                            request.required("workers").asInt(),
                            OUTPUT);
            try (var timing = new Timing(OUTPUT)) {
                timing.measure(request, engine.startup(request), engine::execute);
            }
        } catch (Exception | LinkageError error) {
            FailureDetails.fatal("client", error);
            throw error;
        }
    }

    private HttpRequest post(byte[] body, Duration timeout) {
        return HttpRequest.newBuilder(URI.create("http://" + host + ":15080/v1/query"))
                .timeout(timeout)
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + password)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
    }

    static JsonNode rows(int status, String body) throws IOException {
        var result = JSON.readTree(body);
        if (status != 200 || result.has("error"))
            throw new IOException(
                    "Lakeserve HTTP " + status + ": " + result.path("error").asText());
        require(
                result.path("rows").isArray()
                        && result.path("truncated").isBoolean()
                        && !result.get("truncated").asBoolean(),
                "Missing or truncated Lakeserve response");
        return result.get("rows");
    }

    static String scalar(JsonNode rows) {
        require(
                rows.size() == 1 && rows.get(0).size() == 1 && rows.at("/0/0").isTextual(),
                "Expected a single Lakeserve value");
        return rows.at("/0/0").asText();
    }

    private JsonNode probe(String sql) throws Exception {
        var response =
                http.send(
                        post(JSON.writeValueAsBytes(object("sql", sql)), Duration.ofSeconds(30)),
                        HttpResponse.BodyHandlers.ofString());
        return rows(response.statusCode(), response.body());
    }

    private ObjectNode startup(JsonNode request) throws Exception {
        long start = System.nanoTime();
        Exception last = null;
        // A listening coordinator need not yet have a mesh. Check its placement of a pinned
        // full scan without executing the scan or warming data pages.
        JsonNode table = request.at("/tables/map");
        String explain =
                "EXPLAIN SELECT eventid FROM "
                        + table.required("name").asText()
                        + " VERSION AS OF "
                        + table.required("snapshot").asText();
        while (System.nanoTime() - start < Duration.ofMinutes(5).toNanos()) {
            try {
                if (idle()
                        && scalar(probe(explain))
                                .contains("Placement: fan_out(" + workers + "),")) {
                    String version = scalar(probe("SELECT version()"));
                    require(
                            version.equals(request.required("version").asText()),
                            "Wrong Lakeserve version");
                    var options = object();
                    for (var option : probe("SELECT * FROM system.session.options"))
                        options.set(option.get(0).asText(), option.get(1));
                    var checked = object();
                    for (String key :
                            List.of(
                                    "session.lakeserve.reuse.enabled",
                                    "session.lakeserve.distributed.single_worker_threshold",
                                    "catalog.default_catalog",
                                    "execution.default_parallelism",
                                    "parquet.condition_cache_size_limit",
                                    "parquet.decompressed_pages.enabled",
                                    "parquet.file_metadata_cache.type",
                                    "parquet.file_statistics_cache.type",
                                    "optimizer.history_statistics.enabled")) {
                        var actual = options.required(key);
                        String name =
                                "LAKESERVE_"
                                        + key.replace(".", "__").toUpperCase(java.util.Locale.ROOT);
                        require(
                                actual.equals(request.required("settings").required(name)),
                                "Unexpected Lakeserve option " + key);
                        checked.set(key, actual);
                    }
                    return object(
                            "lakeserve",
                            version,
                            "workers",
                            workers,
                            "mode",
                            "distributed",
                            "consumer",
                            "explain-analyze",
                            "checkedOptions",
                            checked,
                            "settings",
                            request.get("settings"));
                }
            } catch (IOException e) {
                last = e;
            }
            Thread.sleep(1000);
        }
        throw new IOException("Lakeserve did not become ready with " + workers + " workers", last);
    }

    static boolean idle(String body, boolean coordinator) {
        var required =
                new java.util.HashSet<>(
                        List.of(
                                "lakeserve_query_memory_reserved_bytes",
                                "lakeserve_query_memory_held_bytes"));
        if (coordinator)
            required.addAll(List.of("lakeserve_admission_running", "lakeserve_admission_queued"));
        for (String line : body.lines().toList()) {
            int space = line.indexOf(' ');
            if (space > 0
                    && required.remove(line.substring(0, space))
                    && Double.parseDouble(line.substring(space + 1)) != 0) return false;
        }
        require(required.isEmpty(), "Missing Lakeserve idle gauges: " + required);
        return true;
    }

    private boolean idle() throws IOException, InterruptedException {
        for (int i = 0; i <= workers; i++) {
            String name = i == 0 ? host : host + "-worker-" + i;
            var req =
                    HttpRequest.newBuilder(URI.create("http://" + name + ":9464/metrics"))
                            .timeout(Duration.ofSeconds(5))
                            .GET()
                            .build();
            var response = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200 || !idle(response.body(), i == 0)) return false;
        }
        return true;
    }

    private void drained() throws Timing.IsolationException {
        try {
            long start = System.nanoTime();
            while (System.nanoTime() - start < Duration.ofSeconds(30).toNanos()) {
                if (idle()) return;
                Thread.sleep(100);
            }
            throw new TimeoutException("Lakeserve remained busy");
        } catch (Exception error) {
            if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new Timing.IsolationException(
                    "Could not confirm idle Lakeserve coordinator and workers", error);
        }
    }

    private ObjectNode execute(JsonNode statement, int repetition) throws Exception {
        var req =
                post(LakeserveSql.body(statement.required("sql").asText()), Duration.ofMinutes(30));
        drained();
        HttpResponse<String> response;
        long start = System.nanoTime();
        try {
            response = http.send(req, HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new Timing.IsolationException("Lost Lakeserve execution, stopping deployment", e);
        }
        double wall = (System.nanoTime() - start) / 1e9;
        if (response.statusCode() != 200 && response.statusCode() != 400)
            throw new Timing.IsolationException(
                    "Unexpected Lakeserve HTTP status " + response.statusCode(), null);
        drained();
        String plan = scalar(rows(response.statusCode(), response.body()));
        write(out.resolve(label(statement) + "-" + repetition + ".json"), object("plan", plan));
        return LakeserveEvidence.parse(plan, workers, statement.required("query").asText())
                .put("wallSeconds", wall);
    }
}

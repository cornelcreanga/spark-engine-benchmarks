package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

final class Report {
    /** Leave a usable index even when no complete event stream or summary exists. */
    static ObjectNode failedRun(Path out, String phase, Throwable error) {
        ObjectNode status =
                object(
                        "status",
                        "failed",
                        "verification",
                        "skipped",
                        "phase",
                        phase,
                        "error",
                        error.getClass().getName());
        var files = status.putArray("diagnostics");
        for (String file :
                List.of(
                        "summary.json",
                        "cluster.error.json",
                        "artifacts/driver.error.json",
                        "artifacts/client.error.json",
                        "events.log")) {
            if (Files.isRegularFile(out.resolve(file))) files.add(file);
        }
        Path events = out.resolve("events.log");
        if (Files.isRegularFile(events)) {
            try (var reader = Files.newBufferedReader(events)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (!line.startsWith(Timing.PREFIX)) continue;
                    JsonNode row = JSON.readTree(line.substring(Timing.PREFIX.length()));
                    if ("attempt".equals(row.path("kind").asText())) {
                        ObjectNode attempt = status.putObject("inFlight");
                        for (String key :
                                List.of("query", "table", "case", "startedAt", "repetition"))
                            attempt.set(key, row.get(key));
                    } else status.remove("inFlight");
                }
            } catch (IOException | RuntimeException e) {
                status.put("incompleteEvents", true);
            }
        }
        return status;
    }

    private static final List<String> METRICS =
            List.of(
                    "planningSeconds",
                    "taskSpanSeconds",
                    "otherSeconds",
                    "readySeconds",
                    "drainSeconds",
                    "taskCount",
                    "taskElapsedSeconds",
                    "taskRunSeconds",
                    "taskCpuSeconds",
                    "averageParallelism",
                    "maxStageTaskRatio");

    private static ObjectNode median(JsonNode policy, List<JsonNode> rows) {
        List<Double> times =
                rows.stream().map(r -> r.required("wallSeconds").asDouble(-1)).toList();
        require(
                !rows.isEmpty()
                        && times.size() == Timing.target(policy, times)
                        && times.stream().allMatch(t -> t >= 0 && Double.isFinite(t)),
                "Incomplete repetitions");
        JsonNode id = rows.get(0);
        ObjectNode result =
                object(
                        "query",
                        id.get("query"),
                        "table",
                        id.get("table"),
                        "case",
                        id.get("case"),
                        "repetitions",
                        times.size(),
                        "initialMedianSeconds",
                        Timing.median(times.subList(0, policy.get("minRepetitions").intValue())),
                        "medianSeconds",
                        Timing.median(times),
                        "minSeconds",
                        Collections.min(times),
                        "maxSeconds",
                        Collections.max(times));
        for (String metric : METRICS) {
            String name = "median" + Character.toUpperCase(metric.charAt(0)) + metric.substring(1);
            if (rows.stream().allMatch(r -> r.path(metric).isNumber()))
                result.put(
                        name,
                        Timing.median(
                                rows.stream().map(r -> r.get(metric).doubleValue()).toList()));
            else result.putNull(name);
        }
        return result;
    }

    private static ObjectNode taskCoverage(Path out, Collection<List<JsonNode>> cases) {
        var samples = cases.stream().flatMap(List::stream).toList();
        var coverage = object("executions", samples.size());
        for (String field :
                List.of(
                        "taskCount",
                        "taskRunSeconds",
                        "taskElapsedSeconds",
                        "taskCpuSeconds",
                        "averageParallelism",
                        "maxStageTaskRatio"))
            coverage.put(field, samples.stream().filter(r -> r.path(field).isNumber()).count());
        coverage.put(
                "taskStages",
                samples.stream().filter(r -> !r.path("taskStages").isEmpty()).count());
        coverage.put(
                "taskEvidence",
                samples.stream()
                        .filter(
                                r ->
                                        r.hasNonNull("taskEvidence")
                                                && Files.isRegularFile(
                                                        out.resolve(
                                                                r.get("taskEvidence").asText())))
                        .count());
        return coverage;
    }

    static void summarize(Path out, JsonNode request) throws IOException {
        Map<String, List<JsonNode>> cases = new LinkedHashMap<>();
        for (JsonNode q : request.required("statements"))
            require(cases.put(label(q), new ArrayList<>()) == null, "Duplicate case");
        Map<String, JsonNode> failures = new LinkedHashMap<>();
        JsonNode runtime = null, complete = null, active = null;
        Set<String> queryIds = new HashSet<>();
        int position = 0;
        boolean warmups = request.at("/sampling/warmups").asInt() == 1;
        Set<String> warmed = new HashSet<>();
        JsonNode statements = request.required("statements");
        try (var reader = Files.newBufferedReader(out.resolve("events.log"));
                var warmupWriter =
                        warmups ? Files.newBufferedWriter(out.resolve("warmups.jsonl")) : null;
                var writer = Files.newBufferedWriter(out.resolve("executions.jsonl"))) {
            String line;
            while ((line = reader.readLine()) != null) {
                require(complete == null && line.startsWith(Timing.PREFIX), "Invalid event stream");
                ObjectNode row = (ObjectNode) JSON.readTree(line.substring(Timing.PREFIX.length()));
                String kind = row.remove("kind").asText();
                if (kind.equals("runtime")) {
                    require(
                            runtime == null
                                    && Timing.CONTRACT.equals(row.required("contract").asText()),
                            "Invalid timing contract");
                    if (request.has("aqe"))
                        require(row.path("aqe").asText().equals(request.get("aqe").asText()),
                                "AQE differs from requested setting");
                    if ("lakeserve".equals(request.path("engine").asText()))
                        require(row.path("lakeserve").equals(request.required("version"))
                                && row.path("workers").equals(request.required("workers"))
                                && row.path("mode").asText().equals("distributed")
                                && row.path("settings").equals(request.required("settings")),
                                "Unexpected Lakeserve runtime");
                    if ("flink".equals(request.path("engine").asText()))
                        require(
                                row.path("flink").equals(request.required("version"))
                                        && row.path("iceberg")
                                                .equals(request.required("icebergVersion"))
                                        && row.path("icebergConnector")
                                                .equals(request.required("icebergConnector"))
                                        && row.path("mode").asText().equals("BATCH")
                                        && row.path("parallelism").asInt()
                                                == request.required("cpus").asInt() - 1,
                                "Unexpected Flink runtime");
                    runtime = row;
                    continue;
                }
                require(runtime != null, "Missing runtime");
                if (kind.equals("complete")) {
                    require(active == null && position == cases.size(), "Unfinished measurement");
                    complete = row;
                    continue;
                }
                String id = label(row);
                List<JsonNode> samples = cases.get(id);
                require(samples != null && !failures.containsKey(id), "Unexpected event");
                boolean warming = warmups && !warmed.contains(id);
                if (kind.equals("attempt")) {
                    require(
                            active == null
                                    && position < statements.size()
                                    && id.equals(label(statements.get(position)))
                                    && row.required("repetition").asInt(-1)
                                            == (warming ? 0 : samples.size() + 1),
                            "Unexpected attempt");
                    active = row;
                    continue;
                }
                require(
                        active != null
                                && id.equals(label(active))
                                && active.required("startedAt").equals(row.required("startedAt"))
                                && active.required("repetition").equals(row.required("repetition")),
                        "Result does not match the active attempt");
                active = null;
                if (kind.equals("failure")) {
                    require(
                            row.required("completed").asInt() == samples.size(),
                            "Inconsistent failure");
                    failures.put(id, row);
                    position++;
                    continue;
                }
                require(kind.equals(warming ? "warmup" : "execution"), "Unexpected result kind");
                if (Set.of("trino", "flink").contains(request.path("engine").asText()))
                    require(queryIds.add(row.required("queryId").asText()), "Reused query ID");
                if ("lakeserve".equals(request.path("engine").asText())) {
                    String evidence = "artifacts/" + id + "-" + row.required("repetition").asInt() + ".json";
                    require(row.path("taskEvidence").asText().equals(evidence), "Missing Lakeserve plan");
                    var observed = LakeserveEvidence.parse(read(out.resolve(evidence)).required("plan").asText(),
                            request.required("workers").asInt(),row.required("query").asText());
                    observed.fields().forEachRemaining(e -> require(row.required(e.getKey()).toString().equals(e.getValue().toString()),
                            "Lakeserve evidence differs for "+e.getKey()));
                    for (var job : observed.required("workerQueryIds"))
                        require(queryIds.add(job.asText()), "Reused Lakeserve job ID");
                }
                if ("flink".equals(request.path("engine").asText())) {
                    String evidence =
                            "artifacts/" + id + "-" + row.required("repetition").asInt() + ".json";
                    require(
                            row.path("taskEvidence").asText().equals(evidence)
                                    && row.path("taskCount").asInt() > 0
                                    && row.path("queryId").asText().matches("[a-f0-9]{32}")
                                    && read(out.resolve(evidence))
                                            .at("/job/jid")
                                            .equals(row.get("queryId")),
                            "Missing or mismatched Flink execution evidence");
                }
                require(
                        row.at("/taskMetrics/ignoredTaskAttempts").asLong() == 0,
                        "Foreign Spark task during measurement");
                for (String metric : METRICS) if (!row.has(metric)) row.putNull(metric);
                if (warming) {
                    double wall = row.required("wallSeconds").asDouble(-1);
                    require(wall >= 0 && Double.isFinite(wall), "Invalid warm-up timing");
                    warmed.add(id);
                    warmupWriter.write(row + "\n");
                    continue;
                }
                samples.add(row);
                var times =
                        samples.stream().map(r -> r.required("wallSeconds").asDouble()).toList();
                if (times.size() == Timing.target(request.required("sampling"), times)) position++;
                writer.write(row + "\n");
            }
        }
        require(
                complete != null
                        && complete.required("cases").intValue() == cases.size()
                        && complete.required("failures").intValue() == failures.size(),
                "Incomplete case inventory");
        var medians = JSON.createArrayNode();
        cases.forEach(
                (key, rows) -> {
                    if (!failures.containsKey(key))
                        medians.add(median(request.required("sampling"), rows));
                });
        if (!medians.isEmpty()) {
            StringJoiner header = new StringJoiner(",");
            medians.get(0).fieldNames().forEachRemaining(header::add);
            StringBuilder csv = new StringBuilder(header + "\n");
            for (JsonNode row : medians) {
                StringJoiner line = new StringJoiner(",");
                row.forEach(value -> line.add(value.asText("")));
                csv.append(line).append('\n');
            }
            Files.writeString(out.resolve("case-medians.csv"), csv);
        }
        ObjectNode snaps = object();
        request.required("tables")
                .fields()
                .forEachRemaining(e -> snaps.set(e.getKey(), e.getValue().required("snapshot")));
        ObjectNode summary =
                object(
                        "engine",
                        request.get("engine"),
                        "resourceProfile",
                        request.get("resourceProfile"),
                        "cpus",
                        request.get("cpus"),
                        "runtime",
                        runtime,
                        "contract",
                        Timing.CONTRACT,
                        "verification",
                        "skipped",
                        "sampling",
                        request.get("sampling"),
                        "cases",
                        cases.size(),
                        "completed",
                        medians.size(),
                        "taskTimingCoverage",
                        taskCoverage(out, cases.values()),
                        "failures",
                        failures.values(),
                        "caseMedians",
                        medians,
                        "snapshots",
                        snaps);
        if (warmups) summary.put("completedWarmups", warmed.size());
        if (request.has("unsupported")) summary.set("unsupported", request.get("unsupported"));
        write(out.resolve("summary.json"), summary);
        if (!failures.isEmpty())
            throw new IllegalStateException(
                    failures.size()
                            + " cases failed. See "
                            + out.resolve("summary.json")
                            + " and the linked error files.");
    }
}

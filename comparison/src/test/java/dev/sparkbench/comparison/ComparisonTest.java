package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;

public final class ComparisonTest {
    private interface Check {
        void run() throws Exception;
    }

    private static void rejects(Check check) throws Exception {
        try {
            check.run();
            throw new AssertionError("Expected failure");
        } catch (IllegalArgumentException | IllegalStateException | IOException expected) {
        }
    }

    private static ObjectNode parameters() {
        ObjectNode p = object();
        for (String name :
                ("actor_pid chosen_domain customer dst_ip dst_port end expanded_keys file_pattern"
                     + " machine page_cid page_end page_high page_low page_sid page_sids page_start"
                     + " powershell_hunt_regex process_name process_pid region residual_expr"
                     + " residual_value shredded_expr shredded_value start domains_10 domains_1000"
                     + " domains_10000")
                        .split(" ")) p.put(name, "'x'");
        for (String key :
                List.of(
                        "late_predicate",
                        "zero_match_predicate",
                        "residual_scope",
                        "shredded_scope",
                        "expanded_scope",
                        "powershell_scope")) p.put(key, "true");
        p.setAll(
                object(
                        "file_min",
                        2,
                        "powershell_command",
                        "command",
                        "regex_counts",
                        "count(*) n",
                        "attribute_generator",
                        "explode(e.attributes)",
                        "union_customers",
                        List.of("0", "1", "2", "3", "4", "5", "6", "7"),
                        "wide_fields",
                        "cid,ocsf_typed_map_digest(eventtype,attributes) AS attributes"));
        var points = p.putObject("points");
        for (String tier : List.of("low", "mid", "high"))
            points.set(tier, object("id", tier, "cid", "cid", "sid", "sid", "kind", "kind"));
        return p;
    }

    private static void sql() throws Exception {
        var suite = Workload.registry();
        List<String> ids = new ArrayList<>();
        suite.forEach(q -> ids.add(q.path("id").asText()));
        assert ids.size() == 63;
        for (boolean small : List.of(true, false)) {
            var tables = object();
            List<String> list =
                    new ArrayList<>(
                            List.of(
                                    "map",
                                    "inventory",
                                    "history",
                                    "enrichment",
                                    "versions",
                                    "aligned",
                                    "domains"));
            if (small) list.addAll(List.of("nested", "variant", "mixed"));
            for (String key : list)
                tables.set(
                        key, object("name", "bench.events." + key, "snapshot", tables.size() + 1));
            var trino = Workload.render(suite, parameters(), tables, ids, true);
            var spark = Workload.render(suite, parameters(), tables, ids, false);
            assert trino.size() == (small ? 129 : 96) && trino.size() == spark.size();
            for (int i = 0; i < trino.size(); i++) {
                String name = label(trino.get(i));
                assert name.equals(label(spark.get(i)));
                String text = trino.get(i).get("sql").asText();
                assert text.contains("FOR VERSION AS OF")
                        && !text.contains(" RLIKE ")
                        && !text.contains("ocsf_")
                        && !text.contains("/*+")
                        && !text.contains("LEFT SEMI")
                        && !text.contains("LATERAL VIEW");
                assert !text.matches("(?s).*INTERVAL [0-9].*");
                if (name.startsWith("Q10"))
                    assert !text.contains("json_")
                            && !spark.get(i).get("sql").asText().contains("to_json");
                if (name.startsWith("Q46")) assert text.endsWith("ORDER BY eventtime , eventid");
                if (name.startsWith("Q51")) assert text.contains("json_format");
                if (name.startsWith("Q39")) assert text.contains("UNNEST");
                if (name.startsWith("Q40-variant")) assert text.contains("TRY_CAST");
                if (name.equals("Q63-map-branches-32"))
                    assert text.split("FOR VERSION AS OF").length == 33;
                if (name.equals("Q62-map-expanded")) assert text.length() > 50000;
            }
        }
        rejects(
                () ->
                        TrinoSql.translate(
                                "SELECT * FROM bench.a.t VERSION AS OF 1 t JOIN bench.a.u VERSION"
                                        + " AS OF 1 u",
                                Map.of("bench.a.t", "1", "bench.a.u", "2")));
        rejects(
                () ->
                        TrinoSql.translate(
                                "SELECT * FROM bench.a.t VERSION AS OF 1; SELECT 1",
                                Map.of("bench.a.t", "1")));
    }

    private static void export(Path root) throws Exception {
        Path folder = Files.createDirectory(root.resolve("export"));
        Path meta = Files.createDirectories(root.resolve("warehouse/events/events_map/metadata"));
        Files.writeString(meta.resolve("version-hint.text"), "2\n");
        var md =
                object(
                        "properties",
                        object("benchmark.input.fingerprint", "fixture"),
                        "current-snapshot-id",
                        2,
                        "refs",
                        object(
                                "benchmark_input",
                                object("snapshot-id", 1),
                                "select_sorted",
                                object("snapshot-id", 2)));
        write(meta.resolve("v2.metadata.json"), md);
        write(
                root.resolve("prepared.json"),
                object(
                        "version",
                        "analytics-v1",
                        "sourceFingerprint",
                        "fixture",
                        "tables",
                        object(
                                "map",
                                object(
                                        "table",
                                        "bench.events.events_map",
                                        "snapshot",
                                        2,
                                        "inputSnapshot",
                                        1))));
        write(folder.resolve("parameters.json"), parameters());
        write(folder.resolve("query-suite.json"), Workload.registry());
        String digest =
                HexFormat.of()
                        .formatHex(
                                MessageDigest.getInstance("SHA-256")
                                        .digest(
                                                Files.readAllBytes(
                                                        folder.resolve("parameters.json"))));
        var export =
                object(
                        "verification",
                        "skipped",
                        "sourceFingerprint",
                        "fixture",
                        "snapshots",
                        object("map", 2),
                        "selection",
                        object("ids", List.of("Q01"), "diagnostics", List.of()),
                        "parametersSha256",
                        digest);
        write(folder.resolve("comparison.json"), export);
        write(folder.resolve("status.json"), object("status", "success"));
        for (String engine : List.of("oss", "comet", "gluten", "quanton", "trino"))
            LocalComparison.main(
                    new String[] {"plan", "--engine", engine, "--export", folder.toString()});
        var tables = Workload.inventory(root, export);
        try (var catalog =
                new ReadOnlyCatalog(root, tables, new InetSocketAddress("127.0.0.1", 0))) {
            var client = HttpClient.newHttpClient();
            String route =
                    "http://127.0.0.1:"
                            + catalog.port()
                            + "/v1/namespaces/events/tables/events_map";
            var get = HttpRequest.newBuilder(URI.create(route));
            var response = client.send(get.build(), HttpResponse.BodyHandlers.ofString());
            assert response.statusCode() == 200
                    && JSON.readTree(response.body()).at("/metadata/current-snapshot-id").asInt()
                            == 2;
            assert client.send(get.DELETE().build(), HttpResponse.BodyHandlers.discarding())
                            .statusCode()
                    == 405;
            assert client.send(
                                    HttpRequest.newBuilder(URI.create(route + "2")).build(),
                                    HttpResponse.BodyHandlers.discarding())
                            .statusCode()
                    == 404;
        }
        write(folder.resolve("parameters.json"), object());
        rejects(() -> Workload.load(folder, export, tables, List.of("Q01"), false));
        ((ObjectNode) md.at("/refs/select_sorted")).put("snapshot-id", 3);
        write(meta.resolve("v2.metadata.json"), md);
        rejects(() -> Workload.inventory(root, export));
    }

    static JsonNode checkTaskReport(
            Path run, String engine, ObjectNode statement, Timing.Execution execution)
            throws Exception {
        var request =
                object(
                        "contract",
                        Timing.CONTRACT,
                        "engine",
                        engine,
                        "sampling",
                        LocalComparison.policy(
                                Map.of("--repetitions", "1", "--short-query-seconds", "0")),
                        "tables",
                        object(),
                        "statements",
                        List.of(statement));
        Path artifacts = Files.createDirectories(run.resolve("artifacts"));
        try (var timing = new Timing(artifacts)) {
            timing.measure(
                    request,
                    engine.equals("trino") ? object("version", "484") : object("spark", "4"),
                    execution);
        }
        Files.move(artifacts.resolve("events.log"), run.resolve("events.log"));
        Report.summarize(run, request);
        var summary = read(run.resolve("summary.json"));
        var row = read(run.resolve("executions.jsonl"));
        assert Files.isRegularFile(run.resolve(row.required("taskEvidence").asText()));
        var coverage = summary.required("taskTimingCoverage");
        assert coverage.get("executions").asInt() == 1;
        assert coverage.get("taskEvidence").asInt() == 1;
        assert coverage.get("taskStages").asInt() == 1;
        var csv = Files.readAllLines(run.resolve("case-medians.csv"));
        var headers = List.of(csv.get(0).split(","));
        for (String field :
                List.of(
                        "taskCount",
                        "taskElapsedSeconds",
                        "taskRunSeconds",
                        "taskCpuSeconds",
                        "averageParallelism",
                        "maxStageTaskRatio")) {
            String name = "median" + Character.toUpperCase(field.charAt(0)) + field.substring(1);
            assert coverage.get(field).asInt() == 1 : field;
            assert row.required(field).isNumber();
            assert summary.at("/caseMedians/0/" + name).asDouble() == row.get(field).asDouble();
            assert Double.parseDouble(csv.get(1).split(",", -1)[headers.indexOf(name)])
                    == row.get(field).asDouble();
        }
        return row;
    }

    private static void timing(Path root) throws Exception {
        var policy = LocalComparison.policy(Map.of());
        assert Timing.target(policy, List.of(1d, 8d, 90d, 90d)) == 5;
        assert Timing.target(policy, List.of(1d, 9d)) == 2;
        rejects(() -> LocalComparison.policy(Map.of("--short-query-seconds", "NaN")));
        rejects(() -> LocalComparison.policy(Map.of("--short-repetitions", "2")));
        var request =
                object(
                        "contract",
                        Timing.CONTRACT,
                        "engine",
                        "oss",
                        "sampling",
                        policy,
                        "tables",
                        object(),
                        "statements",
                        List.of(
                                object("query", "Q01", "table", "map", "case", "base"),
                                object("query", "Q02", "table", "map", "case", "base")));
        for (boolean fail : List.of(true, false)) {
            Path out = Files.createDirectory(root.resolve("timing-" + fail));
            try (var timing = new Timing(out)) {
                timing.measure(
                        request,
                        object("spark", "4.1.4"),
                        (s, rep) -> {
                            boolean first = s.path("query").asText().equals("Q01");
                            if (fail && first && rep == 2)
                                throw new IOException(
                                        "private detail",
                                        new IllegalStateException(
                                                "Unsupported MAP lookup on 'private-value'\n"
                                                        + "Reason: invalid argument"));
                            var result = object("wallSeconds", first ? rep : 5, "rows", 100);
                            if (first) {
                                result.put("taskRunSeconds", rep * 3);
                                result.put("averageParallelism", 3);
                            }
                            return result;
                        });
            }
            if (fail) rejects(() -> Report.summarize(out, request));
            else Report.summarize(out, request);
            var summary = read(out.resolve("summary.json"));
            assert !summary.toString().contains("private detail")
                    && summary.path("completed").asInt() == (fail ? 1 : 2);
            assert summary.at("/caseMedians/0/repetitions").intValue() == (fail ? 2 : 5);
            assert summary.at("/caseMedians/0/medianSeconds").doubleValue() == (fail ? 5 : 3);
            assert summary.at("/caseMedians/0/medianTaskRunSeconds").asInt(-1) == (fail ? -1 : 9);
            assert summary.at("/caseMedians/0/medianAverageParallelism").asInt(-1)
                    == (fail ? -1 : 3);
            assert summary.at("/caseMedians/0/medianMaxStageTaskRatio").isNull();
            assert Files.readString(out.resolve("case-medians.csv"))
                    .contains("medianTaskElapsedSeconds");
            if (fail) {
                var failure = summary.at("/failures/0");
                assert failure.get("repetition").asInt() == 2
                        && failure.get("completed").asInt() == 1;
                assert failure.get("diagnostic")
                        .asText()
                        .equals("artifacts/Q01-map-base-2.error.json");
                var details = read(out.resolve("Q01-map-base-2.error.json"));
                assert details.at("/causes/1/type")
                        .asText()
                        .equals("java.lang.IllegalStateException");
                assert details.at("/causes/1/message").asText().contains("Unsupported MAP lookup");
                assert details.at("/causes/1/message").asText().contains("invalid argument");
                assert !details.toString().contains("private-value");
                assert details.at("/causes/1/stack").size() > 0;
            }
            List<String> lines = Files.readAllLines(out.resolve("events.log"));
            lines.remove(lines.size() - 1);
            Files.write(out.resolve("events.log"), lines);
            rejects(() -> Report.summarize(out, request));
            Files.write(out.resolve("events.log"), lines.subList(0, 2));
            assert Report.failedRun(out, "minikube", new IOException())
                    .at("/inFlight/query")
                    .asText()
                    .equals("Q01");
        }
    }

    private static void diagnostics(Path root) throws Exception {
        var error =
                new IllegalArgumentException(
                        "Authorization: Bearer private-marker",
                        new IOException(
                                "Native failure at 10.1.2.3:4312\n"
                                        + "SELECT 'private-marker' FROM hidden"));
        var details = FailureDetails.describe(error, false);
        assert details.at("/causes/0/messageRedacted").asBoolean();
        assert !details.toString().contains("private-marker")
                && !details.toString().contains("10.1.2.3");
        assert details.at("/causes/1/message").asText().contains("Native failure");
        var failure =
                new TrinoTiming.TrinoQueryFailure(
                        "test_123",
                        object(
                                "errorName",
                                "TYPE_MISMATCH",
                                "errorType",
                                "USER_ERROR",
                                "errorCode",
                                58,
                                "message",
                                "Expected BIGINT, found ARRAY",
                                "errorLocation",
                                object("lineNumber", 2, "columnNumber", 4),
                                "failureInfo",
                                object(
                                        "type",
                                        "io.trino.spi.TrinoException",
                                        "message",
                                        "password=private-marker",
                                        "stack",
                                        List.of("io.trino.Driver.execute(Driver.java:7)"))));
        var server = FailureDetails.describe(failure, false).path("trino");
        assert server.get("errorName").asText().equals("TYPE_MISMATCH")
                && server.get("queryId").asText().equals("test_123");
        assert server.get("errorCode").asInt() == 58 && server.get("columnNumber").asInt() == 4;
        assert !server.toString().contains("private-marker")
                && server.at("/causes/0/stack").size() == 1;
        ObjectNode header = object();
        FailureDetails.save(root.resolve("missing"), "failure.json", header, error, false);
        assert header.has("diagnosticUnavailable");
    }

    private static void trino(Path root) throws Exception {
        var sink =
                object(
                        "operatorType",
                        "ExplainAnalyzeOperator",
                        "inputPositions",
                        15000,
                        "outputPositions",
                        1);
        var order = object("operatorType", "OrderByOperator");
        var info =
                object(
                        "queryId",
                        "test",
                        "state",
                        "FINISHED",
                        "finalQueryInfo",
                        true,
                        "queryStats",
                        object(
                                "operatorSummaries",
                                List.of(order, sink),
                                "totalTasks",
                                2,
                                "totalScheduledTime",
                                "4s",
                                "totalCpuTime",
                                "3s"),
                        "stages",
                        JSON.readTree(
                                """
{"stages":[{"stageId":"test.0","stageStats":{"totalTasks":2},"tasks":[
 {"taskStatus":{"state":"FINISHED"},"stats":{"elapsedTime":"2s","totalScheduledTime":"1s"}},
 {"taskStatus":{"state":"FINISHED"},"stats":{"elapsedTime":"3s","totalScheduledTime":"3s"}}
]}]}
"""));
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String sql = "SELECT id FROM events ORDER BY id";
        server.createContext(
                "/",
                exchange -> {
                    try (exchange) {
                        ObjectNode body;
                        switch (exchange.getRequestURI().getPath()) {
                            case "/v1/statement" -> {
                                assert new String(exchange.getRequestBody().readAllBytes())
                                        .equals("EXPLAIN ANALYZE " + sql);
                                body =
                                        object(
                                                "id",
                                                "test",
                                                "nextUri",
                                                "http://other/v1/statement/test");
                            }
                            case "/v1/statement/test" ->
                                    body =
                                            object(
                                                    "id",
                                                    "test",
                                                    "data",
                                                    List.of(List.of("report")),
                                                    "stats",
                                                    object("state", "FINISHED"));
                            case "/v1/query/test" -> body = info;
                            default -> throw new AssertionError();
                        }
                        byte[] data = JSON.writeValueAsBytes(body);
                        exchange.sendResponseHeaders(200, data.length);
                        exchange.getResponseBody().write(data);
                    }
                });
        server.start();
        try {
            var client =
                    new TrinoTiming(
                            URI.create("http://127.0.0.1:" + server.getAddress().getPort()));
            Path run = root.resolve("trino-timing");
            var result =
                    checkTaskReport(
                            run,
                            "trino",
                            object("query", "Q46", "table", "map", "case", "base", "sql", sql),
                            (s, rep) -> client.execute(s, rep, run.resolve("artifacts")));
            assert result.get("taskElapsedSeconds").asDouble() == 5;
            assert result.get("taskRunSeconds").asDouble() == 4;
            assert result.get("maxStageTaskRatio").asDouble() == 1.5;
            assert result.get("rows").asLong() == 15000
                    && result.at("/plan/sortNodes").asInt() == 1;
        } finally {
            server.stop(0);
        }
        info.putArray("warnings").add(object("warningCode", object("name", "REDUNDANT_ORDER_BY")));
        rejects(() -> TrinoTiming.analyze(info, "Q46"));
        info.remove("warnings");
        info.set("queryStats", object("operatorSummaries", List.of(sink)));
        rejects(() -> TrinoTiming.analyze(info, "Q46"));
        info.set("queryStats", object("operatorSummaries", List.of(order)));
        rejects(() -> TrinoTiming.analyze(info, "Q46"));
    }

    private static void manifests() throws Exception {
        var resources = new Manifests("trial", "bench", "run");
        for (String engine : List.of("oss", "comet", "quanton")) {
            var spec = resources.spark(engine).get("spec");
            if (engine.equals("quanton")) {
                spec = spec.required("sparkApplicationSpec");
                assert spec.at("/deps/jars").size() == 1;
                assert spec.at("/sparkConf/spark.driver.extraClassPath")
                        .asText()
                        .contains("iceberg-spark-quanton.jar");
            }
            assert spec.get("type").asText().equals("Java") && !spec.toString().contains(".py");
            assert spec.get("mainClass").asText().equals(SparkTiming.class.getName());
            assert spec.at("/driver/coreLimit").asText().equals("1")
                    && spec.at("/executor/coreLimit").asText().equals("7");
            assert spec.at("/executor/memory")
                    .asText()
                    .equals(engine.equals("comet") ? "4g" : "12g");
            if (engine.equals("comet"))
                assert spec.at("/sparkConf/spark.memory.offHeap.size").asText().equals("8g");
            for (String role : List.of("driver", "executor")) {
                assert spec.at("/" + role + "/labels/benchmark-run").asText().equals("trial");
                String prefix = "spark.kubernetes." + role + ".volumes.hostPath.";
                for (String mount : List.of("warehouse", "runtime"))
                    assert spec.get("sparkConf")
                            .required(prefix + mount + ".mount.readOnly")
                            .asBoolean();
                assert spec.get("sparkConf").has(prefix + "artifacts.mount.path")
                        == role.equals("driver");
            }
        }
        JsonNode profile = read(Path.of("config/engines/trino.json"));
        var trino = resources.trino(profile);
        assert trino.at("/items").size() == 7;
        for (JsonNode resource : trino.path("items"))
            assert resource.at("/metadata/labels/benchmark-run").asText().equals("trial");
        assert trino.at("/items/2/spec/containers/0/command/0").asText().equals("java");
        assert !trino.toString().contains("python");
        ((ObjectNode) profile.get("catalog")).put("fs.cache.enabled", "true");
        rejects(() -> resources.trino(profile));
        assert Utilization.quantity("200m") == 0.2 && Utilization.quantity("1024Ki") == 1048576;
    }

    private static void lifecycle(Path root) throws Exception {
        var resources = new Manifests("trial", "bench", "run");
        var trino = resources.trino(read(Path.of("config/engines/trino.json")));
        List<String> created = new ArrayList<>(), deleted = new ArrayList<>();
        var fixture =
                new Minikube.Command() {
                    public String run(List<String> cmd, String stdin) throws IOException {
                        if (cmd.get(0).equals("minikube"))
                            return object(
                                            "valid",
                                            List.of(
                                                    object(
                                                            "Name",
                                                            "trial",
                                                            "Status",
                                                            "Running",
                                                            "Config",
                                                            object(
                                                                    "Driver",
                                                                    "docker",
                                                                    "Nodes",
                                                                    List.of(object())))))
                                    .toString();
                        if (cmd.get(0).equals("docker"))
                            return JSON.writeValueAsString(
                                    List.of(
                                            object(
                                                    "Destination",
                                                    Manifests.MOUNT,
                                                    "Type",
                                                    "bind",
                                                    "Source",
                                                    root.toString(),
                                                    "RW",
                                                    true)));
                        assert cmd.subList(1, 5)
                                .equals(List.of("--context", "trial", "-n", "bench"));
                        if (cmd.contains("nodes"))
                            return object(
                                            "items",
                                            List.of(
                                                    object(
                                                            "metadata",
                                                            object(
                                                                    "name",
                                                                    "trial",
                                                                    "labels",
                                                                    object(
                                                                            "minikube.k8s.io/name",
                                                                            "trial")),
                                                            "status",
                                                            object(
                                                                    "conditions",
                                                                    List.of(
                                                                            object(
                                                                                    "type", "Ready",
                                                                                    "status",
                                                                                    "True"))))))
                                    .toString();
                        if (cmd.contains("create")) {
                            var item = JSON.readTree(stdin);
                            String id =
                                    item.get("kind").asText().toLowerCase(Locale.ROOT)
                                            + "/"
                                            + item.at("/metadata/name").asText();
                            if (id.equals("pod/trial-worker"))
                                throw new IOException("resource collision");
                            created.add(id);
                        }
                        if (cmd.contains("delete")) deleted.add(cmd.get(7) + "/" + cmd.get(8));
                        if (cmd.contains(
                                "quantonsparkapplications.quantonsparkoperator.onehouse.ai"))
                            return object(
                                            "status",
                                            object("sparkApplicationName", "reported-child"))
                                    .toString();
                        if (cmd.contains("reported-child"))
                            return object(
                                            "spec",
                                            object("image", "operator-selected"),
                                            "status",
                                            object(
                                                    "driverInfo",
                                                    object("podName", "reported-driver"),
                                                    "applicationState",
                                                    object("state", "COMPLETED")))
                                    .toString();
                        if (cmd.contains("logs")) return "unrelated log line with Velox";
                        return "{}";
                    }
                };
        rejects(() -> new Minikube("other", "bench", root, fixture));
        rejects(() -> new Minikube("trial", "bench", root.resolve("other"), fixture));
        for (String remaining : List.of("pods", "sparkapplications.sparkoperator.k8s.io", "none")) {
            Minikube.Command state =
                    (cmd, input) -> {
                        String kind = "sparkapplications.sparkoperator.k8s.io";
                        if (cmd.contains("api-resources")) return kind;
                        if (cmd.contains("get") && (cmd.contains("pods") || cmd.contains(kind)))
                            return object(
                                            "items",
                                            cmd.contains(remaining)
                                                    ? List.of(
                                                            object(
                                                                    "status",
                                                                    object("phase", "Pending")))
                                                    : List.of())
                                    .toString();
                        return fixture.run(cmd, input);
                    };
            try (var cluster = new Minikube("trial", "bench", root, state)) {
                if ("none".equals(remaining)) cluster.requireIdleNamespace();
                else rejects(cluster::requireIdleNamespace);
            }
        }
        rejects(
                () -> {
                    try (var cluster = new Minikube("trial", "bench", root, fixture)) {
                        cluster.submit(trino, root);
                    }
                });
        Collections.reverse(created);
        assert created.size() == 6 && created.equals(deleted);
        try (var cluster = new Minikube("trial", "bench", root, fixture)) {
            cluster.submit(resources.spark("quanton"), root);
        }
        var markers = read(root.resolve("native-markers.json"));
        assert markers.path("velox").asInt() == 1 && !markers.toString().contains("unrelated");
        List<String> calls = new ArrayList<>();
        Minikube.Command failed =
                (cmd, stdin) -> {
                    if (cmd.contains("get")
                            && cmd.contains(
                                    "quantonsparkapplications.quantonsparkoperator.onehouse.ai"))
                        return object(
                                        "status",
                                        object(
                                                "phase",
                                                "Failed",
                                                "sparkApplicationName",
                                                "reported-child"))
                                .toString();
                    if (cmd.contains("reported-child"))
                        return fixture.run(cmd, stdin).replace("COMPLETED", "FAILED");
                    if (cmd.contains("reported-driver")) {
                        if (cmd.contains("logs")) {
                            calls.add("logs");
                            return "Caused by: java.lang.OutOfMemoryError: private-marker";
                        }
                        return object(
                                        "status",
                                        object(
                                                "containerStatuses",
                                                List.of(
                                                        object(
                                                                "name",
                                                                "spark-kubernetes-driver",
                                                                "state",
                                                                object(
                                                                        "terminated",
                                                                        object(
                                                                                "reason",
                                                                                "OOMKilled",
                                                                                "exitCode",
                                                                                137,
                                                                                "message",
                                                                                "private-marker"))))))
                                .toString();
                    }
                    if (cmd.contains("delete")) calls.add("delete");
                    return fixture.run(cmd, stdin);
                };
        rejects(
                () -> {
                    try (var cluster = new Minikube("trial", "bench", root, failed)) {
                        cluster.submit(resources.spark("quanton"), root);
                    }
                });
        var crash = read(root.resolve("cluster.error.json"));
        assert crash.path("operatorPhase").asText().equals("Failed")
                && crash.path("applicationPhase").asText().equals("FAILED");
        assert calls.equals(List.of("logs", "delete"));
        assert crash.at("/driver/exitCode").asInt() == 137
                && crash.at("/driver/reason").asText().equals("OOMKilled");
        assert crash.at("/driver/exceptionTypes/0").asText().equals("java.lang.OutOfMemoryError");
        assert !crash.toString().contains("private-marker");
    }

    private static void taskTimes() throws Exception {
        var metrics =
                object(
                        "taskAttempts",
                        4,
                        "taskElapsedMs",
                        9000,
                        "executorRunMs",
                        8000,
                        "executorCpuNs",
                        3500000000L);
        var row = object("wallSeconds", 6, "taskMetrics", metrics);
        TaskTimes.spark(row, Map.of("1.0", List.of(5000L, 1000L, 1000L), "1.1", List.of(1000L)));
        assert row.get("taskElapsedSeconds").asDouble() == 9;
        assert row.get("taskRunSeconds").asDouble() == 8;
        assert row.get("taskCpuSeconds").asDouble() == 3.5;
        assert row.get("averageParallelism").asDouble() == 8d / 6;
        assert row.get("maxStageTaskRatio").asDouble() == 5;
        assert row.get("taskStages").size() == 2;
        for (var stage : row.get("taskStages")) {
            if (stage.get("stage").asText().equals("1.0")) {
                assert stage.get("p50RunSeconds").asDouble() == 1;
                assert stage.get("p95RunSeconds").asDouble() == 5;
            } else assert !stage.has("maxToMedian");
        }
        metrics.put("taskAttemptsWithoutMetrics", 1);
        var partial = object("wallSeconds", 0, "taskMetrics", metrics);
        TaskTimes.spark(partial, Map.of("1.0", List.of(0L, 0L, 1000L)));
        assert partial.get("taskCount").asInt() == 5;
        assert !partial.has("taskRunSeconds") && !partial.has("taskCpuSeconds");
        assert !partial.has("averageParallelism") && !partial.has("maxStageTaskRatio");

        var info =
                JSON.readTree(
                        """
{"queryStats":{"totalTasks":2,"totalScheduledTime":"1.25m","totalCpuTime":"250ms"},
 "stages":{"stages":[{"stageId":"query.2","stageStats":{"totalTasks":2},"tasks":[
    {"taskStatus":{"state":"FINISHED"},"stats":{"elapsedTime":"4s","totalScheduledTime":"60s"}},
    {"taskStatus":{"state":"FINISHED"},"stats":{"elapsedTime":"3500ms","totalScheduledTime":"15s"}}
 ]}]}}
""");
        var trino = object("wallSeconds", 5);
        TaskTimes.trino(trino, info);
        assert trino.get("taskElapsedSeconds").asDouble() == 7.5;
        assert trino.get("taskRunSeconds").asDouble() == 75;
        assert trino.get("taskCpuSeconds").asDouble() == 0.25;
        assert trino.get("averageParallelism").asDouble() == 15;
        assert trino.get("maxStageTaskRatio").asDouble() == 1.6;
        assert trino.at("/taskStages/0/stage").asText().equals("2");
        ((ObjectNode) info.get("queryStats"))
                .put("totalTasks", 3)
                .put("totalScheduledTime", "unknown");
        var pruned = object("wallSeconds", 0);
        TaskTimes.trino(pruned, info);
        assert !pruned.has("taskElapsedSeconds") && !pruned.has("taskRunSeconds");
        assert !pruned.has("averageParallelism");
    }

    public static void main(String[] args) throws Exception {
        Path build = Files.createDirectories(Path.of("build")).toRealPath();
        Path root = Files.createTempDirectory(build, "comparison-test-");
        try {
            sql();
            export(root);
            timing(root);
            IsolationTest.run(root);
            taskTimes();
            diagnostics(root);
            trino(root);
            GlutenTest.run(root);
            manifests();
            lifecycle(root);
        } finally {
            try (var stream = Files.walk(root)) {
                for (Path p : stream.sorted(Comparator.reverseOrder()).toList()) Files.delete(p);
            }
        }
        System.out.println("Java comparison tests passed");
    }
}

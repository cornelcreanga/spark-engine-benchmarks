package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

final class LakeserveTest {
    private static final String PLAN =
            """
== Physical Plan ==
ProjectionExec: expr=[#1@0 as eventtime, #2@1 as eventid], metrics=[output_rows=10.00 K, elapsed_compute=10µs]
  SortPreservingMergeExec: [#1@0 ASC, #2@1 ASC], metrics=[output_rows=10.00 K]
    GatherExec: query=abc-1, mode=merge, workers=2, splits=4, metrics=[output_rows=10.00 K]

== Distributed Plan ==
Stages of query abc-1 on workers:
Task on worker worker-1:
  SortExec: expr=[eventtime@1 ASC, eventid@0 ASC], preserve_partitioning=[true], metrics=[output_rows=4.89 K]
Task on worker worker-2:
  SortExec: expr=[eventtime@1 ASC, eventid@0 ASC], preserve_partitioning=[true], metrics=[output_rows=5.11 K]
""";

    private interface Checked {
        void run() throws Exception;
    }

    private static void rejects(Checked op) throws Exception {
        try {
            op.run();
            throw new AssertionError("Expected rejection");
        } catch (IllegalArgumentException | IOException expected) {
        }
    }

    static void resources(JsonNode manifest, int workers, int cores) {
        assert !manifest.toString().contains("stringData");
        assert !manifest.toString().contains("--no-password");
        var template = manifest.at("/items/0");
        assert template.required("kind").asText().equals("Secret");
        var secret = LakeserveCluster.credentials(template);
        assert !template.has("stringData");
        assert !secret.get("stringData")
                .equals(LakeserveCluster.credentials(template).get("stringData"));
        assert secret.at("/stringData/mesh").asText().length() >= 32;
        var observed = object();
        double cpu = 0, bytes = 0;
        int seen = 0;
        for (var item : manifest.required("items")) {
            if (!item.path("kind").asText().equals("Pod")) continue;
            var role = item.at("/metadata/labels/benchmark-role").asText();
            var container = item.at("/spec/containers/0");
            var resources = container.required("resources");
            assert resources.path("requests").equals(resources.path("limits"));
            observed.set(
                    role, object("digest", "sha256:" + "a".repeat(64), "resources", resources));
            assert !item.at("/spec/automountServiceAccountToken").asBoolean(true);
            if (role.equals("client")) {
                assert container.get("command").toString().contains("LakeserveTiming");
                continue;
            }
            assert container.at("/volumeMounts/0/readOnly").asBoolean();
            assert container.at("/volumeMounts/0/mountPath").asText().equals(Manifests.WAREHOUSE);
            assert container.path("args").toString().contains("--mesh-secret-file");
            if (role.equals("coordinator")) {
                assert item.at("/spec/initContainers/0/args/0").asText().equals("password");
                continue;
            }
            assert role.equals("worker-" + (++seen));
            cpu += Utilization.quantity(resources.at("/limits/cpu").asText());
            bytes += Utilization.quantity(resources.at("/limits/memory").asText());
        }
        assert seen == workers && Math.abs(cpu - cores) < 1e-8 && bytes == 15L * 1024 * 1024 * 1024;
        LakeserveCluster.checkPods(manifest, observed);
    }

    static void run(Path root) throws Exception {
        var config = read(Path.of("config/engines/lakeserve.json"));
        var m = new Manifests("sample", "bench", "run", 5);
        for (int workers : List.of(2, 3, 5))
            resources(new LakeserveCluster(m, config, workers).manifest(), workers, 5);
        var invalid = config.deepCopy();
        ((ObjectNode) invalid).put("image", "lakeserve:latest");
        rejects(() -> new LakeserveCluster(m, invalid, 2).manifest());
        var idle =
                """
                lakeserve_query_memory_held_bytes 0
                lakeserve_query_memory_reserved_bytes 0
                lakeserve_admission_running 0
                lakeserve_admission_queued 0
                """;
        assert LakeserveTiming.idle(idle, true);
        assert !LakeserveTiming.idle(idle.replace("running 0", "running 1"), true);
        assert !LakeserveTiming.idle(idle.replace("held_bytes 0", "held_bytes 1"), false);
        rejects(() -> LakeserveTiming.idle("", true));
        rejects(() -> LakeserveTiming.rows(400, object("error", "invalid").toString()));
        rejects(
                () ->
                        LakeserveTiming.rows(
                                200, object("rows", List.of(), "truncated", true).toString()));
        var response = object("rows", List.of(List.of(PLAN)), "truncated", false);
        assert LakeserveTiming.scalar(LakeserveTiming.rows(200, response.toString())).equals(PLAN);
        var result = LakeserveEvidence.parse(PLAN, 2, "Q46");
        assert LakeserveEvidence.rounded(result) && result.get("taskCount").asInt() == 2;
        var exact = LakeserveEvidence.parse(PLAN.replaceFirst("10.00 K", "91"), 2, "Q46");
        assert exact.get("rows").asLong() == 91;
        var join =
                PLAN.replace(
                        "Stages of query",
                        "Join pruning:\nover budget 0, retried 0, reused 0; adapted 0\nStages of query");
        assert LakeserveEvidence.parse(join, 2, "Q25").get("taskCount").asInt() == 2;
        rejects(() -> LakeserveEvidence.parse(join.replace("retried 0", "retried 1"), 2, "Q25"));
        rejects(() -> LakeserveEvidence.parse(join.replace("reused 0", "reused 1"), 2, "Q25"));
        rejects(() -> LakeserveEvidence.parse(join + "stage retried", 2, "Q25"));
        for (String bad :
                List.of(
                        PLAN.split("== Distributed")[0],
                        PLAN.replace("worker-2", "worker-1"),
                        PLAN.replace("worker-2", "worker-3"),
                        PLAN.replace("worker-2:", "worker-2, attempt 2:"),
                        PLAN.replace("eventtime@1 ASC", "cid@1 ASC"),
                        PLAN.replace("mode=merge", "mode=union"),
                        PLAN.replace("query=abc-1", "query=xyz-2"),
                        PLAN + "1 of 2 stage runs sent no metrics within 5s"))
            rejects(() -> LakeserveEvidence.parse(bad, 2, "Q46"));
        String sql = "SELECT a FROM bench.db.events VERSION AS OF 2 ORDER BY a";
        assert JSON.readTree(LakeserveSql.body(sql))
                .path("sql")
                .asText()
                .equals("EXPLAIN ANALYZE " + sql);
        var statement = object("query", "Q46", "table", "map", "case", "base", "sql", sql);
        var excluded = JSON.createArrayNode();
        var oversized = statement.deepCopy().put("sql", "x".repeat(1048576));
        assert LakeserveSql.select(JSON.createArrayNode().add(oversized), excluded).isEmpty();
        assert excluded.size() == 1 && !excluded.get(0).has("sql");
        var dir = Files.createDirectory(root.resolve("lakeserve"));
        var artifacts = Files.createDirectory(dir.resolve("artifacts"));
        var req =
                object(
                        "engine",
                        "lakeserve",
                        "contract",
                        Timing.CONTRACT,
                        "workers",
                        2,
                        "version",
                        config.get("version"),
                        "settings",
                        config.get("server"),
                        "statements",
                        List.of(statement),
                        "tables",
                        object(),
                        "sampling",
                        object("minRepetitions", 1, "maxRepetitions", 1, "shortQuerySeconds", 0));
        var runtime =
                object(
                        "lakeserve",
                        config.get("version"),
                        "mode",
                        "distributed",
                        "workers",
                        2,
                        "settings",
                        config.get("server"));
        var evidence = artifacts.resolve("Q46-map-base-1.json");
        try (var timing = new Timing(artifacts)) {
            timing.measure(
                    req,
                    runtime,
                    (s, n) -> {
                        write(evidence, object("plan", PLAN));
                        return result.put("wallSeconds", 0.125);
                    });
        }
        Files.move(artifacts.resolve("events.log"), dir.resolve("events.log"));
        Report.summarize(dir, req);
        var summary = read(dir.resolve("summary.json"));
        assert summary.path("completed").asInt() == 1;
        assert summary.at("/caseMedians/0/medianTaskRunSeconds").isNull();
        write(evidence, object("plan", PLAN.replace("abc-1", "abc-2")));
        rejects(() -> Report.summarize(dir, req));
    }
}

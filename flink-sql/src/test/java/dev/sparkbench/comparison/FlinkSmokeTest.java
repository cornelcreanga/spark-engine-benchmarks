package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.RemoteStreamEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Exercise the standalone server commands, Iceberg snapshot hints, drain and report on loopback.
 */
public final class FlinkSmokeTest {
    private static final String HOST = "127.0.0.1";

    private static int port() throws Exception {
        try (var socket = new ServerSocket(0, 1, InetAddress.getByName(HOST))) {
            return socket.getLocalPort();
        }
    }

    private static Process start(JsonNode pod, Path root) throws Exception {
        var cmd = new ArrayList<String>();
        var container = pod.at("/spec/containers/0");
        for (var arg : container.required("command")) {
            String s = arg.asText().replace("$(POD_IP)", HOST);
            if (s.equals("java"))
                s = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            if (s.equals(RUNTIME + "/*")) s = System.getProperty("java.class.path");
            if (s.equals(RUNTIME.toString())) s = root.toString();
            if (s.startsWith("-Xmx")) s = "-Xmx512m";
            cmd.add(s);
        }
        var builder =
                new ProcessBuilder(cmd)
                        .redirectErrorStream(true)
                        .redirectOutput(
                                root.resolve(container.get("name").asText() + ".log").toFile());
        builder.environment().put("FLINK_CONF_DIR", root.toString());
        return builder.start();
    }

    private static void stop(Process p) throws Exception {
        p.destroy();
        if (!p.waitFor(10, TimeUnit.SECONDS)) p.destroyForcibly().waitFor();
    }

    public static void main(String[] args) throws Exception {
        var root = Files.createTempDirectory(Path.of("build"), "flink-test-").toAbsolutePath();
        System.out.println("Testing Flink under " + root);
        var manifests = new Manifests(HOST, "test", "run", 2);
        int rest = port();
        int rpc = port();
        var config =
                manifests
                        .flinkConfig()
                        .put("rest.port", rest)
                        .put("rest.bind-address", HOST)
                        .put("jobmanager.bind-host", HOST)
                        .put("jobmanager.rpc.port", rpc)
                        .put("jobmanager.rpc.bind-port", rpc)
                        .put("taskmanager.bind-host", HOST)
                        .put("blob.server.port", "0")
                        .put("taskmanager.memory.process.size", "1536m")
                        .put("taskmanager.memory.task.heap.size", "384m")
                        .put("taskmanager.memory.managed.size", "128m")
                        .put("taskmanager.memory.network.min", "64m")
                        .put("taskmanager.memory.network.max", "64m")
                        .put("taskmanager.memory.jvm-overhead.min", "448m")
                        .put("taskmanager.memory.jvm-overhead.max", "448m")
                        .put("io.tmp.dirs", root.resolve("tmp").toString());
        write(root.resolve("config.yaml"), config);
        var manifest = manifests.flink();
        var jm = start(manifest.at("/items/2"), root);
        try {
            var tm = start(manifest.at("/items/3"), root);
            try {
                new FlinkJobs(HOST, rest, 2).awaitIdle(true);
                test(root, rest);
            } finally {
                stop(tm);
            }
        } finally {
            stop(jm);
        }
    }

    private static void test(Path root, int rest) throws Exception {
        var warehouse = Files.createDirectory(root.resolve("warehouse"));
        String location = warehouse.toUri().toString();
        String name = "bench.smoke.events_map";
        String snapshot;
        try (var env =
                new RemoteStreamEnvironment(HOST, rest, new Configuration(), new String[0])) {
            env.setRuntimeMode(RuntimeExecutionMode.BATCH);
            env.setParallelism(1);
            var sql = StreamTableEnvironment.create(env, EnvironmentSettings.inBatchMode());
            FlinkTiming.catalog(sql, location);
            sql.executeSql("CREATE DATABASE bench.smoke");
            sql.executeSql(
                    "CREATE TABLE "
                            + name
                            + " (eventid STRING, dst_endpoint__port BIGINT, eventtime"
                            + " TIMESTAMP_LTZ(6), cid STRING, sid STRING, eventtype STRING,"
                            + " http_response__latency BIGINT, attributes MAP<STRING, STRING>) WITH"
                            + " ('format-version'='2')");
            String insert = "INSERT INTO " + name + " VALUES ";
            String row =
                    ",CAST(TIMESTAMP '2024-01-01 10:00:00' AS"
                        + " TIMESTAMP_LTZ(6)),'c','s','http_activity',42,MAP['http_request.http_headers','[{\"name\":\"Host\",\"value\":\"a\"}]'])";
            sql.executeSql(insert + "('1',443" + row + ",('2',80" + row).await();
            var meta = warehouse.resolve("smoke/events_map/metadata");
            var version = Files.readString(meta.resolve("version-hint.text")).strip();
            snapshot =
                    read(meta.resolve("v" + version + ".metadata.json"))
                            .required("current-snapshot-id")
                            .asText();
            sql.executeSql(insert + "('3',80" + row).await();
            sql.getCatalog("bench").orElseThrow().close();
        }
        var out = Files.createDirectory(root.resolve("artifacts"));
        var request =
                object(
                        "engine",
                        "flink",
                        "contract",
                        Timing.CONTRACT,
                        "version",
                        FlinkSql.VERSION,
                        "icebergVersion",
                        FlinkSql.ICEBERG,
                        "icebergConnector",
                        FlinkSql.CONNECTOR,
                        "cpus",
                        3,
                        "resourceProfile",
                        "test",
                        "sampling",
                        object("minRepetitions", 2, "maxRepetitions", 2, "shortQuerySeconds", 0),
                        "tables",
                        object("map", object("name", name, "snapshot", Long.parseLong(snapshot))));
        var params = object("wide_fields", "eventid");
        String ports = "SELECT 443 AS k UNION ALL SELECT 443";
        params.putArray("exclusions")
                .add(
                        object(
                                "label",
                                "null",
                                "blocked",
                                ports + " UNION ALL SELECT CAST(NULL AS INT)"))
                .add(object("label", "nonnull", "blocked", ports))
                .add(
                        object(
                                "label",
                                "empty",
                                "blocked",
                                "SELECT CAST(NULL AS INT) AS k WHERE false"));
        var statements =
                Workload.render(
                        Workload.registry(true),
                        params,
                        request.get("tables"),
                        List.of("Q39", "Q46", "Q70", "Q79"),
                        Workload.Dialect.FLINK);
        request.set(
                "statements",
                FlinkSql.translate(
                        statements, request.get("tables"), request.putArray("unsupported")));
        require(
                request.get("statements").size() == 9
                        && request.get("unsupported").size() == 4
                        && request.at("/unsupported/3/case").asText().equals("approx"),
                "Unexpected Flink coverage");
        new FlinkTiming(HOST, rest, 2, location, out).measure(request);
        Files.move(out.resolve("events.log"), root.resolve("events.log"));
        Report.summarize(root, request);
        var lines = Files.readAllLines(root.resolve("executions.jsonl"));
        require(lines.size() == 18, "Missing Flink executions");
        for (var line : lines) {
            var row = JSON.readTree(line);
            long expected =
                    switch (label(row)) {
                        case "Q70-map-null-base" -> 0;
                        case "Q46-map-base", "Q70-map-empty-base", "Q70-map-empty-exists" -> 2;
                        default -> 1;
                    };
            require(
                    row.required("rows").asLong() == expected,
                    "Unexpected output for " + label(row));
            require(
                    row.required("taskCount").asInt() > 0
                            && Files.exists(root.resolve(row.required("taskEvidence").asText())),
                    "Missing Flink evidence");
        }
        System.out.println("Flink smoke passed");
    }
}

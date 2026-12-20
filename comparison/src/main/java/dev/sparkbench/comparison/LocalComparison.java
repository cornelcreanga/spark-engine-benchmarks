package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;

public final class LocalComparison {
    private static final Set<String> FLAGS =
            Set.of(
                    "--export",
                    "--engine",
                    "--query-ids",
                    "--context",
                    "--namespace",
                    "--repetitions",
                    "--short-repetitions",
                    "--short-query-seconds");
    private static final DateTimeFormatter STAMP =
            DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSSSSS").withZone(ZoneOffset.UTC);

    static ObjectNode policy(Map<String, String> opts) {
        int n = Integer.parseInt(opts.getOrDefault("--repetitions", "2"));
        double threshold = Double.parseDouble(opts.getOrDefault("--short-query-seconds", "5"));
        int max =
                Integer.parseInt(
                        opts.getOrDefault("--short-repetitions", Integer.toString(Math.max(5, n))));
        require(
                n >= 1
                        && n <= 10
                        && max <= 10
                        && Double.isFinite(threshold)
                        && threshold >= 0
                        && (!opts.containsKey("--short-repetitions") || (max > n && threshold > 0)),
                "Invalid sampling parameters");
        return object(
                "minRepetitions",
                n,
                "maxRepetitions",
                threshold > 0 ? max : n,
                "shortQuerySeconds",
                threshold);
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0 || args[0].equals("--help")) {
            System.out.println(
                    "Usage: scripts/benchmarks/local-comparison plan|run --export DIR --engine"
                        + " oss|comet|gluten|quanton|trino\n"
                        + "  [--context PROFILE] [--namespace spark-bench] [--query-ids Q01,Q46]\n"
                        + "  [--repetitions 2] [--short-query-seconds 5] [--short-repetitions 5]");
            return;
        }
        String action = args[0];
        boolean run = action.equals("run");
        require(
                (run || action.equals("plan")) && args.length % 2 == 1,
                "Expected plan or run with named arguments");
        Map<String, String> opts = new HashMap<>();
        for (int i = 1; i < args.length; i += 2)
            require(
                    FLAGS.contains(args[i]) && opts.put(args[i], args[i + 1]) == null,
                    "Unknown or repeated argument " + args[i]);
        String engine = opts.getOrDefault("--engine", ""),
                context = opts.getOrDefault("--context", ""),
                namespace = opts.getOrDefault("--namespace", "spark-bench");
        require(
                Set.of("oss", "comet", "gluten", "trino", "quanton").contains(engine)
                        && opts.containsKey("--export"),
                "Specify --engine and --export");
        require(!run || context.matches("[a-z0-9][a-z0-9.-]*"), "Run requires --context PROFILE");
        require(namespace.matches("[a-z0-9][a-z0-9-]*"), "Invalid namespace");
        Path folder = Path.of(opts.get("--export")).toRealPath(),
                root = folder.getParent(),
                build = Path.of("build").toRealPath();
        require(
                root.startsWith(build) && !root.equals(build),
                "Expected analytics export under build/");
        require(
                "success".equals(read(folder.resolve("status.json")).path("status").asText()),
                "Incomplete calibration");
        JsonNode export = read(folder.resolve("comparison.json"));
        require(
                "skipped".equals(export.path("verification").asText())
                        && export.at("/selection/diagnostics").isArray()
                        && export.at("/selection/diagnostics").isEmpty(),
                "Expected a timing-only export of standard queries");
        List<String> exported = new ArrayList<>();
        export.at("/selection/ids").forEach(n -> exported.add(n.asText()));
        List<String> ids =
                opts.containsKey("--query-ids")
                        ? List.of(opts.get("--query-ids").split(",", -1))
                        : exported;
        require(exported.containsAll(ids), "Expected a subset of exported query IDs");
        boolean trino = engine.equals("trino");
        boolean gluten = engine.equals("gluten");
        if (gluten && run) Gluten.checkPlatform(System.getProperty("os.arch"));
        JsonNode config = read(Path.of("config/engines/trino.json"));
        ObjectNode tables = Workload.inventory(root, export);
        var statements = Workload.load(folder, export, tables, ids, trino);
        var sampling = policy(opts);
        ObjectNode request =
                object(
                        "engine",
                        engine,
                        "contract",
                        Timing.CONTRACT,
                        "tables",
                        tables,
                        "statements",
                        statements,
                        "sampling",
                        sampling,
                        "version",
                        trino ? config.get("version").asText() : Manifests.sparkVersion(engine),
                        "verification",
                        "skipped");
        if (gluten) {
            request.put("glutenVersion", Gluten.VERSION).put("icebergVersion", Gluten.ICEBERG);
        }
        if (trino) {
            request.set("icebergVersion", config.required("icebergVersion"));
            request.set("cacheSettings", JSON.valueToTree(Manifests.TRINO_POLICY));
        }
        String directory = action + "-" + engine + "-" + STAMP.format(Instant.now());
        var manifests =
                new Manifests(
                        "lake-" + UUID.randomUUID().toString().substring(0, 12),
                        namespace,
                        directory);
        ObjectNode manifest = trino ? manifests.trino(config) : manifests.spark(engine);
        JsonNode settings =
                trino
                        ? config.get("server")
                        : manifest.at(
                                engine.equals("quanton")
                                        ? "/spec/sparkApplicationSpec/sparkConf"
                                        : "/spec/sparkConf");
        String image =
                trino
                        ? config.get("image").asText()
                        : engine.equals("quanton")
                                ? "operator-managed"
                                : Manifests.sparkImage(engine);
        Path out =
                Files.createDirectory(
                        root.resolve(directory),
                        PosixFilePermissions.asFileAttribute(
                                PosixFilePermissions.fromString("rwx------")));
        System.out.printf(
                "%s %s | %d query IDs | %d cases | %s%n",
                action, engine, ids.size(), statements.size(), out);
        write(out.resolve("kubernetes.json"), manifest);
        write(
                out.resolve("plan.json"),
                object(
                        "engine",
                        engine,
                        "export",
                        folder.getFileName().toString(),
                        "settings",
                        settings,
                        "image",
                        image,
                        "glutenVersion",
                        request.get("glutenVersion"),
                        "icebergVersion",
                        request.get("icebergVersion"),
                        "deployment",
                        "minikube",
                        "namespace",
                        namespace,
                        "cpus",
                        8,
                        "containerGiB",
                        18,
                        "trinoClient",
                        trino ? object("cpu", "500m", "memory", "1Gi") : null,
                        "contract",
                        Timing.CONTRACT,
                        "consumer",
                        trino ? "explain-analyze" : "internal-rows",
                        "hostPageCache",
                        "uncontrolled",
                        "verification",
                        "skipped",
                        "sampling",
                        sampling,
                        "warmups",
                        0,
                        "sourceFingerprint",
                        export.get("sourceFingerprint"),
                        "tables",
                        tables));
        if (!run) {
            write(out.resolve("request.json"), request);
            return;
        }
        Path status = out.resolve("status.json");
        write(status, object("status", "running", "verification", "skipped"));
        String phase = "staging";
        try {
            Path runtime = Files.createDirectory(out.resolve("runtime"));
            Artifacts.stage(engine, runtime);
            write(runtime.resolve("request.json"), request);
            phase = "minikube";
            Minikube.run(context, namespace, manifest, out);
            phase = "snapshot-check";
            require(
                    Workload.inventory(root, export).equals(tables),
                    "Table metadata changed during measurement");
            phase = "report";
            Report.summarize(out, request);
        } catch (Exception | LinkageError error) {
            try {
                write(status, Report.failedRun(out, phase, error));
            } catch (IOException unavailable) {
                error.addSuppressed(unavailable);
            }
            throw error;
        }
        write(status, object("status", "success", "verification", "skipped"));
    }
}

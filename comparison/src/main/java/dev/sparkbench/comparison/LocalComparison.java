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
                    "--case",
                    "--workers",
                    "--aqe",
                    "--context",
                    "--namespace",
                    "--profile",
                    "--warmups",
                    "--repetitions",
                    "--short-repetitions",
                    "--short-query-seconds");
    private static final DateTimeFormatter STAMP =
            DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSSSSS").withZone(ZoneOffset.UTC);

    static ObjectNode policy(Map<String, String> opts) {
        int warmups = Integer.parseInt(opts.getOrDefault("--warmups", "0"));
        require(warmups == 0 || warmups == 1, "Expected --warmups 0 or 1");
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
                "warmups",
                warmups,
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
                        + " oss|comet|gluten|quanton|trino|flink|lakeserve\n"
                        + "  [--workers 2] (Lakeserve only, 2 to the profile's worker CPU count)\n"
                        + "  [--profile standard|local] [--context MINIKUBE_PROFILE]\n"
                        + "  [--namespace spark-bench] [--query-ids Q01,Q46]\n"
                        + "  [--aqe on|off] (Spark only)\n"
                        + "  [--case LABEL for a single query, e.g. --query-ids Q18 --case 20]\n"
                        + "  [--warmups 0|1] [--repetitions 2] [--short-query-seconds 5]"
                        + " [--short-repetitions 5]");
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
                Set.of("oss", "comet", "gluten", "trino", "quanton", "flink", "lakeserve").contains(engine)
                        && opts.containsKey("--export"),
                "Specify --engine and --export");
        require(!run || context.matches("[a-z0-9][a-z0-9.-]*"), "Run requires --context PROFILE");
        require(namespace.matches("[a-z0-9][a-z0-9-]*"), "Invalid namespace");
        String profile = opts.getOrDefault("--profile", "standard");
        int workerCores =
                switch (profile) {
                    case "standard" -> 7;
                    case "local" -> 5;
                    default ->
                            throw new IllegalArgumentException("Expected --profile standard|local");
                };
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
        boolean flink = engine.equals("flink");
        boolean lakeserve = engine.equals("lakeserve");
        boolean spark = !flink && !trino && !lakeserve;
        require(lakeserve || !opts.containsKey("--workers"), "--workers requires Lakeserve");
        int workers = Integer.parseInt(opts.getOrDefault("--workers", "2"));
        require(workers >= 2 && workers <= workerCores, "Expected 2 to " + workerCores + " workers");
        require(spark || !opts.containsKey("--aqe"), "--aqe requires a Spark engine");
        String aqe = opts.getOrDefault("--aqe", "on");
        require(Set.of("on", "off").contains(aqe), "Expected --aqe on|off");
        if (gluten && run) Gluten.checkPlatform(System.getProperty("os.arch"));
        JsonNode config = read(Path.of("config/engines", lakeserve ? "lakeserve.json" : "trino.json"));
        if (lakeserve) ((ObjectNode) config.required("server"))
                .put("LAKESERVE_EXECUTION__DEFAULT_PARALLELISM", Integer.toString(workerCores));
        ObjectNode tables = Workload.inventory(root, export);
        var statements =
                Workload.load(
                        folder,
                        export,
                        tables,
                        ids,
                        opts.get("--case"),
                        switch (engine) {
                            case "flink" -> Workload.Dialect.FLINK;
                            case "lakeserve" -> Workload.Dialect.LAKESERVE;
                            case "trino" -> Workload.Dialect.TRINO;
                            default -> Workload.Dialect.SPARK;
                        });
        var unsupported = JSON.createArrayNode();
        if (flink) statements = FlinkSql.translate(statements, tables, unsupported);
        if (lakeserve) statements = LakeserveSql.select(statements, unsupported);
        var sampling = policy(opts);
        ObjectNode request =
                object(
                        "engine",
                        engine,
                        "resourceProfile",
                        profile,
                        "cpus",
                        1 + workerCores,
                        "contract",
                        Timing.CONTRACT,
                        "tables",
                        tables,
                        "statements",
                        statements,
                        "sampling",
                        sampling,
                        "version",
                        flink
                                ? FlinkSql.VERSION
                                : trino || lakeserve
                                        ? config.get("version").asText()
                                        : Manifests.sparkVersion(engine),
                        "verification",
                        "skipped");
        if (spark) request.put("aqe", aqe.equals("on"));
        if (lakeserve) {
            request.put("workers", workers).set("unsupported", unsupported);
            request.set("settings", config.required("server"));
        }
        if (flink) {
            request.put("icebergVersion", FlinkSql.ICEBERG)
                    .put("icebergConnector", FlinkSql.CONNECTOR)
                    .set("unsupported", unsupported);
        }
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
                        directory,
                        workerCores);
        ObjectNode manifest = switch (engine) {
            case "flink" -> manifests.flink();
            case "trino" -> manifests.trino(config);
            case "lakeserve" -> new LakeserveCluster(manifests, config, workers).manifest();
            default -> manifests.spark(engine, aqe.equals("on"));
        };
        JsonNode settings = switch (engine) {
            case "flink" -> manifests.flinkConfig();
            case "trino", "lakeserve" -> config.required("server");
            case "quanton" -> manifest.at("/spec/sparkApplicationSpec/sparkConf");
            default -> manifest.at("/spec/sparkConf");
        };
        String image = switch (engine) {
            case "flink" -> Manifests.IMAGE;
            case "trino", "lakeserve" -> config.required("image").asText();
            case "quanton" -> "operator-managed";
            default -> Manifests.sparkImage(engine);
        };
        Path out =
                Files.createDirectory(
                        root.resolve(directory),
                        PosixFilePermissions.asFileAttribute(
                                PosixFilePermissions.fromString("rwx------")));
        System.out.printf(
                "%s %s | %d query IDs | %d cases | %s%n",
                action, engine, ids.size(), statements.size(), out);
        write(out.resolve("kubernetes.json"), manifest);
        ObjectNode plan =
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
                        "resourceProfile",
                        profile,
                        "workerCores",
                        workerCores,
                        "cpus",
                        request.get("cpus"),
                        "containerGiB",
                        18,
                        "trinoClient",
                        trino ? object("cpu", "500m", "memory", "1Gi") : null,
                        "contract",
                        Timing.CONTRACT,
                        "consumer",
                        flink ? "flink-row-drain" : trino || lakeserve ? "explain-analyze" : "internal-rows",
                        "hostPageCache",
                        "uncontrolled",
                        "verification",
                        "skipped",
                        "sampling",
                        sampling,
                        "warmups",
                        sampling.get("warmups"),
                        "sourceFingerprint",
                        export.get("sourceFingerprint"),
                        "tables",
                        tables);
        if (flink || lakeserve) {
            plan.set("unsupported", unsupported);
            plan.set("version", request.required("version"));
            if (flink) plan.put("icebergConnector", FlinkSql.CONNECTOR);
            if (lakeserve) plan.put("workers", workers);
            if (!unsupported.isEmpty())
                System.out.println(
                        unsupported.size() + " excluded cases with reasons in plan.json");
            plan.set(engine + "Client", object("cpu", "500m", "memory", "1Gi"));
        }
        write(out.resolve("plan.json"), plan);
        if (!run || statements.isEmpty()) {
            write(out.resolve("request.json"), request);
            require(!run, "No supported " + engine + " cases. See plan.json for exclusions");
            return;
        }
        Path status = out.resolve("status.json");
        write(status, object("status", "running", "verification", "skipped"));
        String phase = "staging";
        try {
            Path runtime = Files.createDirectory(out.resolve("runtime"));
            Artifacts.stage(engine, runtime);
            if (flink) write(runtime.resolve("config.yaml"), manifests.flinkConfig());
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

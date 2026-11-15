package dev.sparkbench.emr.runner;

import dev.sparkbench.core.*;

import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;
import java.util.stream.*;

/** EMR-on-EC2 counterpart of the Kubernetes runner's Suite: one EMR step per Spark job. */
final class EmrSuite {
    static final Path JOBS_JAR = Path.of("emr/jobs/build/libs/spark-bench-emr-jobs.jar");
    static final Set<String> FAILED = Set.of("FAILED", "CANCELLED", "INTERRUPTED");

    boolean safeToRestore = true;
    final Config base;
    final Aws aws;
    final String cluster;
    final String runPrefix;
    final Path output;
    private final Map<String, String> uploaded = new HashMap<>();

    EmrSuite(Config c) throws Exception {
        base = c;
        aws = new Aws(c);
        cluster = c.get("emr.clusterId");
        String id =
                Instant.now().toString().replace(":", "-")
                        + "-"
                        + UUID.randomUUID().toString().substring(0, 8);
        output = Path.of(c.get("results.directory"), id);
        runPrefix = s3Prefix(c) + "/runs/" + id;
        Files.createDirectories(output);
    }

    static String s3Prefix(Config c) {
        String prefix = c.get("emr.s3Prefix").replaceAll("/+$", "");
        if (!prefix.startsWith("s3://")) {
            throw new IllegalArgumentException("emr.s3Prefix must be an s3:// URI");
        }
        return prefix;
    }

    /**
     * Records the cluster and refuses setups that would put EMR's Iceberg on the classpath, or
     * run an x86-only native engine on Graviton instances.
     */
    void preflight(List<Config> engines) throws Exception {
        Files.writeString(
                output.resolve("cluster.json"),
                aws.run("emr", "describe-cluster", "--cluster-id", cluster, "--output", "json"));
        String state =
                aws.text(
                        "emr",
                        "describe-cluster",
                        "--cluster-id",
                        cluster,
                        "--query",
                        "Cluster.Status.State",
                        "--output",
                        "text");
        if (!Set.of("WAITING", "RUNNING").contains(state)) {
            throw new IllegalStateException("Cluster " + cluster + " is " + state);
        }
        String iceberg =
                aws.text(
                        "emr",
                        "describe-cluster",
                        "--cluster-id",
                        cluster,
                        "--query",
                        "Cluster.Configurations[?Classification=='iceberg-defaults']"
                                + ".Properties.\"iceberg.enabled\"",
                        "--output",
                        "text");
        if (iceberg.toLowerCase(Locale.ROOT).contains("true")) {
            throw new IllegalStateException(
                    "Cluster enables EMR's bundled Iceberg (iceberg-defaults); engine jars would"
                            + " conflict with it");
        }
        for (Config engine : engines) {
            if (!engine.flag("emr.requireX86")) {
                continue;
            }
            String types =
                    aws.text(
                            "emr",
                            "list-instances",
                            "--cluster-id",
                            cluster,
                            "--instance-states",
                            "RUNNING",
                            "--query",
                            "Instances[].InstanceType",
                            "--output",
                            "text");
            for (String type : types.trim().split("\\s+")) {
                if (graviton(type)) {
                    throw new IllegalStateException(
                            engine.get("engine.name")
                                    + " ships linux/amd64 native libraries; cluster runs Graviton "
                                    + type);
                }
            }
        }
    }

    /** Graviton families carry a "g" attribute after the generation digit: m7g, r6gd, c7gn. */
    static boolean graviton(String instanceType) {
        return instanceType.matches("[a-z]+[0-9]+[a-z-]*g[a-z-]*\\..+");
    }

    /** Uploads a local file once per suite under a content-addressed key; s3:// URIs pass through. */
    String upload(String source) throws Exception {
        if (source.startsWith("s3://")) {
            return source;
        }
        String known = uploaded.get(source);
        if (known != null) {
            return known;
        }
        Path file = Path.of(source);
        if (!Files.isRegularFile(file)) {
            throw new IllegalArgumentException("Missing file: " + file);
        }
        MessageDigest sha = MessageDigest.getInstance("SHA-256");
        String digest = HexFormat.of().formatHex(sha.digest(Files.readAllBytes(file)));
        String uri =
                s3Prefix(base)
                        + "/jars/"
                        + digest.substring(0, 16)
                        + "/"
                        + file.getFileName();
        aws.run("s3", "cp", "--only-show-errors", file.toString(), uri);
        uploaded.put(source, uri);
        return uri;
    }

    /** Engine jars: every jar in emr.jarsDir, then emr.jars entries (local paths or s3:// URIs). */
    static List<String> engineJars(Config c) throws Exception {
        List<String> jars = new ArrayList<>();
        if (c.all().containsKey("emr.jarsDir")) {
            Path dir = Path.of(c.get("emr.jarsDir"));
            if (!Files.isDirectory(dir)) {
                throw new IllegalArgumentException(
                        "Missing emr.jarsDir "
                                + dir
                                + c.get("emr.jarsHint", "; run ./gradlew :emr-jobs:engineJars"));
            }
            try (Stream<Path> files = Files.list(dir)) {
                files.filter(p -> p.toString().endsWith(".jar"))
                        .sorted()
                        .forEach(p -> jars.add(p.toString()));
            }
        }
        for (String jar : c.get("emr.jars", "").split(",")) {
            if (!jar.isBlank()) {
                jars.add(jar.trim());
            }
        }
        Set<String> names = new HashSet<>();
        for (String jar : jars) {
            if (!names.add(Steps.basename(jar))) {
                throw new IllegalArgumentException("Duplicate engine jar name: " + jar);
            }
        }
        if (jars.isEmpty()) {
            throw new IllegalArgumentException(
                    c.get("engine.name") + " lists no engine jars (Iceberg runtime required)");
        }
        return jars;
    }

    private String state(String step) throws Exception {
        // A failed poll (throttling, expired credentials or signatures after a laptop sleep) must
        // not cancel a step that may have run for hours: retry for up to about ten minutes.
        for (int attempt = 1; ; attempt++) {
            try {
                return aws.text(
                        "emr",
                        "describe-step",
                        "--cluster-id",
                        cluster,
                        "--step-id",
                        step,
                        "--query",
                        "Step.Status.State",
                        "--output",
                        "text");
            } catch (java.io.IOException e) {
                if (attempt == 20) throw e;
                System.out.println("Step status poll failed (attempt " + attempt + "), retrying: "
                        + e.getMessage().lines().reduce((a, b) -> b).orElse(""));
                Thread.sleep(30_000);
            }
        }
    }

    Path job(Config c, String action, String label) throws Exception {
        String name = "sb-" + label + "-" + UUID.randomUUID().toString().substring(0, 8);
        Path dir = output.resolve(name);
        Files.createDirectories(dir);
        Path properties = dir.resolve("job.properties");
        c.store(properties);
        String remote = runPrefix + "/" + name;
        aws.run("s3", "cp", "--only-show-errors", properties.toString(), remote + "/job.properties");
        List<String> jars = new ArrayList<>();
        for (String jar : engineJars(c)) {
            jars.add(upload(jar));
        }
        String script = Steps.script(c, name, upload(JOBS_JAR.toString()), jars, remote, action);
        Files.writeString(dir.resolve("step.sh"), script);
        Path stepFile = dir.resolve("step.json");
        Files.writeString(stepFile, Json.encode(Steps.step(name, script)) + "\n");
        safeToRestore = false;
        String step =
                aws.text(
                        "emr",
                        "add-steps",
                        "--cluster-id",
                        cluster,
                        "--steps",
                        "file://" + stepFile.toAbsolutePath(),
                        "--query",
                        "StepIds[0]",
                        "--output",
                        "text");
        Files.writeString(dir.resolve("step-id.txt"), step + "\n");
        System.out.println("Submitted " + name + " as step " + step);
        Exception failure = null;
        try {
            long deadline = System.nanoTime() + c.number("spark.timeoutSeconds") * 1_000_000_000L;
            long poll = c.number("emr.stepPollSeconds") * 1000L;
            while (true) {
                String state = state(step);
                if (state.equals("COMPLETED")) {
                    safeToRestore = true;
                    break;
                }
                if (FAILED.contains(state)) {
                    // Client deploy mode: a terminal step means the driver process has exited.
                    safeToRestore = true;
                    throw new IllegalStateException(name + " (step " + step + ") ended " + state);
                }
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException(name + " exceeded timeout");
                }
                Thread.sleep(poll);
            }
        } catch (Exception e) {
            failure = e;
        } finally {
            try {
                Files.writeString(
                        dir.resolve("status.json"),
                        aws.run(
                                "emr",
                                "describe-step",
                                "--cluster-id",
                                cluster,
                                "--step-id",
                                step,
                                "--output",
                                "json"));
            } catch (Exception e) {
                Files.writeString(dir.resolve("status-error.txt"), e.toString());
            }
            try {
                Path log = dir.resolve("driver.log");
                aws.run("s3", "cp", "--only-show-errors", remote + "/driver-stdout.log", log.toString());
                String logs = Files.readString(log);
                String result =
                        logs.lines()
                                .filter(l -> l.startsWith("BENCH_RESULT "))
                                .map(l -> l.substring(13))
                                .reduce("", (a, b) -> a + b + "\n");
                Files.writeString(dir.resolve("results.jsonl"), result);
                String validation =
                        logs.lines()
                                .filter(line -> line.startsWith("BENCH_VALIDATION "))
                                .map(line -> line.substring("BENCH_VALIDATION ".length()))
                                .collect(Collectors.joining("\n"));
                if (!validation.isBlank()) {
                    Files.writeString(dir.resolve("validation.jsonl"), validation + "\n");
                }
                if (action.equals("validate") && validation.isBlank() && failure == null) {
                    failure =
                            new IllegalStateException("Completed job emitted no validation result");
                }
                if (action.equals("compact") && result.isBlank() && failure == null) {
                    failure =
                            new IllegalStateException("Completed job emitted no benchmark result");
                }
            } catch (Exception e) {
                Files.writeString(dir.resolve("logs-error.txt"), e.toString());
                if (failure == null) {
                    failure = e;
                }
            }
        }
        if (action.equals("compact")
                && (!Files.exists(dir.resolve("results.jsonl"))
                        || Files.readString(dir.resolve("results.jsonl")).isBlank())) {
            String error = failure == null ? "Missing driver result" : failure.toString();
            Files.writeString(
                    dir.resolve("runner-failure.json"),
                    Json.encode(
                                    map(
                                            "engine", c.get("engine.name"),
                                            "status", "failed",
                                            "error", error))
                            + "\n");
            Files.writeString(
                    dir.resolve("results.jsonl"),
                    Json.encode(
                                    map(
                                            "engine", c.get("engine.name"),
                                            "image", c.get("engine.image"),
                                            "status", "failed",
                                            "driverReport", false,
                                            "error", error,
                                            "baselineRestored", null))
                            + "\n");
        }
        if (failure != null) {
            if (!safeToRestore) {
                try {
                    aws.run(
                            "emr",
                            "cancel-steps",
                            "--cluster-id",
                            cluster,
                            "--step-ids",
                            step,
                            "--step-cancellation-option",
                            "SEND_INTERRUPT");
                    long deadline = System.nanoTime() + 600_000_000_000L;
                    while (!FAILED.contains(state(step)) && System.nanoTime() < deadline) {
                        Thread.sleep(10_000);
                    }
                    safeToRestore = FAILED.contains(state(step));
                } catch (Exception stop) {
                    failure.addSuppressed(stop);
                }
            }
            throw failure;
        }
        System.out.println("Completed " + name + "; artifacts: " + dir);
        return dir;
    }

    void run(List<Config> engines, Config control) throws Exception {
        for (Config engine : engines) {
            for (int repetition = 1;
                    repetition <= base.integer("benchmark.repetitions");
                    repetition++) {
                job(control, "reset", "prepare");
                Exception failure = null;
                Path benchmarkDirectory = null;
                boolean validationEnabled = base.validationEnabled();
                boolean validatorsPassed = false;
                boolean ossSparkPassed = false;
                boolean baselineRestored = false;
                try {
                    String label = engine.get("engine.name") + "-r" + repetition;
                    benchmarkDirectory =
                            job(
                                    engine.with("benchmark.deferRestore", "true")
                                            .with(
                                                    "validation.enabled",
                                                    Boolean.toString(validationEnabled)),
                                    "compact",
                                    label);
                    if (validationEnabled) {
                        job(control, "validate", label + "-oss-validation");
                        ossSparkPassed = true;
                        validatorsPassed = true;
                    } else {
                        System.out.println("Validation skipped by configuration for " + label);
                    }
                } catch (Exception e) {
                    failure = e;
                } finally {
                    try {
                        if (!safeToRestore) {
                            throw new IllegalStateException(
                                    "Cannot verify the engine step stopped; refusing concurrent"
                                            + " snapshot restoration. Cancel the step and run"
                                            + " reset.");
                        }
                        job(control, "reset", "restore");
                        baselineRestored = true;
                    } catch (Exception e) {
                        if (failure == null) {
                            failure = e;
                        } else {
                            failure.addSuppressed(e);
                        }
                    }
                    if (benchmarkDirectory != null) {
                        Files.writeString(
                                benchmarkDirectory.resolve("verification.json"),
                                Json.encode(
                                                map(
                                                        "status",
                                                        failure == null ? "success" : "failed",
                                                        "validationEnabled",
                                                        validationEnabled,
                                                        "validationStatus",
                                                        validationEnabled
                                                                ? (validatorsPassed
                                                                        ? "passed"
                                                                        : "failed")
                                                                : "skipped",
                                                        "validatorsPassed",
                                                        validationEnabled ? validatorsPassed : null,
                                                        "ossSparkValidation",
                                                        validationEnabled ? ossSparkPassed : null,
                                                        "trinoValidation",
                                                        null,
                                                        "trinoValidationEnabled",
                                                        false,
                                                        "baselineRestored",
                                                        baselineRestored,
                                                        "error",
                                                        failure == null
                                                                ? null
                                                                : failure.toString()))
                                        + "\n");
                    }
                }
                if (failure != null) {
                    throw failure;
                }
            }
        }
    }

    static Map<String, Object> map(Object... pairs) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            m.put(pairs[i].toString(), pairs[i + 1]);
        }
        return m;
    }
}

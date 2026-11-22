package dev.sparkbench.emr.runner;

import dev.sparkbench.core.*;

import java.nio.channels.*;
import java.nio.file.*;
import java.util.*;

public final class Main {
    static final String CONTROL = "config/engines/emr/oss.properties";

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            throw new IllegalArgumentException(
                    "Usage: plan|prepare|generate|run|reset|validate CONFIG [ENGINE ...]"
                        + " [--workload FILE] [--resources DIR] [--overrides FILE] [--strategy"
                        + " sort|binpack]");
        }
        RunProfiles selection = RunProfiles.parse(args);
        Config base = selection.site();
        base.validate();
        Config control = base.forEngine(Config.load(Path.of(CONTROL)));
        control.validate();
        List<Config> engines = new ArrayList<>();
        for (Path profile : selection.engines()) {
            Config c = base.forEngine(Config.load(profile));
            c.validate();
            engines.add(c);
        }
        if (engines.isEmpty()) {
            engines.add(control);
        }
        for (Config c : engines) {
            Steps.sparkConf(c);
            EmrSuite.engineJars(c);
        }
        EmrSuite.s3Prefix(base);
        if (args[0].equals("plan")) {
            Path dir = Path.of("build/emr-plan");
            Files.createDirectories(dir);
            String prefix = EmrSuite.s3Prefix(base);
            for (Config c : engines) {
                List<String> jars = new ArrayList<>();
                for (String jar : EmrSuite.engineJars(c)) {
                    jars.add(
                            jar.startsWith("s3://")
                                    ? jar
                                    : prefix + "/jars/<sha256>/" + Path.of(jar).getFileName());
                }
                String name = "sb-plan-" + c.get("engine.name");
                Files.writeString(
                        dir.resolve(c.get("engine.name") + ".sh"),
                        Steps.script(
                                c,
                                name,
                                prefix + "/jars/<sha256>/" + EmrSuite.JOBS_JAR.getFileName(),
                                jars,
                                prefix + "/runs/<run>/" + name,
                                "compact"));
            }
            System.out.println("Configuration valid. EMR step scripts: " + dir);
            return;
        }
        if (!Files.isRegularFile(EmrSuite.JOBS_JAR)) {
            throw new IllegalStateException(
                    "Missing " + EmrSuite.JOBS_JAR + "; run ./gradlew :emr-jobs:jar");
        }
        Files.createDirectories(Path.of("build/locks"));
        Path lockPath =
                Path.of(
                        "build/locks",
                        "emr-" + base.get("emr.clusterId") + "-" + base.shortTable() + ".lock");
        try (FileChannel channel =
                        FileChannel.open(
                                lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                FileLock lock = channel.tryLock()) {
            if (lock == null) {
                throw new IllegalStateException("Another local runner is using this table");
            }
            EmrSuite suite = new EmrSuite(base);
            suite.preflight(args[0].equals("run") ? engines : List.of(control));
            switch (args[0]) {
                case "prepare" -> suite.job(control, "prepare", "prepare-input");
                case "generate" -> suite.job(control, "generate", "generate");
                case "reset" -> suite.job(control, "reset", "reset");
                case "validate" -> suite.job(control, "validate", "validate");
                case "run" -> suite.run(engines, control);
                default -> throw new IllegalArgumentException("Unknown command: " + args[0]);
            }
        }
    }
}

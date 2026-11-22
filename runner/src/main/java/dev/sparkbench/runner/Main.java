package dev.sparkbench.runner;

import dev.sparkbench.core.*;

import java.nio.channels.*;
import java.nio.file.*;
import java.util.*;

public final class Main {
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            throw new IllegalArgumentException(
                    "Usage: plan|provision|image|prepare|generate|run|reset|validate|validate-trino"
                        + " CONFIG [ENGINE ...] [--workload FILE] [--resources DIR] [--overrides"
                        + " FILE] [--strategy sort|binpack]");
        }
        RunProfiles selection = RunProfiles.parse(args);
        Config base = selection.site();
        base.validate();
        Config control =
                base.forEngine(
                        Config.load(
                                Path.of(
                                        base.get(
                                                "benchmark.controlEngineConfig",
                                                "config/engines/oss.properties"))));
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
        if (args[0].equals("plan")) {
            Path dir = Path.of("build/plan");
            Files.createDirectories(dir);
            Infrastructure.render(base);
            for (Config c : engines) {
                Manifests.write(
                        dir.resolve(c.get("engine.name") + ".json"),
                        Manifests.spark(c, "sb-plan-" + c.get("engine.name"), "compact"));
            }
            System.out.println(
                    "Configuration valid. SparkApplications: "
                            + dir
                            + "; infrastructure: build/infrastructure/cluster.json");
            return;
        }
        if (args[0].equals("image")) {
            for (Config c : engines) {
                Images.build(c);
            }
            return;
        }
        Files.createDirectories(Path.of("build/locks"));
        Path lockPath =
                Path.of(
                        "build/locks",
                        base.get("k8s.context").replaceAll("[^A-Za-z0-9-]", "_")
                                + "-"
                                + base.get("k8s.namespace")
                                + "-"
                                + base.shortTable()
                                + ".lock");
        try (FileChannel channel =
                        FileChannel.open(
                                lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                FileLock lock = channel.tryLock()) {
            if (lock == null) {
                throw new IllegalStateException("Another local runner is using this table");
            }
            Suite suite = new Suite(base);
            switch (args[0]) {
                case "provision" -> Infrastructure.provision(base, suite);
                case "prepare" -> {
                    suite.packages(control);
                    suite.job(control, "prepare", "prepare-input");
                }
                case "generate" -> {
                    suite.packages(control);
                    suite.job(control, "generate", "generate");
                }
                case "reset" -> suite.job(control, "reset", "reset");
                case "validate-trino" -> TrinoValidation.run(base, suite, "manual");
                case "validate" -> suite.job(control, "validate", "validate");
                case "run" -> suite.run(engines, control);
                default -> throw new IllegalArgumentException("Unknown command: " + args[0]);
            }
        }
    }
}

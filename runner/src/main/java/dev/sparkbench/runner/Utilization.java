package dev.sparkbench.runner;

import dev.sparkbench.core.Config;

import java.nio.file.*;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Host-side metrics sampling, independent of data verification and the measured procedure. */
final class Utilization implements AutoCloseable {
    private final Process process;
    private final Path directory;

    private Utilization(Process process, Path directory) {
        this.process = process;
        this.directory = directory;
    }

    static Utilization start(Config config, Path jobDirectory, String application) {
        if (!config.flag("monitoring.enabled")) return new Utilization(null, null);
        Path directory = jobDirectory.resolve("utilization");
        try {
            double interval = Double.parseDouble(config.get("monitoring.intervalSeconds", "15"));
            if (!Double.isFinite(interval) || interval < 1)
                throw new IllegalArgumentException("monitoring.intervalSeconds must be at least 1");
            Files.createDirectories(directory);
            Process process =
                    new ProcessBuilder(
                                    List.of(
                                            config.get("monitoring.python", "python3"),
                                            "scripts/monitoring/monitor-utilization.py",
                                            "--context",
                                            config.get("k8s.context"),
                                            "--namespace",
                                            config.get("k8s.namespace"),
                                            "--application",
                                            application,
                                            "--interval",
                                            Double.toString(interval),
                                            "--detailed",
                                            Boolean.toString(
                                                    config.flag("monitoring.detailed.enabled")),
                                            "--executor-sampling",
                                            Boolean.toString(
                                                    config.flag(
                                                            "monitoring.executorSampling.enabled")),
                                            "--sampling-wall-seconds",
                                            config.get(
                                                    "monitoring.executorSampling.wallSeconds",
                                                    "60"),
                                            "--sampling-wall-period",
                                            config.get(
                                                    "monitoring.executorSampling.wallPeriodSeconds",
                                                    "120"),
                                            "--sampling-wall-windows",
                                            config.get(
                                                    "monitoring.executorSampling.maxWindowsPerNode",
                                                    "4"),
                                            "--output",
                                            directory.toString()))
                            .redirectErrorStream(true)
                            .redirectOutput(directory.resolve("collector.log").toFile())
                            .start();
            return new Utilization(process, directory);
        } catch (Exception exception) {
            System.out.println("Utilization monitoring could not start: " + exception);
            try {
                Files.createDirectories(directory);
                Files.writeString(directory.resolve("startup-error.txt"), exception.toString());
            } catch (Exception ignored) {
            }
            return new Utilization(null, directory);
        }
    }

    @Override
    public void close() {
        if (process == null) return;
        try {
            if (process.isAlive()) {
                process.destroy(); // SIGTERM requests a final summary and interrupts the sleep.
                if (!process.waitFor(20, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                    process.waitFor(5, TimeUnit.SECONDS);
                    Files.writeString(
                            directory.resolve("shutdown-error.txt"),
                            "Collector exceeded shutdown timeout; final sample may be incomplete.");
                }
            }
            if (!Files.exists(directory.resolve("summary.json")) || process.exitValue() != 0) {
                System.out.println("Utilization collector needs review: " + directory);
            }
        } catch (Exception exception) {
            process.destroyForcibly();
            System.out.println("Utilization collector could not stop cleanly: " + exception);
            if (exception instanceof InterruptedException) Thread.currentThread().interrupt();
        }
    }
}

package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.regex.Pattern;

/** Sample only node and pod CPU/working sets in the dedicated comparison namespace. */
final class Utilization implements AutoCloseable {
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final Path directory;
    private final Minikube cluster;
    private final String namespace;
    private final String run;
    private final Instant started = Instant.now();
    private final Map<String, ObjectNode> groups = new TreeMap<>();
    private final Set<String> seen = new HashSet<>();
    private int errors;
    private static final Pattern QUANTITY = Pattern.compile("([0-9]+(?:\\.[0-9]+)?)([A-Za-z]*)");

    Utilization(Minikube cluster, String namespace, String run, Path out) throws IOException {
        this.cluster = cluster;
        this.namespace = namespace;
        this.run = run;
        directory = Files.createDirectory(out.resolve("utilization"));
        Files.writeString(
                directory.resolve("utilization.csv"),
                "observedAt,metricTimestamp,window,fresh,kind,node,namespace,pod,role,container,cpuCores,memoryWorkingSetBytes\n");
        timer.scheduleAtFixedRate(this::sample, 0, 15, TimeUnit.SECONDS);
    }

    static double quantity(String text) {
        var m = QUANTITY.matcher(text);
        require(m.matches(), "Invalid usage");
        return Double.parseDouble(m.group(1))
                * switch (m.group(2)) {
                    case "" -> 1;
                    case "n" -> 1e-9;
                    case "u" -> 1e-6;
                    case "m" -> 1e-3;
                    case "Ki" -> 1024;
                    case "Mi" -> 1048576;
                    case "Gi" -> 1073741824;
                    case "k" -> 1e3;
                    case "M" -> 1e6;
                    case "G" -> 1e9;
                    default -> throw new IllegalArgumentException("Invalid unit");
                };
    }

    private void sample() {
        for (boolean node : List.of(true, false)) {
            try {
                String endpoint =
                        "/apis/metrics.k8s.io/v1beta1/"
                                + (node ? "nodes" : "namespaces/" + namespace + "/pods");
                JsonNode values = JSON.readTree(cluster.kubectl(null, "get", "--raw", endpoint));
                for (JsonNode item : values.required("items")) {
                    if (!belongsToRun(item, node, run, started)) continue;
                    if (node) record(item, item);
                    else
                        for (JsonNode container : item.required("containers"))
                            record(item, container);
                }
            } catch (Exception failure) {
                errors++;
            }
        }
        try {
            boolean missing = groups.values().stream().noneMatch(r -> r.has("container"));
            write(
                    directory.resolve("summary.json"),
                    object(
                            "status",
                            groups.isEmpty()
                                    ? "unavailable"
                                    : errors > 0 || missing ? "partial" : "ok",
                            "errorCount",
                            errors,
                            "applicationContainerMetricsMissing",
                            missing,
                            "resources",
                            groups.values()));
        } catch (IOException e) {
            errors++;
        }
    }

    static boolean belongsToRun(JsonNode item, boolean node, String run, Instant started) {
        if (!node && !run.equals(item.at("/metadata/labels/benchmark-run").asText())) return false;
        // Metrics Server can keep deleted pods and windows spanning an engine transition.
        Duration window = Duration.parse("PT" + item.required("window").asText());
        return !window.isNegative()
                && !Instant.parse(item.required("timestamp").asText())
                        .minus(window)
                        .isBefore(started);
    }

    private void record(JsonNode item, JsonNode container) throws IOException {
        boolean node = item == container;
        String id = item.at("/metadata/name").asText(), name = container.path("name").asText();
        String kind = node ? "node" : "container";
        String timestamp = item.required("timestamp").asText();
        var labels = item.at("/metadata/labels");
        String role =
                node
                        ? ""
                        : labels.path("spark-role")
                                .asText(labels.path("benchmark-role").asText("other"));
        String machine = node ? id : cluster.node();
        Instant now = Instant.now();
        long age = Duration.between(Instant.parse(timestamp), now).toSeconds();
        boolean fresh = age >= -5 && age <= 60;
        double cpu = quantity(container.at("/usage/cpu").asText()),
                memory = quantity(container.at("/usage/memory").asText());
        ObjectNode identity = object("kind", kind, "node", machine);
        if (!node)
            identity.put("namespace", namespace)
                    .put("pod", id)
                    .put("role", role)
                    .put("container", name);
        String window = item.path("window").asText();
        String csv =
                String.join(
                        ",",
                        now.toString(),
                        timestamp,
                        window,
                        Boolean.toString(fresh),
                        kind,
                        machine,
                        node ? "" : namespace,
                        node ? "" : id,
                        role,
                        name,
                        Double.toString(cpu),
                        Double.toString(memory));
        Files.writeString(
                directory.resolve("utilization.csv"), csv + "\n", StandardOpenOption.APPEND);
        Files.writeString(
                directory.resolve("samples.jsonl"),
                identity.deepCopy()
                                .put("observedAt", now.toString())
                                .put("metricTimestamp", timestamp)
                                .put("window", window)
                                .put("fresh", fresh)
                                .put("cpuCores", cpu)
                                .put("memoryWorkingSetBytes", memory)
                        + "\n",
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND);
        String key = id + "/" + name;
        if (!fresh || !seen.add(key + "/" + timestamp)) return;
        ObjectNode summary =
                groups.computeIfAbsent(key, k -> identity.put("firstMetricTimestamp", timestamp));
        int n = summary.path("uniqueSamples").asInt();
        summary.put("lastMetricTimestamp", timestamp)
                .put("uniqueSamples", n + 1)
                .put(
                        "averageCpuCores",
                        (summary.path("averageCpuCores").asDouble() * n + cpu) / (n + 1))
                .put("maxCpuCores", Math.max(summary.path("maxCpuCores").asDouble(), cpu))
                .put(
                        "maxMemoryWorkingSetBytes",
                        Math.max(summary.path("maxMemoryWorkingSetBytes").asDouble(), memory));
    }

    public void close() {
        timer.shutdown();
        try {
            if (!timer.awaitTermination(25, TimeUnit.SECONDS)) timer.shutdownNow();
        } catch (InterruptedException e) {
            timer.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}

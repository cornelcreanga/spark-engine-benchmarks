package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

/** Own only the resources created successfully in this invocation. */
final class Minikube implements AutoCloseable {
    private static final String SPARK = "sparkapplications.sparkoperator.k8s.io";
    private static final String QUANTON =
            "quantonsparkapplications.quantonsparkoperator.onehouse.ai";
    private final List<String> base;
    private final String node;
    private final Command command;
    private final Deque<JsonNode> owned = new ArrayDeque<>();
    private final ObjectNode progress = object();
    private String driver;

    interface Command {
        String run(List<String> args, String stdin) throws IOException, InterruptedException;
    }

    private static String invoke(List<String> args, String stdin)
            throws IOException, InterruptedException {
        Process process =
                new ProcessBuilder(args).redirectError(ProcessBuilder.Redirect.DISCARD).start();
        try {
            try (var stream = process.getOutputStream()) {
                if (stdin != null) stream.write(stdin.getBytes(StandardCharsets.UTF_8));
            }
            String text =
                    new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            int status = process.waitFor();
            if (status != 0) throw new IOException(args.get(0) + " failed (exit " + status + ")");
            return text;
        } finally {
            process.destroy();
        }
    }

    Minikube(String context, String namespace, Path root, Command command) throws Exception {
        this.command = command;
        this.node = context;
        base = List.of("kubectl", "--context", context, "-n", namespace, "--request-timeout=30s");
        boolean valid = false;
        for (JsonNode profile :
                JSON.readTree(
                                command.run(
                                        List.of("minikube", "profile", "list", "-o", "json"), null))
                        .path("valid")) {
            if (context.equals(profile.path("Name").asText())
                    && Set.of("OK", "Running").contains(profile.path("Status").asText())
                    && profile.at("/Config/Nodes").size() == 1
                    && "docker".equals(profile.at("/Config/Driver").asText())) valid = true;
        }
        require(valid, "Expected a running single-node Docker Minikube profile");
        JsonNode nodes = get("nodes").required("items");
        require(
                nodes.size() == 1
                        && context.equals(nodes.at("/0/metadata/name").asText())
                        && nodes.at("/0/metadata/labels").has("minikube.k8s.io/name"),
                "Wrong Minikube context");
        boolean ready = false, mounted = false;
        for (JsonNode condition : nodes.at("/0/status/conditions"))
            if (condition.path("type").asText().equals("Ready")
                    && condition.path("status").asText().equals("True")) ready = true;
        require(ready, "Minikube node unavailable");
        for (JsonNode mount :
                JSON.readTree(
                        command.run(
                                List.of(
                                        "docker",
                                        "inspect",
                                        "--format",
                                        "{{json .Mounts}}",
                                        context),
                                null))) {
            if (mount.path("Destination").asText().equals(Manifests.MOUNT)
                    && mount.path("Type").asText().equals("bind")
                    && mount.path("RW").asBoolean()
                    && matchesInput(
                            Path.of(mount.required("Source").asText()),
                            root,
                            "Mac OS X".equals(System.getProperty("os.name"))))
                mounted = true;
        }
        require(mounted, "Minikube input mount does not match the export");
    }

    static boolean matchesInput(Path source, Path root, boolean macOS) throws IOException {
        // Docker Desktop reports the original host path, even after a checkout rename.
        // Resolve aliases on the Mac before comparing against the canonical export root.
        Path prefix = Path.of("/host_mnt");
        if (macOS && source.startsWith(prefix)) {
            Path host = Path.of("/").resolve(prefix.relativize(source));
            return host.equals(root) || (Files.exists(host) && host.toRealPath().equals(root));
        }
        return source.toRealPath().equals(root);
    }

    String node() {
        return node;
    }

    String kubectl(String stdin, String... args) throws IOException, InterruptedException {
        List<String> all = new ArrayList<>(base);
        all.addAll(List.of(args));
        return command.run(all, stdin);
    }

    private JsonNode get(String... args) throws Exception {
        List<String> parts = new ArrayList<>(List.of("get"));
        parts.addAll(List.of(args));
        parts.addAll(List.of("-o", "json"));
        String text = kubectl(null, parts.toArray(String[]::new));
        return text.isBlank() ? object() : JSON.readTree(text);
    }

    private synchronized void create(JsonNode item) throws Exception {
        JsonNode submitted = "Secret".equals(item.path("kind").asText())
                ? LakeserveCluster.credentials(item) : item;
        kubectl(submitted.toString(), "create", "-f", "-");
        owned.push(item);
    }

    public synchronized void close() throws IOException {
        IOException failure = null;
        while (!owned.isEmpty()) {
            JsonNode item = owned.pop();
            String kind =
                    switch (item.get("kind").asText()) {
                        case "SparkApplication" -> SPARK;
                        case "QuantonSparkApplication" -> QUANTON;
                        default -> item.get("kind").asText().toLowerCase(Locale.ROOT);
                    };
            String name = item.at("/metadata/name").asText();
            try {
                kubectl(
                        null,
                        "delete",
                        kind,
                        name,
                        "--ignore-not-found",
                        "--cascade=foreground",
                        "--wait=true",
                        "--timeout=120s");
            } catch (Exception error) {
                if (failure == null)
                    failure = new IOException("Cleanup incomplete, check the job namespace");
                failure.addSuppressed(
                        new IOException("Could not remove " + kind + " " + name, error));
            }
        }
        if (failure != null) throw failure;
    }

    private void evidence(String pod, Path out, boolean quanton) throws Exception {
        List<String> digests = new ArrayList<>();
        for (JsonNode container : get("pod", pod).at("/status/containerStatuses")) {
            if (container.path("name").asText().equals("spark-kubernetes-driver")) {
                String digest = container.path("imageID").asText().replaceFirst("^.*@", "");
                if (digest.matches("sha256:[0-9a-f]{64}")) digests.add(digest);
            }
        }
        write(out.resolve("image.json"), object("digests", digests));
        String logs = kubectl(null, "logs", pod, "-c", "spark-kubernetes-driver");
        if (quanton) {
            var errors = FailureDetails.quantonTaskErrors(logs);
            if (!errors.path("failures").isEmpty())
                write(out.resolve("quanton-task-errors.json"), errors);
        }
        logs = logs.toLowerCase(Locale.ROOT);
        var markers = object();
        for (String word : List.of("comet", "gluten", "quanton", "velox", "fallback"))
            markers.put(word, Pattern.compile(word).matcher(logs).results().count());
        write(out.resolve("native-markers.json"), markers);
    }

    private void waitSpark(JsonNode resource, Path out) throws Exception {
        String parent = resource.at("/metadata/name").asText();
        boolean licensed = resource.path("kind").asText().equals("QuantonSparkApplication");
        long start = System.nanoTime();
        while (System.nanoTime() - start < Duration.ofHours(4).toNanos()) {
            String child = parent;
            boolean operatorFailed = false;
            if (licensed) {
                JsonNode status = get(QUANTON, parent).path("status");
                recordPhase("operatorPhase", status.path("phase"));
                operatorFailed =
                        Set.of("failed", "canceled", "cancelled", "submissionfailed")
                                .contains(status.path("phase").asText().toLowerCase(Locale.ROOT));
                child = status.path("sparkApplicationName").asText("");
            }
            JsonNode app = object();
            if (!child.isEmpty()) {
                require(child.matches("[a-z0-9][a-z0-9.-]*"), "Invalid SparkApplication name");
                app = get(SPARK, child, "--ignore-not-found");
            }
            // A terminal Quanton parent can arrive in the same poll as its failed Spark child.
            recordPhase("applicationPhase", app.at("/status/applicationState/state"));
            String pod = app.at("/status/driverInfo/podName").asText("");
            if (pod.matches("[a-z0-9][a-z0-9.-]{0,252}")) driver = pod;
            require(!operatorFailed, "Quanton operator failed");
            if (app.isEmpty()) {
                if (System.nanoTime() - start > Duration.ofMinutes(5).toNanos())
                    throw new TimeoutException("Missing SparkApplication");
                Thread.sleep(2000);
                continue;
            }
            if (licensed)
                require(
                        !app.at("/spec/image").asText("").isEmpty()
                                && !app.at("/spec/image")
                                        .equals(resource.at("/spec/sparkApplicationSpec/image")),
                        "Missing operator-selected runtime");
            String phase =
                    app.at("/status/applicationState/state").asText().toUpperCase(Locale.ROOT);
            if (phase.equals("COMPLETED")) {
                require(pod.equals(driver), "Missing Spark driver");
                evidence(pod, out, licensed);
                return;
            }
            require(
                    !Set.of("FAILED", "SUBMISSION_FAILED", "FAILING", "FAILED_SUBMISSION")
                            .contains(phase),
                    "SparkApplication failed");
            Thread.sleep(5000);
        }
        throw new TimeoutException("Spark job exceeded four hours");
    }

    void submit(JsonNode manifest, Path out) throws Exception {
        try {
            submitAndWait(manifest, out);
        } catch (Exception error) {
            // Read only pods belonging to this invocation, before the owning resources are deleted.
            try {
                progress.put("error", error.getClass().getName());
                if (driver != null) capturePod("driver", driver, "spark-kubernetes-driver");
                for (JsonNode item : owned) {
                    if (item.path("kind").asText().equals("Pod")) {
                        String role = item.at("/metadata/labels/benchmark-role").asText();
                        capturePod(role, item.at("/metadata/name").asText(), role);
                    }
                }
                write(out.resolve("cluster.error.json"), progress);
            } catch (Exception unavailable) {
                error.addSuppressed(unavailable);
            }
            throw error;
        }
    }

    private void recordPhase(String key, JsonNode state) {
        if (state.asText("").matches("[A-Za-z_]{1,48}")) progress.put(key, state.asText());
    }

    private void capturePod(String role, String pod, String container) {
        ObjectNode details = progress.putObject(role);
        try {
            JsonNode status = get("pod", pod, "--ignore-not-found").path("status");
            for (JsonNode c : status.path("containerStatuses")) {
                if (!container.equals(c.path("name").asText())) continue;
                for (String key : List.of("terminated", "waiting")) {
                    JsonNode state = c.path("state").path(key);
                    if (!state.isObject()) continue;
                    details.put("state", key);
                    String reason = state.path("reason").asText("");
                    if (reason.matches("[A-Za-z0-9_]{1,64}")) details.put("reason", reason);
                    for (String field : List.of("exitCode", "signal"))
                        if (state.path(field).isIntegralNumber())
                            details.put(field, state.get(field).intValue());
                }
            }
            // The driver can die before our main class starts. Never store raw operator logs.
            if (!role.equals("driver") && !"Failed".equals(status.path("phase").asText())) return;
            String tail =
                    kubectl(
                            null,
                            "logs",
                            pod,
                            "-c",
                            container,
                            "--tail=250",
                            "--limit-bytes=65536");
            var types = new LinkedHashSet<String>();
            var match =
                    Pattern.compile(
                                    "(?:^|\\s)((?:[\\w$]+\\.)+[\\w$]+(?:Exception|Error))(?=[:\\s]|$)")
                            .matcher(tail);
            while (match.find() && types.size() < 12) types.add(match.group(1));
            details.set("exceptionTypes", JSON.valueToTree(types));
            if (role.equals("driver")) {
                var errors = FailureDetails.quantonTaskErrors(tail);
                if (!errors.path("failures").isEmpty()) details.set("quantonTaskErrors", errors);
            }
        } catch (Exception unavailable) {
            details.put("captureError", unavailable.getClass().getName());
        }
    }

    private void submitAndWait(JsonNode manifest, Path out) throws Exception {
        if (!manifest.path("kind").asText().equals("List")) {
            create(manifest);
            waitSpark(manifest, out);
            return;
        }
        Set<String> servers = new HashSet<>();
        boolean lakeserve = manifest.at("/items/0/kind").asText().equals("Secret");
        for (JsonNode item : manifest.required("items")) {
            create(item);
            if (!item.get("kind").asText().equals("Pod")) continue;
            String role = item.at("/metadata/labels/benchmark-role").asText();
            if (!role.equals("client"))
                require(servers.add(role), "Duplicate server role");
            // The Lakeserve client runs last and may finish before a Ready watch starts.
            if (role.equals("client") && !lakeserve)
                kubectl(
                        null,
                        "wait",
                        "--for=condition=Ready",
                        "pod/" + item.at("/metadata/name").asText(),
                        "--timeout=300s");
        }
        long start = System.nanoTime();
        while (System.nanoTime() - start < Duration.ofHours(4).toNanos()) {
            Map<String, String> phases = new HashMap<>();
            JsonNode pods = get("pods", "-l", "app=" + manifest.at("/items/0/metadata/labels/app").asText())
                            .required("items");
            for (JsonNode pod : pods)
                require(
                        phases.put(
                                        pod.at("/metadata/labels/benchmark-role").asText(),
                                        pod.at("/status/phase").asText())
                                == null,
                        "Duplicate engine role");
            require(
                    phases.size() == servers.size() + 1
                            && phases.containsKey("client") && phases.keySet().containsAll(servers),
                    "Unexpected engine pods");
            for (String role : servers)
                require(
                        !Set.of("Failed", "Succeeded", "Unknown").contains(phases.get(role)),
                        "Engine server terminated");
            if (phases.get("client").equals("Succeeded")) {
                var roles = object();
                for (JsonNode pod : pods) {
                    String role = pod.at("/metadata/labels/benchmark-role").asText();
                    String image = pod.at("/status/containerStatuses/0/imageID").asText()
                            .replaceFirst("^.*@", "");
                    var observed = roles.putObject(role);
                    if (image.matches("sha256:[0-9a-f]{64}")) observed.put("digest", image);
                    observed.set("resources", pod.at("/spec/containers/0/resources"));
                }
                write(out.resolve("pod-resources.json"), roles);
                if (lakeserve) LakeserveCluster.checkPods(manifest, roles);
                return;
            }
            require(
                    !Set.of("Failed", "Unknown").contains(phases.get("client")),
                    "Engine client failed");
            Thread.sleep(5000);
        }
        throw new TimeoutException("Engine job exceeded four hours");
    }

    void requireIdleNamespace() throws Exception {
        var resources =
                kubectl(null, "api-resources", "--verbs=list", "-o", "name").lines().toList();
        for (String kind : List.of(SPARK, QUANTON)) {
            if (!resources.contains(kind)) continue;
            for (var app : get(kind).required("items")) {
                String phase =
                        app.at(
                                        kind.equals(SPARK)
                                                ? "/status/applicationState/state"
                                                : "/status/phase")
                                .asText();
                require(
                        Set.of(
                                        "completed",
                                        "succeeded",
                                        "failed",
                                        "cancelled",
                                        "canceled",
                                        "submissionfailed")
                                .contains(phase.toLowerCase(Locale.ROOT)),
                        "Another application is active in the benchmark namespace");
            }
        }
        for (var pod : get("pods").required("items"))
            require(
                    Set.of("Succeeded", "Failed").contains(pod.at("/status/phase").asText()),
                    "Another pod is active in the benchmark namespace");
    }

    static void run(String context, String namespace, JsonNode manifest, Path out)
            throws Exception {
        Path root = out.getParent();
        try (var channel =
                        FileChannel.open(
                                root.resolve(".measurement.lock"),
                                StandardOpenOption.CREATE,
                                StandardOpenOption.WRITE);
                var lock = channel.tryLock()) {
            require(lock != null, "Another measurement is active");
            Minikube cluster = new Minikube(context, namespace, root, Minikube::invoke);
            cluster.requireIdleNamespace();
            String run =
                    manifest.has("items")
                            ? manifest.at("/items/0/metadata/labels/benchmark-run").asText()
                            : manifest.at("/metadata/name").asText();
            require(!run.isBlank(), "Missing run label");
            Path artifacts = Files.createDirectory(out.resolve("artifacts"));
            Files.setAttribute(artifacts, "unix:mode", 01733);
            Thread cleanup =
                    new Thread(
                            () -> {
                                try {
                                    cluster.close();
                                } catch (IOException e) {
                                    System.err.println(e.getMessage());
                                }
                            });
            Runtime.getRuntime().addShutdownHook(cleanup);
            try (cluster;
                    Utilization monitor = new Utilization(cluster, namespace, run, out)) {
                cluster.submit(manifest, out);
            } finally {
                Files.setAttribute(artifacts, "unix:mode", 0700);
                Path events = artifacts.resolve("events.log");
                if (Files.isRegularFile(events)) Files.move(events, out.resolve("events.log"));
                Runtime.getRuntime().removeShutdownHook(cleanup);
            }
        }
    }
}

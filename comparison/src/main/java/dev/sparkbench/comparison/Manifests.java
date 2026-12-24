package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

record Manifests(String name, String namespace, String run, int workerCores) {
    static final String MOUNT = "/mnt/lake-input", WAREHOUSE = "/data/warehouse", VERSION = "4.1.4";
    static final String IMAGE =
            "apache/spark@sha256:847f91f8bb2f28d632064dfe632d423020f8fd60b27c7704c0e5bf5b0c6432c7";

    static String sparkVersion(String engine) {
        return engine.equals("gluten") ? Gluten.SPARK : VERSION;
    }

    static String sparkImage(String engine) {
        return engine.equals("gluten") ? Gluten.IMAGE : IMAGE;
    }

    static final Map<String, String> TRINO_POLICY =
            Map.of(
                    "iceberg.security",
                    "read_only",
                    "fs.cache.enabled",
                    "false",
                    "iceberg.metadata-cache.enabled",
                    "false",
                    "iceberg.parquet-footer-cache.type",
                    "none",
                    "iceberg.rest-catalog.case-insensitive-name-matching",
                    "false",
                    "iceberg.rest-catalog.case-insensitive-name-matching.cache-ttl",
                    "0s",
                    "iceberg.rest-catalog.case-insensitive-name-matching.namespace-cache.enabled",
                    "false");

    private record Mount(String name, String source, String target) {}

    private List<Mount> mounts(String role) {
        boolean server = role.equals("worker") || role.equals("coordinator");
        List<Mount> volumes = new ArrayList<>();
        volumes.add(new Mount("warehouse", "warehouse", server ? "/tmp" + WAREHOUSE : WAREHOUSE));
        if (!server) volumes.add(new Mount("runtime", run + "/runtime", RUNTIME.toString()));
        if (role.equals("driver") || role.equals("client"))
            volumes.add(new Mount("artifacts", run + "/artifacts", "/out"));
        return volumes;
    }

    ObjectNode spark(String engine) {
        return spark(engine, true);
    }

    ObjectNode spark(String engine, boolean aqe) {
        boolean quanton = engine.equals("quanton"),
                comet = engine.equals("comet"),
                gluten = engine.equals("gluten");
        ObjectNode conf =
                object(
                        "spark.sql.extensions",
                        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
                        "spark.sql.catalog.bench",
                        "org.apache.iceberg.spark.SparkCatalog",
                        "spark.sql.catalog.bench.type",
                        "hadoop",
                        "spark.sql.catalog.bench.warehouse",
                        "file:///data/warehouse",
                        "spark.sql.session.timeZone",
                        "UTC",
                        "spark.sql.shuffle.partitions",
                        "100",
                        "spark.sql.sources.v2.bucketing.enabled",
                        "true",
                        "spark.sql.sources.v2.bucketing.pushPartValues.enabled",
                        "true",
                        "spark.sql.iceberg.planning.preserve-data-grouping",
                        "true",
                        "spark.sql.adaptive.enabled",
                        Boolean.toString(aqe),
                        "spark.sql.debug.maxToStringFields",
                        "512",
                        "spark.sql.iceberg.vectorization.enabled",
                        "true",
                        "spark.ui.enabled",
                        "false",
                        "spark.io.compression.codec",
                        "zstd",
                        "spark.sql.parquet.compression.codec",
                        "zstd",
                        "spark.sql.catalog.bench.cache-enabled",
                        "false",
                        "spark.sql.iceberg.executor-cache.enabled",
                        "false",
                        "spark.dynamicAllocation.enabled",
                        "false",
                        "spark.kubernetes.authenticate.executor.serviceAccountName",
                        "spark-bench",
                        "spark.kubernetes.driver.request.cores",
                        "1",
                        "spark.kubernetes.executor.request.cores",
                        Integer.toString(workerCores));
        List<String> jars = new ArrayList<>();
        jars.add("local://" + RUNTIME + "/jobs.jar");
        if (quanton) {
            String iceberg =
                    "/opt/spark/user-jars/iceberg-spark-runtime.jar:/opt/spark/user-jars/iceberg-spark-quanton.jar";
            conf.put("spark.quanton.accelerator", "native")
                    .put("spark.driver.extraClassPath", iceberg)
                    .put("spark.executor.extraClassPath", iceberg)
                    .put("spark.quanton.executor.offHeapRatio", "0.6666666666666666");
        } else jars.add("local://" + RUNTIME + "/iceberg.jar");
        if (gluten) Gluten.configure(conf);
        if (comet)
            conf.setAll(
                    object(
                            "spark.plugins",
                            "org.apache.spark.CometPlugin",
                            "spark.shuffle.manager",
                            "org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager",
                            "spark.comet.enabled",
                            "true",
                            "spark.comet.scan.icebergNative.enabled",
                            "true",
                            "spark.comet.explain.fallback.enabled",
                            "true",
                            "spark.comet.scan.icebergNative.dataFileConcurrencyLimit",
                            "2",
                            "spark.comet.shuffle.compression.codec",
                            "zstd",
                            "spark.comet.exec.spill.compression.codec",
                            "zstd",
                            "spark.memory.offHeap.enabled",
                            "true",
                            "spark.memory.offHeap.size",
                            "8g",
                            "spark.driver.extraClassPath",
                            RUNTIME + "/comet.jar",
                            "spark.executor.extraClassPath",
                            RUNTIME + "/comet.jar"));
        for (String role : List.of("driver", "executor")) {
            for (Mount mount : mounts(role)) {
                String prefix = "spark.kubernetes." + role + ".volumes.hostPath." + mount.name;
                conf.put(prefix + ".options.path", MOUNT + "/" + mount.source)
                        .put(prefix + ".options.type", "Directory")
                        .put(prefix + ".mount.path", mount.target)
                        .put(
                                prefix + ".mount.readOnly",
                                String.valueOf(!mount.name.equals("artifacts")));
            }
        }
        ObjectNode spec =
                object(
                        "type",
                        "Java",
                        "mode",
                        "cluster",
                        "sparkVersion",
                        sparkVersion(engine),
                        "image",
                        quanton ? "apache/spark:" + VERSION : sparkImage(engine),
                        "imagePullPolicy",
                        "IfNotPresent",
                        "mainApplicationFile",
                        "local://" + RUNTIME + "/comparison.jar",
                        "mainClass",
                        "dev.sparkbench.comparison.SparkTiming",
                        "deps",
                        object("jars", jars),
                        "sparkConf",
                        conf,
                        "restartPolicy",
                        object("type", "Never"),
                        "driver",
                        object(
                                "labels",
                                object("benchmark-run", name),
                                "cores",
                                1,
                                "coreLimit",
                                "1",
                                "memory",
                                "2g",
                                "memoryOverhead",
                                "1g",
                                "serviceAccount",
                                "spark-bench"),
                        "executor",
                        object(
                                "labels",
                                object("benchmark-run", name),
                                "instances",
                                1,
                                "cores",
                                workerCores,
                                "coreLimit",
                                Integer.toString(workerCores),
                                "memory",
                                comet || gluten ? "4g" : "12g",
                                "memoryOverhead",
                                "3g"));
        return object(
                "apiVersion",
                quanton
                        ? "quantonsparkoperator.onehouse.ai/v1beta2"
                        : "sparkoperator.k8s.io/v1beta2",
                "kind",
                quanton ? "QuantonSparkApplication" : "SparkApplication",
                "metadata",
                object("name", name, "namespace", namespace),
                "spec",
                quanton ? object("sparkApplicationSpec", spec) : spec);
    }

    private static String properties(JsonNode settings) {
        var sorted = new TreeMap<String, String>();
        settings.fields().forEachRemaining(e -> sorted.put(e.getKey(), e.getValue().asText()));
        StringBuilder text = new StringBuilder();
        sorted.forEach((key, value) -> text.append(key).append('=').append(value).append('\n'));
        return text.toString();
    }

    private ObjectNode config(JsonNode profile, boolean coordinator) {
        ObjectNode server = profile.required("server").deepCopy();
        server.setAll(
                object(
                        "coordinator",
                        Boolean.toString(coordinator),
                        "node-scheduler.include-coordinator",
                        "false",
                        "discovery.uri",
                        "http://" + name + ":8080",
                        "query.max-memory-per-node",
                        coordinator ? "1GB" : "8GB",
                        "memory.heap-headroom-per-node",
                        coordinator ? "768MB" : "3GB",
                        "task.concurrency",
                        "8",
                        "task.max-worker-threads",
                        Integer.toString(workerCores)));
        ObjectNode catalog = object();
        profile.required("catalog")
                .fields()
                .forEachRemaining(
                        e -> {
                            if (!e.getKey().startsWith("fs.gcs.") && !e.getKey().startsWith("gcs."))
                                catalog.set(e.getKey(), e.getValue());
                        });
        TRINO_POLICY.forEach(
                (key, value) ->
                        require(
                                value.equals(catalog.path(key).asText()),
                                "Unexpected Trino setting " + key));
        catalog.put("iceberg.rest-catalog.uri", "http://" + name + "-catalog:8181")
                .put("fs.local.enabled", "true")
                .put("local.location", "/tmp");
        return object(
                "config.properties",
                properties(server),
                "bench.properties",
                properties(catalog),
                "node.properties",
                "node.environment=benchmark\nnode.data-dir=/tmp/trino\n",
                "log.properties",
                "io.trino=INFO\n",
                "jvm.config",
                "-server\n-XX:+UseG1GC\n-XX:+ExitOnOutOfMemoryError\n"
                        + (coordinator
                                ? "-Xmx2G\n-XX:ActiveProcessorCount=1\n"
                                : "-Xmx12G\n-XX:ActiveProcessorCount=" + workerCores + "\n"));
    }

    ObjectNode labels(String role) {
        return object("app", name, "benchmark-role", role, "benchmark-run", name);
    }

    ObjectNode resource(String kind, String id, String role, ObjectNode spec) {
        return object(
                "apiVersion",
                "v1",
                "kind",
                kind,
                "metadata",
                object("name", id, "namespace", namespace, "labels", labels(role)),
                "spec",
                spec);
    }

    private ObjectNode service(String id, String role, int port) {
        return resource(
                "Service",
                id,
                role,
                object(
                        "type",
                        "ClusterIP",
                        "selector",
                        labels(role),
                        "ports",
                        List.of(object("port", port, "targetPort", port))));
    }

    private ObjectNode pod(
            String role, String image, String cpu, String memory, ObjectNode config) {
        return pod(role, image, cpu, memory, config, false);
    }

    private ObjectNode pod(
            String role,
            String image,
            String cpu,
            String memory,
            ObjectNode config,
            boolean flink) {
        var bindings = JSON.createArrayNode();
        var volumes = JSON.createArrayNode();
        // All three Flink processes need the same classpath and read-only warehouse.
        for (Mount mount : mounts(flink && !role.equals("client") ? "executor" : role)) {
            volumes.add(
                    object(
                            "name",
                            mount.name,
                            "hostPath",
                            object("path", MOUNT + "/" + mount.source, "type", "Directory")));
            bindings.add(
                    object(
                            "name",
                            mount.name,
                            "mountPath",
                            mount.target,
                            "readOnly",
                            !mount.name.equals("artifacts")));
        }
        ObjectNode budget = object("cpu", cpu, "memory", memory);
        ObjectNode container =
                object(
                        "name",
                        role,
                        "image",
                        image,
                        "imagePullPolicy",
                        "IfNotPresent",
                        "resources",
                        object("requests", budget, "limits", budget));
        if (flink) {
            flinkContainer(container, role);
        } else if (config == null) {
            container.set(
                    "command",
                    JSON.valueToTree(
                            List.of(
                                    "java",
                                    "-Xmx640m",
                                    "-XX:ActiveProcessorCount=1",
                                    "-cp",
                                    RUNTIME + "/comparison.jar:/opt/spark/jars/*",
                                    "dev.sparkbench.comparison.TrinoTiming")));
            container.set(
                    "env",
                    JSON.valueToTree(
                            List.of(
                                    object(
                                            "name",
                                            "TRINO_URL",
                                            "value",
                                            "http://" + name + ":8080"))));
            container.set(
                    "readinessProbe",
                    object(
                            "httpGet",
                            object("path", "/v1/config", "port", 8181),
                            "periodSeconds",
                            3));
        } else {
            var files = JSON.createArrayNode();
            config.fieldNames()
                    .forEachRemaining(
                            k ->
                                    files.add(
                                            object(
                                                    "key",
                                                    k,
                                                    "path",
                                                    k.equals("bench.properties")
                                                            ? "catalog/" + k
                                                            : k)));
            volumes.add(
                    object(
                            "name",
                            "config",
                            "configMap",
                            object("name", name + "-" + role, "items", files)));
            bindings.add(object("name", "config", "mountPath", "/etc/trino", "readOnly", true));
        }
        container.set("volumeMounts", bindings);
        return resource(
                "Pod",
                name + "-" + role,
                role,
                object(
                        "automountServiceAccountToken",
                        false,
                        "restartPolicy",
                        "Never",
                        "terminationGracePeriodSeconds",
                        15,
                        "containers",
                        List.of(container),
                        "volumes",
                        volumes));
    }

    ObjectNode flinkConfig() {
        // JSON is a YAML subset. Use a single read-only config.yaml on all three pods.
        return object(
                "jobmanager.rpc.address",
                name,
                "jobmanager.rpc.port",
                6123,
                "jobmanager.bind-host",
                "0.0.0.0",
                "jobmanager.rpc.bind-port",
                6123,
                "rest.address",
                name,
                "rest.bind-address",
                "0.0.0.0",
                "rest.port",
                8081,
                "blob.server.port",
                "6124",
                "jobmanager.memory.process.size",
                "3072m",
                "taskmanager.bind-host",
                "0.0.0.0",
                "taskmanager.memory.process.size",
                "15360m",
                "taskmanager.memory.framework.heap.size",
                "128m",
                "taskmanager.memory.framework.off-heap.size",
                "128m",
                "taskmanager.memory.jvm-metaspace.size",
                "256m",
                "taskmanager.memory.jvm-overhead.min",
                "2076m",
                "taskmanager.memory.jvm-overhead.max",
                "2076m",
                "taskmanager.cpu.cores",
                workerCores,
                "taskmanager.memory.task.heap.size",
                "6372m",
                "taskmanager.memory.task.off-heap.size",
                "0m",
                "taskmanager.memory.managed.size",
                "5376m",
                "taskmanager.memory.network.min",
                "1024m",
                "taskmanager.memory.network.max",
                "1024m",
                "taskmanager.numberOfTaskSlots",
                workerCores,
                "parallelism.default",
                workerCores,
                "execution.runtime-mode",
                "BATCH",
                "restart-strategy.type",
                "none",
                "execution.batch.adaptive.auto-parallelism.enabled",
                false,
                "web.submit.enable",
                false,
                "web.cancel.enable",
                true,
                "io.tmp.dirs",
                "/tmp/flink");
    }

    private void flinkContainer(ObjectNode container, String role) {
        boolean worker = role.equals("worker"), client = role.equals("client");
        List<String> command =
                new ArrayList<>(
                        List.of(
                                "java",
                                "-XX:+ExitOnOutOfMemoryError",
                                "-XX:ActiveProcessorCount=" + (worker ? workerCores : 1),
                                worker ? "-Xmx6500m" : client ? "-Xmx640m" : "-Xmx2048m",
                                "--add-opens=java.base/java.util=ALL-UNNAMED",
                                "--add-opens=java.base/java.lang=ALL-UNNAMED",
                                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
                                "-cp",
                                RUNTIME + "/*",
                                switch (role) {
                                    case "client" -> "dev.sparkbench.comparison.FlinkTiming";
                                    case "coordinator" ->
                                            "org.apache.flink.runtime.entrypoint.StandaloneSessionClusterEntrypoint";
                                    case "worker" ->
                                            "org.apache.flink.runtime.taskexecutor.TaskManagerRunner";
                                    default -> throw new IllegalArgumentException("Invalid role");
                                }));
        // The planner recursively visits Q55 and Q75 literal lists on the client.
        if (client) command.add(1, "-Xss32m");
        if (worker) command.add("-Dtaskmanager.host=$(POD_IP)");
        if (!client) command.addAll(List.of("--configDir", RUNTIME.toString()));
        container.set("command", JSON.valueToTree(command));
        container
                .putArray("env")
                .add(object("name", "FLINK_CONF_DIR", "value", RUNTIME.toString()))
                .add(
                        object(
                                "name",
                                "POD_IP",
                                "valueFrom",
                                object("fieldRef", object("fieldPath", "status.podIP"))));
    }

    ObjectNode flink() {
        var items = JSON.createArrayNode();
        var service = service(name, "coordinator", 8081);
        var ports = ((ObjectNode) service.get("spec")).putArray("ports");
        ports.add(object("name", "rest", "port", 8081))
                .add(object("name", "rpc", "port", 6123))
                .add(object("name", "blob", "port", 6124));
        items.add(service);
        // Use the same digest-pinned JVM base as the Trino client. No Spark JARs on this classpath.
        items.add(pod("client", IMAGE, "500m", "1Gi", null, true));
        items.add(pod("coordinator", IMAGE, "1", "3Gi", null, true));
        items.add(pod("worker", IMAGE, Integer.toString(workerCores), "15Gi", null, true));
        return object("apiVersion", "v1", "kind", "List", "items", items);
    }

    ObjectNode trino(JsonNode profile) {
        var items = JSON.createArrayNode();
        items.add(service(name + "-catalog", "client", 8181))
                .add(service(name, "coordinator", 8080));
        items.add(pod("client", IMAGE, "500m", "1Gi", null));
        for (String role : List.of("coordinator", "worker")) {
            boolean coordinator = role.equals("coordinator");
            ObjectNode conf = config(profile, coordinator);
            ObjectNode cm = resource("ConfigMap", name + "-" + role, role, null);
            cm.remove("spec");
            cm.put("immutable", true).set("data", conf);
            items.add(cm)
                    .add(
                            pod(
                                    role,
                                    profile.required("image").asText(),
                                    coordinator ? "1" : Integer.toString(workerCores),
                                    coordinator ? "3Gi" : "15Gi",
                                    conf));
        }
        return object("apiVersion", "v1", "kind", "List", "items", items);
    }
}

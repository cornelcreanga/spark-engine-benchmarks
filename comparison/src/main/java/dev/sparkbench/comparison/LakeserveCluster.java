package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/** A private mesh on the dedicated Minikube node. The same image runs both server roles. */
record LakeserveCluster(Manifests m, JsonNode config, int workers) {
    static void checkPods(JsonNode manifest, JsonNode observed) {
        String serverDigest = null;
        for (JsonNode item : manifest.required("items")) {
            if (!item.path("kind").asText().equals("Pod")) continue;
            String role = item.at("/metadata/labels/benchmark-role").asText();
            JsonNode pod = observed.required(role);
            String digest = pod.required("digest").asText();
            if (!role.equals("client")) {
                if (serverDigest == null) serverDigest = digest;
                require(digest.equals(serverDigest), "Lakeserve workers and coordinator differ");
            }
            for (String budget : List.of("requests", "limits")) {
                var want = item.at("/spec/containers/0/resources/" + budget);
                var actual = pod.at("/resources/" + budget);
                for (String resource : List.of("cpu", "memory"))
                    require(
                            Utilization.quantity(want.required(resource).asText())
                                    == Utilization.quantity(actual.required(resource).asText()),
                            "Unexpected Lakeserve resource budget for " + role);
            }
        }
    }

    private static String randomValue() {
        byte[] bytes = new byte[32];
        new SecureRandom().nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }

    // Only the runtime submission gets values. Neither the saved plan nor the request contains
    // them.
    static ObjectNode credentials(JsonNode template) {
        ObjectNode secret = template.deepCopy();
        secret.set("stringData", object("mesh", randomValue(), "password", randomValue()));
        return secret;
    }

    private ObjectNode password() {
        return object(
                "name",
                "LAKESERVE_PASSWORD",
                "valueFrom",
                object("secretKeyRef", object("name", m.name(), "key", "password")));
    }

    private ObjectNode service(String role, String name, int... ports) {
        var list = JSON.createArrayNode();
        for (int port : ports)
            list.add(object("name", "port-" + port, "port", port, "targetPort", port));
        return m.resource(
                "Service",
                name,
                role,
                object("type", "ClusterIP", "selector", m.labels(role), "ports", list));
    }

    private ObjectNode pod(String role, String image, String cpu, String memory) {
        var resources = object("cpu", cpu, "memory", memory);
        var container =
                object(
                        "name",
                        role,
                        "image",
                        image,
                        "imagePullPolicy",
                        "IfNotPresent",
                        "resources",
                        object("requests", resources, "limits", resources));
        return m.resource(
                "Pod",
                m.name() + "-" + role,
                role,
                object(
                        "automountServiceAccountToken",
                        false,
                        "restartPolicy",
                        "Never",
                        "terminationGracePeriodSeconds",
                        25,
                        "containers",
                        List.of(container)));
    }

    private static void mount(
            ObjectNode pod,
            String name,
            String path,
            boolean readOnly,
            String kind,
            JsonNode source) {
        ((ObjectNode) pod.required("spec"))
                .withArray("volumes")
                .add(object("name", name, kind, source));
        ((ObjectNode) pod.at("/spec/containers/0"))
                .withArray("volumeMounts")
                .add(object("name", name, "mountPath", path, "readOnly", readOnly));
    }

    private ObjectNode server(String role, String cpu, String memory) {
        boolean coordinator = role.equals("coordinator");
        String image = config.required("image").asText();
        var pod = pod(role, image, cpu, memory);
        ObjectNode container = (ObjectNode) pod.at("/spec/containers/0");
        var env = container.putArray("env");
        config.required("server")
                .fields()
                .forEachRemaining(e -> env.add(object("name", e.getKey(), "value", e.getValue())));
        mount(
                pod,
                "warehouse",
                Manifests.WAREHOUSE,
                true,
                "hostPath",
                object("path", Manifests.MOUNT + "/warehouse", "type", "Directory"));
        mount(
                pod,
                "mesh",
                "/mesh",
                true,
                "secret",
                object(
                        "secretName",
                        m.name(),
                        "items",
                        List.of(object("key", "mesh", "path", "key"))));
        var args =
                new ArrayList<>(
                        List.of(
                                coordinator ? "coordinator" : "worker",
                                "--mesh-secret-file",
                                "/mesh/key",
                                "--metrics-address",
                                "0.0.0.0:9464"));
        if (coordinator) {
            var spec = (ObjectNode) pod.required("spec");
            mount(pod, "auth", "/auth", true, "emptyDir", object("medium", "Memory"));
            spec.set("securityContext", object("fsGroup", 65534));
            spec.putArray("initContainers")
                    .add(
                            object(
                                    "name",
                                    "password",
                                    "image",
                                    image,
                                    "args",
                                    List.of("password", "--file", "/auth/password"),
                                    "env",
                                    List.of(password()),
                                    "resources",
                                    container.get("resources"),
                                    "volumeMounts",
                                    List.of(object("name", "auth", "mountPath", "/auth"))));
            args.addAll(
                    List.of(
                            "--password-file",
                            "/auth/password",
                            "--http-address",
                            "0.0.0.0:15080",
                            "--http-allowed-host",
                            m.name(),
                            "--mesh-address",
                            "0.0.0.0:15010"));
        } else {
            args.addAll(List.of("--coordinator", m.name() + ":15010", "--id", role));
        }
        container.set("args", JSON.valueToTree(args));
        container.set(
                "readinessProbe",
                object("httpGet", object("path", "/metrics", "port", 9464), "periodSeconds", 2));
        return pod;
    }

    private ObjectNode client() {
        var pod = pod("client", Manifests.IMAGE, "500m", "1Gi");
        ObjectNode container = (ObjectNode) pod.at("/spec/containers/0");
        container.set(
                "command",
                JSON.valueToTree(
                        List.of(
                                "java",
                                "-Xmx640m",
                                "-XX:ActiveProcessorCount=1",
                                "-cp",
                                RUNTIME + "/comparison.jar:/opt/spark/jars/*",
                                "dev.sparkbench.comparison.LakeserveTiming")));
        container.set(
                "env",
                JSON.valueToTree(
                        List.of(password(), object("name", "LAKESERVE_HOST", "value", m.name()))));
        for (String folder : List.of("runtime", "artifacts")) {
            boolean runtime = folder.equals("runtime");
            mount(
                    pod,
                    folder,
                    runtime ? RUNTIME.toString() : OUTPUT.toString(),
                    runtime,
                    "hostPath",
                    object(
                            "path",
                            Manifests.MOUNT + "/" + m.run() + "/" + folder,
                            "type",
                            "Directory"));
        }
        return pod;
    }

    private int share(int total, int index) {
        return total / workers + (index <= total % workers ? 1 : 0);
    }

    ObjectNode manifest() {
        require(workers >= 2 && workers <= m.workerCores(), "Invalid distributed worker count");
        require(
                config.required("image")
                        .asText()
                        .matches("ghcr.io/contrastdata/lakeserve@sha256:[0-9a-f]{64}"),
                "Pin the Lakeserve image");
        var result = object("apiVersion", "v1", "kind", "List");
        var items = result.putArray("items");
        items.add(
                object(
                        "apiVersion",
                        "v1",
                        "kind",
                        "Secret",
                        "immutable",
                        true,
                        "metadata",
                        object(
                                "name",
                                m.name(),
                                "namespace",
                                m.namespace(),
                                "labels",
                                m.labels("credentials"))));
        items.add(service("coordinator", m.name(), 15010, 15080, 9464));
        items.add(server("coordinator", "1", "3Gi"));
        for (int i = 1; i <= workers; i++) {
            String role = "worker-" + i;
            items.add(service(role, m.name() + "-" + role, 9464));
            items.add(
                    server(
                            role,
                            share(m.workerCores() * 1000, i) + "m",
                            share(15 * 1024, i) + "Mi"));
        }
        items.add(client());
        return result;
    }
}

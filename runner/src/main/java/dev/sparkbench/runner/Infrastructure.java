package dev.sparkbench.runner;

import static dev.sparkbench.runner.Manifests.*;

import dev.sparkbench.core.Config;

import java.nio.file.*;
import java.util.*;

final class Infrastructure {
    static Map<String, Object> pvc(String name, String size, Config c) {
        Map<String, Object> claim =
                resource(
                        "v1",
                        "PersistentVolumeClaim",
                        name,
                        c,
                        "spec",
                        map(
                                "accessModes",
                                List.of("ReadWriteOnce"),
                                "resources",
                                map("requests", map("storage", size))));
        if (c.all().containsKey("catalog.service.storageClass")) {
            @SuppressWarnings("unchecked")
            Map<String, Object> spec = (Map<String, Object>) claim.get("spec");
            spec.put("storageClassName", c.get("catalog.service.storageClass"));
        }
        return claim;
    }

    static Path render(Config c) throws Exception {
        List<Object> items = new ArrayList<>();
        String ns = c.get("k8s.namespace");
        items.add(map("apiVersion", "v1", "kind", "Namespace", "metadata", map("name", ns)));
        Map<String, Object> account = resource("v1", "ServiceAccount", "spark-bench", c);
        // Cloud workload identity, e.g. eks.amazonaws.com/role-arn (EKS IRSA) or
        // iam.gke.io/gcp-service-account (GKE Workload Identity).
        Map<String, String> annotations = c.prefix("k8s.serviceAccount.annotation.");
        if (!annotations.isEmpty()) {
            @SuppressWarnings("unchecked")
            Map<String, Object> metadata = (Map<String, Object>) account.get("metadata");
            metadata.put("annotations", new TreeMap<>(annotations));
        }
        items.add(account);
        items.add(
                resource(
                        "rbac.authorization.k8s.io/v1",
                        "Role",
                        "spark-bench",
                        c,
                        "rules",
                        List.of(
                                map(
                                        "apiGroups",
                                        List.of(""),
                                        "resources",
                                        List.of(
                                                "pods",
                                                "services",
                                                "configmaps",
                                                "persistentvolumeclaims"),
                                        "verbs",
                                        List.of(
                                                "create",
                                                "get",
                                                "list",
                                                "watch",
                                                "delete",
                                                "deletecollection",
                                                "patch",
                                                "update")))));
        items.add(
                resource(
                        "rbac.authorization.k8s.io/v1",
                        "RoleBinding",
                        "spark-bench",
                        c,
                        "subjects",
                        List.of(
                                map(
                                        "kind",
                                        "ServiceAccount",
                                        "name",
                                        "spark-bench",
                                        "namespace",
                                        ns)),
                        "roleRef",
                        map(
                                "apiGroup",
                                "rbac.authorization.k8s.io",
                                "kind",
                                "Role",
                                "name",
                                "spark-bench")));
        if (c.inClusterCatalog()) {
            items.addAll(restCatalog(c));
        }
        Path path = Path.of("build/infrastructure/cluster.json");
        write(path, map("apiVersion", "v1", "kind", "List", "items", items));
        return path;
    }

    /**
     * A single-replica Iceberg REST catalog (Apache's REST fixture: JdbcCatalog on SQLite) whose
     * metadata database lives on a small PVC; table data and metadata files go to object storage
     * through the same FileIO and pod identity as Spark. It serves the drivers' catalog calls only.
     */
    static List<Object> restCatalog(Config c) {
        String claim = CATALOG_SERVICE + "-db";
        List<Object> env = new ArrayList<>();
        Map<String, String> properties = new TreeMap<>();
        properties.put("uri", "jdbc:sqlite:/var/lib/iceberg-rest/catalog.db");
        properties.put("warehouse", c.get("catalog.warehouse"));
        properties.putAll(fileIo(c, ""));
        // CATALOG_<property>: '-' is written '__' and '.' is written '_'.
        properties.forEach(
                (k, v) ->
                        env.add(
                                map(
                                        "name",
                                        "CATALOG_"
                                                + k.toUpperCase(Locale.ROOT)
                                                        .replace("-", "__")
                                                        .replace(".", "_"),
                                        "value",
                                        v)));
        if (c.get("storage.backend").equals("s3")) {
            env.add(map("name", "AWS_REGION", "value", c.get("s3.region")));
        }
        Map<String, Object> container =
                map(
                        "name",
                        "catalog",
                        "image",
                        c.get("catalog.service.image", "apache/iceberg-rest-fixture:1.10.1"),
                        "env",
                        env,
                        "ports",
                        List.of(map("containerPort", CATALOG_PORT)),
                        "readinessProbe",
                        map(
                                "httpGet",
                                map("path", "/v1/config", "port", CATALOG_PORT),
                                "periodSeconds",
                                5),
                        "resources",
                        map(
                                "requests",
                                map(
                                        "cpu",
                                        c.get("catalog.service.cpu", "500m"),
                                        "memory",
                                        c.get("catalog.service.memory", "1Gi"))),
                        "volumeMounts",
                        List.of(map("name", "db", "mountPath", "/var/lib/iceberg-rest")));
        if (c.all().containsKey("k8s.credentialsSecret")) {
            container.put(
                    "envFrom",
                    List.of(map("secretRef", map("name", c.get("k8s.credentialsSecret")))));
        }
        Map<String, Object> labels = map("app", CATALOG_SERVICE);
        Map<String, Object> pod =
                map(
                        "serviceAccountName",
                        "spark-bench",
                        // The image runs as uid/gid 1000 and must write the SQLite file.
                        "securityContext",
                        map("fsGroup", 1000),
                        "containers",
                        List.of(container),
                        "volumes",
                        List.of(
                                map(
                                        "name",
                                        "db",
                                        "persistentVolumeClaim",
                                        map("claimName", claim))));
        if (c.all().containsKey("catalog.service.nodeSelector")) {
            String[] kv = c.get("catalog.service.nodeSelector").split("=", 2);
            pod.put("nodeSelector", map(kv[0], kv[1]));
        }
        return List.of(
                pvc(claim, c.get("catalog.service.storage", "1Gi"), c),
                resource(
                        "apps/v1",
                        "Deployment",
                        CATALOG_SERVICE,
                        c,
                        "spec",
                        map(
                                "replicas",
                                1,
                                // ReadWriteOnce database volume: never run two catalogs at once.
                                "strategy",
                                map("type", "Recreate"),
                                "selector",
                                map("matchLabels", labels),
                                "template",
                                map("metadata", map("labels", labels), "spec", pod))),
                resource(
                        "v1",
                        "Service",
                        CATALOG_SERVICE,
                        c,
                        "spec",
                        map(
                                "selector",
                                labels,
                                "ports",
                                List.of(map("port", CATALOG_PORT, "targetPort", CATALOG_PORT)))));
    }

    static void provision(Config c, Suite suite) throws Exception {
        long timeout = Long.parseLong(c.get("infrastructure.timeoutSeconds", "900"));
        if (timeout <= 0) {
            throw new IllegalArgumentException("infrastructure.timeoutSeconds must be positive");
        }
        // A chart already downloaded for this version installs offline from Helm's cache, so a
        // transient GitHub outage cannot fail provisioning; otherwise refresh the repository.
        String chart = c.get("operator.chart");
        Path cached =
                Path.of(
                        Commands.run(List.of("helm", "env", "HELM_CACHE_HOME")).trim(),
                        "repository",
                        chart.substring(chart.indexOf('/') + 1)
                                + "-"
                                + c.get("operator.chartVersion")
                                + ".tgz");
        if (Files.isRegularFile(cached)) {
            System.out.println("Using cached operator chart " + cached);
            chart = cached.toString();
        } else {
            System.out.print(
                    Commands.run(
                            List.of(
                                    "helm",
                                    "repo",
                                    "add",
                                    "spark-operator",
                                    "https://kubeflow.github.io/spark-operator",
                                    "--force-update")));
            System.out.print(Commands.run(List.of("helm", "repo", "update", "spark-operator")));
        }
        // Apply namespace/RBAC/storage first; Helm watches this explicit namespace.
        suite.apply(render(c));
        if (c.inClusterCatalog()) {
            System.out.print(
                    suite.kubectl(
                            timeout + 60,
                            "rollout",
                            "status",
                            "deployment/" + CATALOG_SERVICE,
                            "--timeout",
                            timeout + "s"));
        }
        System.out.print(
                Commands.run(
                        List.of(
                                "helm",
                                "upgrade",
                                "--install",
                                c.get("operator.release"),
                                chart,
                                "--version",
                                c.get("operator.chartVersion"),
                                "--namespace",
                                c.get("operator.namespace"),
                                "--create-namespace",
                                "--kube-context",
                                c.get("k8s.context"),
                                "--set",
                                "spark.jobNamespaces={" + c.get("k8s.namespace") + "}",
                                "--wait",
                                "--timeout",
                                timeout + "s"),
                        timeout + 60));
    }
}

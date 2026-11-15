package dev.sparkbench.runner;

import dev.sparkbench.core.*;

import java.nio.file.*;
import java.util.*;

final class Manifests {
    static Map<String, Object> map(Object... pairs) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            m.put(pairs[i].toString(), pairs[i + 1]);
        }
        return m;
    }

    static Map<String, Object> resource(
            String api, String kind, String name, Config c, Object... more) {
        Map<String, Object> m =
                map(
                        "apiVersion",
                        api,
                        "kind",
                        kind,
                        "metadata",
                        map("name", name, "namespace", c.get("k8s.namespace")));
        m.putAll(map(more));
        return m;
    }

    /** Driver environment variable carrying the catalog credential (client_id:client_secret). */
    static final String CATALOG_CREDENTIAL_ENV = "SPARK_BENCH_CATALOG_CREDENTIAL";

    /** Polaris OAuth is configured when a Kubernetes Secret holds the client credential. */
    static boolean polaris(Config c) {
        return !c.get("polaris.credentialSecret", "").isBlank();
    }

    /** Service name and port of the in-cluster REST catalog (catalog.service=rest-fixture). */
    static final String CATALOG_SERVICE = "iceberg-rest";

    static final int CATALOG_PORT = 8181;

    /** The REST catalog endpoint: the in-cluster service, or an external catalog.uri. */
    static String catalogUri(Config c) {
        return c.inClusterCatalog()
                ? "http://" + CATALOG_SERVICE + "." + c.get("k8s.namespace") + ".svc:" + CATALOG_PORT
                : c.get("catalog.uri");
    }

    /**
     * Iceberg FileIO catalog properties for the object store, without a prefix; Spark gets them
     * as spark.sql.catalog.NAME.*, the in-cluster catalog as CATALOG_* environment variables.
     */
    static Map<String, String> fileIo(Config c, String prefix) {
        Map<String, String> p = new TreeMap<>();
        if (c.get("storage.backend").equals("gcs")) {
            p.put(prefix + "io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO");
            if (c.all().containsKey("gcs.projectId")) {
                p.put(prefix + "gcs.project-id", c.get("gcs.projectId"));
            }
            return p;
        }
        p.put(prefix + "io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        // AWS S3 needs neither; S3-compatible stores (MinIO, Ceph, LocalStack) usually need both.
        if (c.all().containsKey("s3.endpoint")) {
            p.put(prefix + "s3.endpoint", c.get("s3.endpoint"));
        }
        if (c.flag("s3.pathStyleAccess")
                || (c.all().containsKey("s3.endpoint") && !c.all().containsKey("s3.pathStyleAccess"))) {
            p.put(prefix + "s3.path-style-access", "true");
        }
        p.put(prefix + "client.region", c.get("s3.region"));
        if (c.all().containsKey("s3.accessKey")) {
            p.put(prefix + "s3.access-key-id", c.get("s3.accessKey"));
        }
        if (c.all().containsKey("s3.secretKey")) {
            p.put(prefix + "s3.secret-access-key", c.get("s3.secretKey"));
        }
        return p;
    }

    static Map<String, Object> spark(Config c, String name, String action) {
        String catalog = "spark.sql.catalog." + c.get("catalog.name");
        Map<String, String> conf = new TreeMap<>();
        conf.put(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions");
        conf.put(catalog, "org.apache.iceberg.spark.SparkCatalog");
        conf.put(catalog + ".type", "rest");
        conf.put(catalog + ".uri", catalogUri(c));
        conf.put(catalog + ".warehouse", c.get("catalog.warehouse"));
        conf.putAll(fileIo(c, catalog + "."));
        // Extra REST client properties, e.g. SigV4 signing for AWS Glue's Iceberg REST endpoint.
        c.prefix("catalog.property.").forEach((k, v) -> conf.put(catalog + "." + k, v));
        if (polaris(c)) {
            // Polaris OAuth client credentials; the credential itself reaches the driver only
            // through the Secret-backed environment variable (see jobs Main).
            conf.put(catalog + ".scope", c.get("polaris.scope", "PRINCIPAL_ROLE:ALL"));
            conf.put(
                    catalog + ".oauth2-server-uri",
                    c.get("polaris.oauth2ServerUri", c.get("catalog.uri") + "/v1/oauth/tokens"));
            conf.put(catalog + ".token-refresh-enabled", "true");
            conf.put("spark.redaction.regex", "(?i)secret|password|token|access[.]key|credential");
        }
        conf.put("spark.sql.shuffle.partitions", c.get("spark.shufflePartitions"));
        conf.put("spark.dynamicAllocation.enabled", "false");
        conf.put("spark.sql.adaptive.enabled", "false");
        conf.put("spark.sql.session.timeZone", "UTC");
        conf.putAll(c.prefix("spark.conf."));
        if (!conf.get("spark.sql.extensions")
                .contains("org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")) {
            throw new IllegalArgumentException(
                    "Custom SQL extensions must retain IcebergSparkSessionExtensions");
        }
        Map<String, Object> driver =
                map(
                        "cores",
                        c.integer("spark.driver.cores"),
                        "memory",
                        c.get("spark.driver.memory"),
                        "memoryOverhead",
                        c.get("spark.driver.memoryOverhead"),
                        "serviceAccount",
                        "spark-bench",
                        "configMaps",
                        List.of(map("name", name, "path", "/etc/spark-bench")));
        Map<String, Object> executor =
                map(
                        "instances",
                        c.integer("spark.executor.instances"),
                        "cores",
                        c.integer("spark.executor.cores"),
                        "memory",
                        c.get("spark.executor.memory"),
                        "memoryOverhead",
                        c.get("spark.executor.memoryOverhead"));
        if (polaris(c)) {
            driver.put(
                    "env",
                    List.of(
                            map(
                                    "name",
                                    CATALOG_CREDENTIAL_ENV,
                                    "valueFrom",
                                    map(
                                            "secretKeyRef",
                                            map(
                                                    "name",
                                                    c.get("polaris.credentialSecret"),
                                                    "key",
                                                    c.get("polaris.credentialSecretKey", "credential"))))));
        }
        if (c.all().containsKey("k8s.credentialsSecret")) {
            Object from = List.of(map("secretRef", map("name", c.get("k8s.credentialsSecret"))));
            driver.put("envFrom", from);
            executor.put("envFrom", from);
        }
        Map<String, Object> spec =
                map(
                        "type",
                        "Java",
                        "mode",
                        "cluster",
                        "sparkVersion",
                        c.get("spark.version"),
                        "image",
                        Images.reference(c),
                        "imagePullPolicy",
                        c.get("k8s.imagePullPolicy"),
                        "mainClass",
                        "dev.sparkbench.jobs.Main",
                        "mainApplicationFile",
                        c.get(
                                "engine.mainApplicationFile",
                                "local:///opt/spark/bench/spark-bench-jobs.jar"),
                        "arguments",
                        List.of(action, "/etc/spark-bench/job.properties"),
                        "restartPolicy",
                        map("type", "Never"),
                        "sparkConf",
                        conf,
                        "driver",
                        driver,
                        "executor",
                        executor);
        return resource("sparkoperator.k8s.io/v1beta2", "SparkApplication", name, c, "spec", spec);
    }

    static void write(Path file, Object object) throws Exception {
        Files.createDirectories(file.toAbsolutePath().getParent());
        Files.writeString(file, Json.encode(object) + "\n");
    }
}

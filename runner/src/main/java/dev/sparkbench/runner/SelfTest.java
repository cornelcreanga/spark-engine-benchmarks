package dev.sparkbench.runner;

import dev.sparkbench.core.*;

import java.nio.file.*;
import java.util.*;

public final class SelfTest {
    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    public static void main(String[] args) throws Exception {
        Config cluster = Config.load(Path.of("config/k8s/s3-compatible.properties"));
        Config smoke = cluster.overlay(Config.load(Path.of("config/smoke.properties")));
        smoke.validate();
        check(smoke.integer("dataset.buckets") == 4, "profile override");
        check(
                smoke.number("compaction.target-file-size-bytes") == 536870912L,
                "profile inheritance");
        Config c = smoke.overlay(Config.load(Path.of("config/engines/oss.properties")));
        c.validate();
        Config comet = cluster.overlay(Config.load(Path.of("config/engines/comet.properties")));
        comet.validate();
        check(comet.get("image.icebergVersion").equals("1.11.0"), "Comet Iceberg runtime");
        Map<?, ?> cometSpec = (Map<?, ?>) Manifests.spark(comet, "sb-comet", "compact").get("spec");
        Map<?, ?> cometConf = (Map<?, ?>) cometSpec.get("sparkConf");
        check(
                cometConf.get("spark.plugins").equals("org.apache.spark.CometPlugin"),
                "Comet plugin");
        check(
                cometConf.get("spark.comet.iceberg.write.enabled").equals("true"),
                "Comet native writer");
        check(
                cometConf.get("spark.comet.write.iceberg.splitOperator.enabled").equals("true"),
                "Comet split write operator");
        check(
                cometConf.get("spark.memory.offHeap.size").equals("6g"),
                "Comet native memory budget");
        check(
                ((Map<?, ?>) cometSpec.get("executor")).get("memory").equals("2g"),
                "Comet heap budget");
        Config gluten =
                cluster.overlay(Config.load(Path.of("config/engines/gluten-binpack.properties")));
        gluten.validate();
        check(gluten.get("image.icebergVersion").equals("1.10.0"), "Gluten Iceberg runtime");
        check(gluten.get("image.platform").equals("linux/amd64"), "Gluten bundle architecture");
        Map<?, ?> glutenSpec = (Map<?, ?>) Manifests.spark(gluten, "sb-gluten", "compact").get("spec");
        Map<?, ?> glutenConf = (Map<?, ?>) glutenSpec.get("sparkConf");
        check(
                glutenConf.get("spark.plugins").equals("org.apache.gluten.GlutenPlugin")
                        && glutenConf
                                .get("spark.shuffle.manager")
                                .equals("org.apache.spark.shuffle.sort.ColumnarShuffleManager"),
                "Gluten plugin and columnar shuffle");
        check(
                glutenConf.get("spark.memory.offHeap.size").equals("6g")
                        && ((Map<?, ?>) glutenSpec.get("executor")).get("memory").equals("2g"),
                "Gluten memory budget");
        check(
                gluten.get("benchmark.compactionStrategy").equals("binpack"),
                "Gluten bin-pack variant");
        check(
                cometConf
                        .get("spark.sql.extensions")
                        .toString()
                        .contains("IcebergSparkSessionExtensions"),
                "Comet retains Iceberg extension");
        try {
            c.with("image.icebergVersion", "1.9.0").validate();
            throw new AssertionError("Unsupported Iceberg runtime accepted");
        } catch (IllegalArgumentException expected) {
        }
        try {
            Config.load(Path.of("config/base.properties")).validate();
            throw new AssertionError("Workload contract without storage accepted");
        } catch (IllegalArgumentException expected) {
        }
        Map<String, Object> manifest = Manifests.spark(c, "sb-test", "compact");
        Map<?, ?> spec = (Map<?, ?>) manifest.get("spec");
        Map<?, ?> conf = (Map<?, ?>) spec.get("sparkConf");
        check(conf.get("spark.sql.catalog.bench.type").equals("rest"), "REST catalog");
        check(
                conf.get("spark.sql.catalog.bench.s3.endpoint").equals("http://minio.minio.svc:9000")
                        && conf.get("spark.sql.catalog.bench.s3.path-style-access").equals("true"),
                "S3-compatible endpoint");
        check(((Map<?, ?>) spec.get("executor")).get("cores").equals(1), "resource profile");
        check(!spec.containsKey("volumes"), "object storage mounts no volumes");
        String envFrom = Json.encode(((Map<?, ?>) spec.get("executor")).get("envFrom"));
        check(envFrom.contains("object-store-credentials"), "executor credentials from a Secret");
        String json = Json.encode(Map.of("value", "a\n\"\\\t"));
        check(json.equals("{\"value\":\"a\\n\\\"\\\\\\t\"}"), "JSON escaping: " + json);
        Config eks =
                Config.load(Path.of("config/k8s/eks.properties"))
                        .overlay(Config.load(Path.of("config/engines/comet.properties")));
        eks.validate();
        Map<?, ?> eksSpec = (Map<?, ?>) Manifests.spark(eks, "sb-eks", "compact").get("spec");
        Map<?, ?> eksConf = (Map<?, ?>) eksSpec.get("sparkConf");
        check(
                eksSpec.get("image").equals(
                        "123456789012.dkr.ecr.us-east-1.amazonaws.com/" + eks.get("engine.image")),
                "registry-prefixed image");
        check(
                eksConf.get("spark.sql.catalog.bench.uri")
                        .equals("http://iceberg-rest.spark-bench.svc:8181"),
                "in-cluster REST catalog endpoint");
        check(
                !eksConf.containsKey("spark.sql.catalog.bench.s3.endpoint")
                        && !eksConf.containsKey("spark.sql.catalog.bench.s3.path-style-access"),
                "AWS S3 needs no endpoint or path style");
        check(!eksSpec.containsKey("volumes"), "S3 storage mounts no PVC");
        String eksInfra =
                Files.readString(
                        Infrastructure.render(
                                eks.with(
                                        "k8s.serviceAccount.annotation.eks.amazonaws.com/role-arn",
                                        "arn:aws:iam::1:role/r")));
        check(eksInfra.contains("\"eks.amazonaws.com/role-arn\""), "IRSA annotation");
        check(
                eksInfra.contains("\"kind\":\"Deployment\"")
                        && eksInfra.contains("apache/iceberg-rest-fixture")
                        && eksInfra.contains("\"CATALOG_IO__IMPL\"")
                        && eksInfra.contains("org.apache.iceberg.aws.s3.S3FileIO")
                        && eksInfra.contains("\"CATALOG_WAREHOUSE\",\"value\":\"s3://BUCKET/warehouse\"")
                        && eksInfra.contains("\"claimName\":\"iceberg-rest-db\""),
                "in-cluster catalog deployment");
        Config polaris =
                Config.load(Path.of("config/k8s/eks-polaris.properties"))
                        .overlay(Config.load(Path.of("config/engines/comet.properties")));
        polaris.validate();
        Map<?, ?> polarisSpec = (Map<?, ?>) Manifests.spark(polaris, "sb-p", "compact").get("spec");
        Map<?, ?> polarisConf = (Map<?, ?>) polarisSpec.get("sparkConf");
        check(
                polarisConf.get("spark.sql.catalog.bench.oauth2-server-uri")
                        .equals("https://POLARIS-HOST/api/catalog/v1/oauth/tokens"),
                "Polaris OAuth endpoint");
        check(
                polarisConf.keySet().stream().noneMatch(k -> k.toString().endsWith(".credential")),
                "no credential in the manifest");
        String driverEnv = Json.encode(((Map<?, ?>) polarisSpec.get("driver")).get("env"));
        check(
                driverEnv.contains("SPARK_BENCH_CATALOG_CREDENTIAL")
                        && driverEnv.contains("polaris-credential"),
                "driver credential from a Secret");
        check(
                !Files.readString(Infrastructure.render(polaris)).contains("Deployment"),
                "external catalog deploys no catalog service");
        Config glue =
                Config.load(Path.of("config/k8s/eks-glue.properties"))
                        .overlay(Config.load(Path.of("config/engines/oss.properties")));
        glue.validate();
        Map<?, ?> glueSpec = (Map<?, ?>) Manifests.spark(glue, "sb-glue", "compact").get("spec");
        Map<?, ?> glueConf = (Map<?, ?>) glueSpec.get("sparkConf");
        check(
                glueConf.get("spark.sql.catalog.bench.uri")
                                .equals("https://glue.us-east-1.amazonaws.com/iceberg")
                        && glueConf.get("spark.sql.catalog.bench.rest.sigv4-enabled").equals("true")
                        && glueConf.get("spark.sql.catalog.bench.rest.signing-name").equals("glue")
                        && glueConf.get("spark.sql.catalog.bench.warehouse").equals("123456789012"),
                "Glue Iceberg REST endpoint with SigV4");
        check(
                !glueConf.containsKey("spark.sql.catalog.bench.oauth2-server-uri")
                        && !((Map<?, ?>) glueSpec.get("driver")).containsKey("env"),
                "Glue uses no OAuth credential");
        check(
                !Files.readString(Infrastructure.render(glue)).contains("Deployment"),
                "Glue deploys no catalog service");
        Config gke =
                Config.load(Path.of("config/k8s/gke.properties"))
                        .overlay(Config.load(Path.of("config/engines/oss.properties")));
        gke.validate();
        Map<?, ?> gkeConf =
                (Map<?, ?>)
                        ((Map<?, ?>) Manifests.spark(gke, "sb-gke", "compact").get("spec"))
                                .get("sparkConf");
        check(
                gkeConf.get("spark.sql.catalog.bench.io-impl")
                        .equals("org.apache.iceberg.gcp.gcs.GCSFileIO")
                        && !gkeConf.containsKey("spark.sql.catalog.bench.client.region"),
                "GCS FileIO");
        String gkeInfra = Files.readString(Infrastructure.render(gke));
        check(
                gkeInfra.contains("iam.gke.io/gcp-service-account")
                        && gkeInfra.contains("org.apache.iceberg.gcp.gcs.GCSFileIO")
                        && gkeInfra.contains("\"CATALOG_GCS_PROJECT__ID\""),
                "GKE workload identity and catalog FileIO");
        Config s3c =
                Config.load(Path.of("config/k8s/s3-compatible.properties"))
                        .overlay(Config.load(Path.of("config/engines/oss.properties")));
        s3c.validate();
        String s3cInfra = Files.readString(Infrastructure.render(s3c));
        check(
                s3cInfra.contains("\"CATALOG_S3_ENDPOINT\"")
                        && s3cInfra.contains("\"CATALOG_S3_PATH__STYLE__ACCESS\"")
                        && s3cInfra.contains("object-store-credentials"),
                "S3-compatible catalog endpoint and credentials");
        try {
            gke.with("catalog.warehouse", "s3://wrong/warehouse").validate();
            throw new AssertionError("warehouse scheme mismatch accepted");
        } catch (IllegalArgumentException expected) {
        }
        Path temp = Files.createTempDirectory("sparkbench-config-test");
        Files.writeString(temp.resolve("parent.properties"), "key=parent\n");
        Files.writeString(
                temp.resolve("weights.properties"),
                "key=include\ndataset.example.included=10\n");
        Files.writeString(
                temp.resolve("included.properties"),
                "config.parent=parent.properties\nconfig.includes=weights.properties\nkey=own\n");
        Config included = Config.load(temp.resolve("included.properties"));
        check(included.get("key").equals("own"), "profile overrides include and parent");
        check(
                included.get("dataset.example.included").equals("10"),
                "named weight include");
        Files.writeString(
                temp.resolve("include-cycle.properties"),
                "config.includes=include-cycle.properties\n");
        try {
            Config.load(temp.resolve("include-cycle.properties"));
            throw new AssertionError("Include cycle accepted");
        } catch (IllegalArgumentException expected) {
        }
        Files.writeString(temp.resolve("bad.properties"), "config.parent=bad.properties\n");
        try {
            Config.load(temp.resolve("bad.properties"));
            throw new AssertionError("cycle accepted");
        } catch (IllegalArgumentException expected) {
        }
        try (var paths = Files.list(temp)) {
            for (Path file : paths.toList()) Files.delete(file);
        }
        Files.delete(temp);
        System.out.println(
                "Runner self-test passed: inheritance, validation, manifests, JSON, catalog"
                        + " persistence");
    }
}

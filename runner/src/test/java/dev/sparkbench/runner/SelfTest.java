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
        Config cluster =
                Config.load(Path.of("config/deployments/kubernetes/s3-compatible.properties"));
        Config smoke =
                cluster.overlay(Config.load(Path.of("config/workloads/ocsf-64m-sort.properties")))
                        .withResources(Path.of("config/resources/tiny"));
        smoke.validate();
        check(smoke.integer("dataset.buckets") == 4, "profile override");
        check(
                smoke.number("compaction.target-file-size-bytes") == 536870912L,
                "profile inheritance");
        Config c = smoke.forEngine(Config.load(Path.of("config/engines/oss.properties")));
        c.validate();
        Config comet = cluster.forEngine(Config.load(Path.of("config/engines/comet.properties")));
        comet.validate();
        check(comet.get("image.icebergVersion").equals("1.11.0"), "Comet Iceberg runtime");
        check(
                comet.get("image.mavenCoordinates").endsWith(":1.2.0"),
                "Comet spill-codec-capable version");
        check(
                comet.get("spark.conf.spark.comet.shuffle.compression.codec").equals("zstd"),
                "Comet ZSTD shuffle");
        check(
                comet.get("spark.conf.spark.comet.exec.spill.compression.codec").equals("zstd"),
                "Comet ZSTD spill");
        Map<?, ?> cometSpec = (Map<?, ?>) Manifests.spark(comet, "sb-comet", "compact").get("spec");
        Map<?, ?> cometConf = (Map<?, ?>) cometSpec.get("sparkConf");
        check(
                cometConf.get("spark.plugins").equals("org.apache.spark.CometPlugin"),
                "Comet plugin");
        check(
                cometConf.get("spark.comet.write.iceberg.enabled").equals("true"),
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
                cluster.forEngine(Config.load(Path.of("config/engines/gluten.properties")))
                        .with("benchmark.compactionStrategy", "binpack");
        gluten.validate();
        check(gluten.get("image.icebergVersion").equals("1.10.0"), "Gluten Iceberg runtime");
        check(gluten.get("image.platform").equals("linux/amd64"), "Gluten bundle architecture");
        Map<?, ?> glutenSpec =
                (Map<?, ?>) Manifests.spark(gluten, "sb-gluten", "compact").get("spec");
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
                conf.get("spark.sql.catalog.bench.s3.endpoint")
                                .equals("http://minio.minio.svc:9000")
                        && conf.get("spark.sql.catalog.bench.s3.path-style-access").equals("true"),
                "S3-compatible endpoint");
        check(((Map<?, ?>) spec.get("executor")).get("cores").equals(1), "resource profile");
        check(!spec.containsKey("volumes"), "object storage mounts no volumes");
        String envFrom = Json.encode(((Map<?, ?>) spec.get("executor")).get("envFrom"));
        check(envFrom.contains("object-store-credentials"), "executor credentials from a Secret");
        String json = Json.encode(Map.of("value", "a\n\"\\\t"));
        check(json.equals("{\"value\":\"a\\n\\\"\\\\\\t\"}"), "JSON escaping: " + json);
        Config eks =
                Config.load(Path.of("config/deployments/kubernetes/eks.properties"))
                        .overlay(Config.load(Path.of("config/engines/comet.properties")));
        eks.validate();
        Map<?, ?> eksSpec = (Map<?, ?>) Manifests.spark(eks, "sb-eks", "compact").get("spec");
        Map<?, ?> eksConf = (Map<?, ?>) eksSpec.get("sparkConf");
        check(
                eksSpec.get("image")
                        .equals(
                                "123456789012.dkr.ecr.us-east-1.amazonaws.com/"
                                        + eks.get("engine.image")),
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
                        && eksInfra.contains(
                                "\"CATALOG_WAREHOUSE\",\"value\":\"s3://BUCKET/warehouse\"")
                        && eksInfra.contains("\"claimName\":\"iceberg-rest-db\""),
                "in-cluster catalog deployment");
        String eksStorage =
                Files.readString(
                        Infrastructure.render(
                                eks.with("catalog.service.storageClass", "spark-bench-gp3")));
        check(
                eksStorage.contains("\"storageClassName\":\"spark-bench-gp3\""),
                "EKS catalog uses its explicit CSI storage class");
        Path quantonJar = Files.createTempFile("quanton-adapter-", ".jar");
        try {
            Files.writeString(quantonJar, "application-one");
            Config quanton =
                    Config.load(Path.of("config/deployments/kubernetes/eks.properties"))
                            .overlay(Config.load(Path.of("config/engines/quanton.properties")))
                            .with("quanton.jarPath", quantonJar.toString());
            quanton.validate();
            check(
                    Images.reference(
                                    quanton.with("engine.image", "spark-bench/quanton:test")
                                            .with("image.useRegistry", "true")
                                            .with("image.registry", "registry.example/"))
                            .equals("registry.example/spark-bench/quanton:test"),
                    "custom Quanton image uses the configured registry");
            Map<?, ?> qm = Manifests.spark(quanton, "sb-q", "compact");
            check(qm.get("kind").equals("QuantonSparkApplication"), "Quanton CRD kind");
            Map<?, ?> qs = (Map<?, ?>) ((Map<?, ?>) qm.get("spec")).get("sparkApplicationSpec");
            check(
                    qs.get("image").equals(quanton.get("engine.image"))
                            && qs.get("sparkVersion").equals("3.5.2"),
                    "vendor image selection and Spark line");
            String firstUri = Quanton.jobUri(quanton);
            check(
                    qs.get("mainApplicationFile").equals(firstUri.replaceFirst("^s3://", "s3a://")),
                    "S3A application URI");
            Files.writeString(quantonJar, "application-two");
            check(
                    !firstUri.equals(Quanton.jobUri(quanton)),
                    "changed application gets a new artifact URI");
            try {
                Images.prepare(quanton);
                throw new AssertionError("vendor image build accepted");
            } catch (IllegalArgumentException expected) {
            }
            try {
                quanton.with("image.platform", "linux/arm64").validate();
                throw new AssertionError("unverified ARM runtime accepted");
            } catch (IllegalArgumentException expected) {
            }
            quanton.with("image.platform", "linux/arm64")
                    .with("quanton.arm64RuntimeVerified", "true")
                    .validate();
            try {
                Quanton.jobUri(quanton.with("quanton.jobsUri", "https://example.invalid/jobs"));
                throw new AssertionError("non-S3 artifact URI accepted");
            } catch (IllegalArgumentException expected) {
            }
        } finally {
            Files.delete(quantonJar);
        }
        Config comparisonSmoke =
                Config.load(
                        Path.of("config/deployments/kubernetes/eks-comparison-smoke.properties"));
        comparisonSmoke.validate();
        check(
                comparisonSmoke.number("dataset.targetBytes") == 1073741824L
                        && comparisonSmoke.integer("benchmark.repetitions") == 1,
                "comparison smoke keeps 1 GiB input and one measurement");
        check(
                comparisonSmoke.integer("spark.executor.instances") == 1
                        && comparisonSmoke.integer("spark.executor.cores") == 1
                        && comparisonSmoke.get("spark.executor.memory").equals("10g")
                        && comparisonSmoke.get("spark.driver.memoryOverhead").equals("2g"),
                "single-worker smoke preserves per-process memory budgets");
        Config comparison =
                Config.load(Path.of("config/deployments/kubernetes/eks-comparison.properties"));
        check(
                comparison.integer("benchmark.repetitions") == 1
                        && comparison.number("dataset.targetBytes") == 1099511627776L
                        && !comparison.validationEnabled(),
                "comparison has 1 TiB input and one repetition without data verification");
        for (String strategy : List.of("sort", "binpack")) {
            for (String engine : List.of("oss", "comet", "quanton")) {
                Config test =
                        comparison
                                .forEngine(
                                        Config.load(
                                                Path.of(
                                                        "config/engines/"
                                                                + engine
                                                                + ".properties")))
                                .with("benchmark.compactionStrategy", strategy);
                test.validate();
                check(
                        test.prefix("dataset.").equals(comparison.prefix("dataset.")),
                        "comparison uses identical dataset contract");
                check(
                        test.get("catalog.table").equals(comparison.get("catalog.table")),
                        "comparison reuses one input table");
                check(
                        test.get("benchmark.compactionStrategy").equals(strategy),
                        "comparison strategy");
                Map<?, ?> testSpec =
                        (Map<?, ?>)
                                Manifests.spark(test, "sb-" + engine + "-" + strategy, "compact")
                                        .get("spec");
                if (engine.equals("quanton")) {
                    testSpec = (Map<?, ?>) testSpec.get("sparkApplicationSpec");
                }
                Map<?, ?> executor = (Map<?, ?>) testSpec.get("executor");
                Map<?, ?> driver = (Map<?, ?>) testSpec.get("driver");
                check(
                        executor.get("instances").equals(14) && executor.get("cores").equals(5),
                        "equal comparison executor resources");
                check(
                        driver.get("cores").equals(5)
                                && driver.get("memory").equals("15g")
                                && driver.get("memoryOverhead").equals("3g"),
                        "equal driver memory");
                check(
                        executor.get("memory")
                                        .equals(
                                                engine.equals("comet")
                                                        ? "4g"
                                                        : engine.equals("quanton") ? "34g" : "32g")
                                && executor.get("memoryOverhead")
                                        .equals(engine.equals("oss") ? "6g" : "4g"),
                        "comparison memory budget");
            }
        }
        Config polaris =
                Config.load(Path.of("config/deployments/kubernetes/eks-polaris.properties"))
                        .overlay(Config.load(Path.of("config/engines/comet.properties")));
        polaris.validate();
        Map<?, ?> polarisSpec = (Map<?, ?>) Manifests.spark(polaris, "sb-p", "compact").get("spec");
        Map<?, ?> polarisConf = (Map<?, ?>) polarisSpec.get("sparkConf");
        check(
                polarisConf
                        .get("spark.sql.catalog.bench.oauth2-server-uri")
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
                Config.load(Path.of("config/deployments/kubernetes/eks-glue-rest.properties"))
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
                Config.load(Path.of("config/deployments/kubernetes/gke.properties"))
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
                Config.load(Path.of("config/deployments/kubernetes/s3-compatible.properties"))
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
                temp.resolve("weights.properties"), "key=include\ndataset.example.included=10\n");
        Files.writeString(
                temp.resolve("included.properties"),
                "config.parent=parent.properties\nconfig.includes=weights.properties\nkey=own\n");
        Config included = Config.load(temp.resolve("included.properties"));
        check(included.get("key").equals("own"), "profile overrides include and parent");
        check(included.get("dataset.example.included").equals("10"), "named weight include");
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
        Config explicitSizing =
                comparison
                        .with("spark.executor.cores", "6")
                        .with("spark.executor.memory", "7g")
                        .forEngine(Config.load(Path.of("config/engines/comet.properties")));
        check(
                explicitSizing.integer("spark.executor.cores") == 6
                        && explicitSizing.get("spark.executor.memory").equals("7g"),
                "explicit site sizing wins over engine allocation presets");
        Config forcedSmoke =
                comparison
                        .withResources(Path.of("config/resources/smoke"))
                        .forEngine(Config.load(Path.of("config/engines/comet.properties")));
        check(
                forcedSmoke.integer("spark.executor.instances") == 1
                        && forcedSmoke.get("spark.executor.memory").equals("3g"),
                "explicit resource selection does not depend on filename");
        Path layerTest =
                Files.createTempDirectory(Path.of("build"), "config-layers-").toAbsolutePath();
        Path account = layerTest.resolve("account.properties");
        Files.writeString(
                account,
                "config.parent="
                        + Path.of("config/deployments/kubernetes/eks-comparison.properties")
                                .toAbsolutePath()
                        + "\nspark.executor.memory=9g\n");
        Path site = layerTest.resolve("site.properties");
        Files.writeString(site, "config.parent=account.properties\n");
        Config inherited =
                Config.load(site)
                        .forEngine(Config.load(Path.of("config/engines/comet.properties")));
        check(
                inherited.get("spark.executor.memory").equals("9g"),
                "inherited local sizing is preserved");
        Path override = layerTest.resolve("override.properties");
        Files.writeString(
                override, "spark.executor.memory=11g\nspark.conf.spark.comet.enabled=false\n");
        Config last =
                Config.load(site)
                        .with("config.overrides", override.toString())
                        .forEngine(Config.load(Path.of("config/engines/comet.properties")));
        check(
                last.get("spark.executor.memory").equals("11g")
                        && last.get("spark.conf.spark.comet.enabled").equals("false"),
                "final overrides win");
        Path flattened = layerTest.resolve("job.properties");
        last.store(flattened);
        check(
                !Files.readString(flattened).contains("config.resources=")
                        && !Files.readString(flattened).contains("config.overrides="),
                "job configuration is flattened");
        check(
                Config.load(flattened).get("spark.executor.memory").equals("11g"),
                "flattened driver configuration reloads");
        RunProfiles parsed =
                RunProfiles.parse(
                        new String[] {
                            "plan",
                            "config/deployments/kubernetes/eks-comparison.properties",
                            "config/engines/comet.properties",
                            "--resources",
                            "config/resources/smoke",
                            "--strategy",
                            "binpack"
                        });
        Config selected = parsed.site().forEngine(Config.load(parsed.engines().get(0)));
        check(
                selected.integer("spark.executor.instances") == 1
                        && selected.get("benchmark.compactionStrategy").equals("binpack"),
                "explicit CLI composition");
        for (Path file : List.of(flattened, override, site, account)) Files.delete(file);
        Files.delete(layerTest);
        try (var presets = Files.list(Path.of("config/resources"))) {
            for (Path preset : presets.filter(Files::isDirectory).toList()) {
                try (var profiles = Files.list(preset)) {
                    for (Path allocation :
                            profiles.filter(
                                            f ->
                                                    f.toString().endsWith(".properties")
                                                            && !f.getFileName()
                                                                    .toString()
                                                                    .equals("common.properties"))
                                    .toList()) {
                        String name =
                                allocation.getFileName().toString().replace(".properties", "");
                        cluster.withResources(preset)
                                .forEngine(
                                        Config.load(
                                                Path.of("config/engines", name + ".properties")))
                                .validate();
                    }
                }
            }
        }
        try {
            cluster.withResources(Path.of("config/resources/emr"))
                    .forEngine(Config.load(Path.of("config/engines/quanton.properties")));
            throw new AssertionError("missing known-engine allocation was accepted");
        } catch (IllegalArgumentException expected) {
            check(
                    expected.getMessage().contains("No resource allocation"),
                    "missing allocation diagnostic");
        }
        System.out.println(
                "Runner self-test passed: inheritance, validation, manifests, JSON, catalog"
                        + " persistence");
    }
}

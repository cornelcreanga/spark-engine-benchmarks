package dev.sparkbench.comparison;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/** Offline checks. Planning must work without the native library on the launcher's classpath. */
final class GlutenTest {
    static void run(Path root) throws Exception {
        var resources = new Manifests("trial", "bench", "run", 7);
        var app = resources.spark("gluten");
        var spec = app.required("spec");
        var conf = spec.required("sparkConf");
        assert app.required("kind").asText().equals("SparkApplication");
        assert spec.required("image").asText().equals(Gluten.IMAGE);
        assert spec.required("sparkVersion").asText().equals("4.1.1");
        assert !Gluten.IMAGE.equals(Manifests.IMAGE);
        for (String engine : List.of("oss", "comet")) {
            var other = resources.spark(engine).required("spec");
            assert other.required("image").asText().equals(Manifests.IMAGE);
            assert other.required("sparkVersion").asText().equals(Manifests.VERSION);
        }
        assert spec.at("/executor/memory").asText().equals("4g");
        assert spec.at("/executor/memoryOverhead").asText().equals("3g");
        assert spec.at("/executor/cores").asInt() == 7;
        assert conf.required("spark.memory.offHeap.size").asText().equals("8g");
        assert conf.required("spark.sql.ansi.enabled").asText().equals("false");
        assert conf.required("spark.plugins").asText().equals("org.apache.gluten.GlutenPlugin");
        assert conf.required("spark.shuffle.manager").asText().endsWith(".ColumnarShuffleManager");
        assert conf.required("spark.kubernetes.node.selector.kubernetes.io/arch")
                .asText()
                .equals("amd64");
        for (String key : Gluten.CACHE_KEYS) assert conf.required(key).asText().equals("false");
        for (String role : List.of("driver", "executor")) {
            assert spec.at("/" + role + "/labels/benchmark-run").asText().equals("trial");
            assert conf.required("spark." + role + ".extraClassPath")
                    .asText()
                    .equals("/opt/lake-comparison/gluten.jar:/opt/lake-comparison/iceberg.jar");
            assert conf.required("spark." + role + ".extraJavaOptions")
                    .asText()
                    .contains("-Dio.netty.tryReflectionSetAccessible=true");
        }
        assert !resources.spark("oss").toString().contains("gluten");
        Gluten.checkPlatform("amd64");
        try {
            Gluten.checkPlatform("aarch64");
            throw new AssertionError("Accepted unsupported architecture");
        } catch (IllegalArgumentException expected) {
        }
        Path damaged = Files.writeString(root.resolve("damaged.jar"), "damaged");
        try {
            Artifacts.verify(damaged, "0".repeat(128));
            throw new AssertionError("Accepted incorrect checksum");
        } catch (IllegalArgumentException expected) {
        }
    }
}

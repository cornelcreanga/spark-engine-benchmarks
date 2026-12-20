package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.List;

/** Spark 4.1 release. The Spark 4.0 compaction image uses a separate Gluten bundle. */
final class Gluten {
    private Gluten() {}

    static final String VERSION = "1.8.0", ICEBERG = "1.11.0";
    // Q32 exercises KeyGroupedPartitioning.copy, whose signature differs in Spark 4.1.4.
    static final String SPARK = "4.1.1";
    static final String IMAGE =
            "apache/spark@sha256:0d4eebff1893f01a24ba1a45c3ee12705264ea5030aef9155547f7062ede0387";
    private static final String PLUGIN = "org.apache.gluten.GlutenPlugin";
    private static final String VELOX = "spark.gluten.sql.columnar.backend.velox.";
    static final List<String> CACHE_KEYS =
            List.of(
                    VELOX + "cacheEnabled",
                    VELOX + "fileHandleCacheEnabled",
                    "spark.gluten.sql.columnar.tableCache");

    static void configure(ObjectNode conf) {
        String path = RUNTIME + "/gluten.jar:" + RUNTIME + "/iceberg.jar";
        conf.put("spark.plugins", PLUGIN)
                .put(
                        "spark.shuffle.manager",
                        "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
                // This release falls back to Spark for every operator with ANSI mode enabled.
                .put("spark.sql.ansi.enabled", "false")
                .put("spark.memory.offHeap.enabled", "true")
                .put("spark.memory.offHeap.size", "8g")
                .put("spark.gluten.sql.columnar.fallback.reporter.enabled", "true")
                .put("spark.gluten.sql.columnar.shuffle.codec", "zstd")
                .put(VELOX + "spillCompressionCodec", "zstd")
                .put("spark.kubernetes.node.selector.kubernetes.io/arch", "amd64")
                .put("spark.kubernetes.node.selector.kubernetes.io/os", "linux");
        for (String key : CACHE_KEYS) conf.put(key, "false");
        for (String role : List.of("driver", "executor")) {
            conf.put("spark." + role + ".extraClassPath", path);
            // Gluten uses Netty direct buffers when deserializing native shuffle batches.
            conf.put(
                    "spark." + role + ".extraJavaOptions",
                    "-Dio.netty.tryReflectionSetAccessible=true");
        }
    }

    static void checkPlatform(String arch) {
        require(
                arch.equals("amd64") || arch.equals("x86_64"),
                "Gluten requires Linux amd64 Minikube nodes");
    }

    static void recordRuntime(ObjectNode runtime, String plugins, String ansi) throws Exception {
        require(List.of(plugins.split(",")).contains(PLUGIN), "Gluten plugin missing");
        require("false".equals(ansi), "Gluten requires ANSI off for native execution");
        require(ICEBERG.equals(runtime.required("iceberg").asText()), "Gluten Iceberg mismatch");
        // Resolve release metadata only on the driver. The launcher never loads native libraries.
        Class<?> build = Class.forName("org.apache.gluten.GlutenBuildInfo");
        String version = (String) build.getMethod("VERSION").invoke(null);
        String revision = (String) build.getMethod("VELOX_REVISION").invoke(null);
        String compiledSpark = (String) build.getMethod("SPARK_COMPILE_VERSION").invoke(null);
        require(VERSION.equals(version) && !revision.isBlank(), "Unexpected Gluten/Velox build");
        require(
                SPARK.equals(compiledSpark) && SPARK.equals(runtime.required("spark").asText()),
                "Gluten requires its compile-time Spark version " + SPARK);
        runtime.put("glutenVersion", version)
                .put("glutenCompiledSpark", compiledSpark)
                .put("veloxRevision", revision)
                .put("ansi", ansi)
                .put("nativeCache", "disabled-by-configuration");
    }
}

package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.require;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;

final class Artifacts {
    private static final String ICEBERG_SUM =
            "ac1e2cb00970309f0c6bf241fabf334aef373c1f3e3b443181d429d5f2c0903a"
                    + "ce47df9cfc1d55c95807a096cf405ae0a8868831b9e9eb5696dfdb6380587f38";
    private static final String COMET_SUM =
            "53b6fefff731bdb5d5e95e7428197d3ff611153bfa9850432643a5872082f1e4"
                    + "04ba8f330b24c8c02c7f625fb1ccb548d7c7144060d8080321522f2d8f5204ee";
    private static final String GLUTEN_SUM =
            "9bfd5207b1a2c323311abe43df87d804bb63d5e9415b2e99c4b08b7b288d49f4"
                    + "fe7c12c618c14d7521db78cfea32daa28e0c3758f60e4218f0f5e82fcc79447e";
    private static final String GLUTEN_ICEBERG_SUM =
            "f4620bb2d20777146a769a8a939a5bed658e1d5708b6a5155e1f6e831c0bfd29"
                    + "bd1f82618dc59bc0f30399ffcb03add3e66656286692dc6c2be94e4e1f4e7479";

    static void stage(String engine, Path runtime) throws Exception {
        if (engine.equals("flink")) {
            Path jars = Path.of("flink-sql/build/runtime");
            require(
                    Files.isRegularFile(jars.resolve("flink-runtime-" + FlinkSql.VERSION + ".jar"))
                            && Files.isRegularFile(
                                    jars.resolve(
                                            FlinkSql.CONNECTOR + "-" + FlinkSql.ICEBERG + ".jar")),
                    "Run ./gradlew :flink-sql:stageRuntime first");
            var manifest = FilesJson.object();
            try (var files = Files.list(jars)) {
                for (Path jar : files.sorted().toList()) {
                    String name = jar.getFileName().toString();
                    require(
                            name.endsWith(".jar") && Files.isRegularFile(jar),
                            "Invalid Flink runtime");
                    Path dest = Files.copy(jar, runtime.resolve(name));
                    manifest.put(name, checksum(dest));
                }
            }
            FilesJson.write(runtime.resolve("dependencies.json"), manifest);
            return;
        }
        Files.copy(
                Path.of("comparison/build/libs/comparison.jar"), runtime.resolve("comparison.jar"));
        if (engine.equals("trino") || engine.equals("lakeserve")) return;
        Files.copy(
                Path.of("jobs/spark40/build/libs/spark-bench-jobs-spark40.jar"),
                runtime.resolve("jobs.jar"));
        if (engine.equals("quanton")) return;
        boolean gluten = engine.equals("gluten");
        if (gluten) {
            Path bundle =
                    Path.of(
                            "build/engine-jars/gluten-spark4.1",
                            "gluten-velox-bundle-spark4.1_2.13-linux_amd64-"
                                    + Gluten.VERSION
                                    + ".jar");
            require(Files.isRegularFile(bundle), "Run ./gradlew glutenJars41 first");
            Path jar = Files.copy(bundle, runtime.resolve("gluten.jar"));
            verify(jar, GLUTEN_SUM);
        }
        copy(
                "iceberg",
                "iceberg-spark-runtime-4.1_2.13",
                gluten ? Gluten.ICEBERG : "1.12.0",
                gluten ? GLUTEN_ICEBERG_SUM : ICEBERG_SUM,
                runtime.resolve("iceberg.jar"));
        if (engine.equals("comet"))
            copy(
                    "datafusion",
                    "comet-spark-spark4.1_2.13",
                    "1.2.0",
                    COMET_SUM,
                    runtime.resolve("comet.jar"));
    }

    private static void copy(
            String group, String artifact, String version, String sum, Path destination)
            throws Exception {
        String jar = artifact + "-" + version + ".jar";
        Path cache = Path.of("build/analytics-runtime", jar);
        for (String dir : List.of("analytics-runtime", "cdc-runtime", "minikube-prototype")) {
            Path path = Path.of("build", dir, jar);
            if (Files.isRegularFile(path)) {
                Files.copy(path, destination);
                break;
            }
        }
        boolean download = !Files.exists(destination);
        if (download) {
            URI uri =
                    URI.create(
                            "https://repo.maven.apache.org/maven2/org/apache/"
                                    + group
                                    + "/"
                                    + artifact
                                    + "/"
                                    + version
                                    + "/"
                                    + jar);
            var response =
                    HttpClient.newHttpClient()
                            .send(
                                    HttpRequest.newBuilder(uri)
                                            .timeout(Duration.ofMinutes(2))
                                            .build(),
                                    HttpResponse.BodyHandlers.ofFile(destination));
            require(response.statusCode() == 200, "Missing runtime artifact");
        }
        verify(destination, sum);
        if (download) {
            Files.createDirectories(cache.getParent());
            Files.copy(destination, cache);
        }
    }

    static void verify(Path destination, String sum) throws Exception {
        require(
                checksum(destination).equals(sum),
                "Runtime checksum mismatch for " + destination.getFileName());
    }

    private static String checksum(Path destination) throws Exception {
        var digest = MessageDigest.getInstance("SHA-512");
        try (InputStream input = new DigestInputStream(Files.newInputStream(destination), digest)) {
            input.transferTo(OutputStream.nullOutputStream());
        }
        return HexFormat.of().formatHex(digest.digest());
    }
}

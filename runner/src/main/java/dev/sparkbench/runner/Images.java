package dev.sparkbench.runner;

import dev.sparkbench.core.Config;

import java.nio.file.*;
import java.util.*;

final class Images {
    /**
     * The pushed image name: optional {@code image.registry} (for example an ECR URI) +
     * engine.image.
     */
    static String reference(Config c) {
        if (Quanton.enabled(c) && !c.flag("image.useRegistry")) return c.get("engine.image");
        String registry = c.get("image.registry", "");
        if (!registry.isEmpty() && !registry.matches("[a-z0-9.-]+(:[0-9]+)?(/[a-z0-9._-]+)*/")) {
            throw new IllegalArgumentException(
                    "image.registry must be a registry path ending in /");
        }
        return registry + c.get("engine.image");
    }

    static Path prepare(Config c) throws Exception {
        if (Quanton.enabled(c))
            throw new IllegalArgumentException(
                    "Quanton uses the vendor-managed image; build the OSS control image and"
                            + " bootstrap its operator instead");
        Path dir = Path.of("build/images", c.get("engine.name"));
        Files.createDirectories(dir);
        Files.copy(
                Path.of(
                        c.get(
                                "image.jobsJar",
                                "jobs/spark40/build/libs/spark-bench-jobs-spark40.jar")),
                dir.resolve("spark-bench-jobs.jar"),
                StandardCopyOption.REPLACE_EXISTING);
        // Isolate copied assets from the Dockerfile so custom snippets have a stable build context.
        Path extras = dir.resolve("extras");
        if (Files.exists(extras)) {
            try (var paths = Files.walk(extras)) {
                for (Path p : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(p);
                }
            }
        }
        Files.createDirectories(extras);
        if (c.all().containsKey("image.extraJarsDir")) {
            Path jarsDir = Path.of(c.get("image.extraJarsDir"));
            if (!Files.isDirectory(jarsDir)) {
                throw new IllegalArgumentException(
                        "Missing image.extraJarsDir " + jarsDir + c.get("image.extraJarsHint", ""));
            }
            try (var jars = Files.list(jarsDir)) {
                for (Path jar : jars.filter(p -> p.toString().endsWith(".jar")).toList()) {
                    Files.copy(jar, extras.resolve(jar.getFileName()));
                }
            }
        }
        String base = c.get("image.base");
        if (!base.matches("[a-zA-Z0-9_./:@-]+")) {
            throw new IllegalArgumentException("Invalid base image");
        }
        String repository = c.get("image.mavenRepository", "https://repo.maven.apache.org/maven2/");
        if (!repository.matches("https?://[A-Za-z0-9_./:-]+/")) {
            throw new IllegalArgumentException(
                    "image.mavenRepository must be an http(s) URL ending in /");
        }
        String version = c.get("image.icebergVersion"),
                line = c.get("image.sparkLine"),
                scala = c.get("image.scalaBinary");
        StringBuilder docker = new StringBuilder("FROM " + base + "\nUSER root\n");
        List<String> artifacts =
                new ArrayList<>(
                        List.of(
                                "iceberg-spark-runtime-" + line + "_" + scala,
                                "iceberg-aws-bundle"));
        if (c.get("storage.backend", "").equals("gcs")) {
            artifacts.add("iceberg-gcp-bundle");
        }
        for (String artifact : artifacts) {
            String file = artifact + "-" + version + ".jar";
            docker.append("ADD --chown=185:0 " + repository + "org/apache/iceberg/")
                    .append(artifact)
                    .append('/')
                    .append(version)
                    .append('/')
                    .append(file)
                    .append(" /opt/spark/jars/")
                    .append(file)
                    .append('\n');
        }
        // Explicit extra coordinates; include transitive JARs here or in extraJarsDir.
        for (String coordinate : c.get("image.mavenCoordinates", "").split(",")) {
            if (!coordinate.isBlank()) {
                String[] parts = coordinate.trim().split(":");
                if (parts.length != 3 || !coordinate.matches("[A-Za-z0-9_.:-]+")) {
                    throw new IllegalArgumentException(
                            "Expected group:artifact:version: " + coordinate);
                }
                docker.append("ADD --chown=185:0 ")
                        .append(repository)
                        .append(parts[0].replace('.', '/'))
                        .append('/')
                        .append(parts[1])
                        .append('/')
                        .append(parts[2])
                        .append('/')
                        .append(parts[1])
                        .append('-')
                        .append(parts[2])
                        .append(".jar /opt/spark/jars/\n");
            }
        }
        docker.append(
                "COPY --chown=185:0 extras/ /opt/spark/jars/\n"
                        + "COPY --chown=185:0 spark-bench-jobs.jar"
                        + " /opt/spark/bench/spark-bench-jobs.jar\n");
        StringBuilder defaults = new StringBuilder();
        c.prefix("spark.conf.")
                .forEach((k, v) -> defaults.append(k).append(' ').append(v).append('\n'));
        Files.writeString(dir.resolve("spark-defaults.conf"), defaults);
        docker.append(
                "COPY --chown=185:0 spark-defaults.conf /opt/spark/conf/spark-defaults.conf\n");
        if (Boolean.parseBoolean(c.get("image.prepareEventLogDirectory", "true"))) {
            docker.append("RUN mkdir -p /tmp/spark-events && chmod 1777 /tmp/spark-events\n");
        }
        if (c.all().containsKey("image.extraDockerfile")) {
            docker.append(Files.readString(Path.of(c.get("image.extraDockerfile")))).append('\n');
        }
        docker.append("USER 185\n");
        Files.writeString(dir.resolve("Dockerfile"), docker);
        return dir;
    }

    static void build(Config c) throws Exception {
        String platform = c.get("image.platform", "");
        if (!platform.isEmpty() && !platform.matches("linux/(amd64|arm64)")) {
            throw new IllegalArgumentException("image.platform must be linux/amd64 or linux/arm64");
        }
        Path dir = prepare(c);
        List<String> build = new ArrayList<>(List.of("docker", "build"));
        if (!platform.isEmpty()) {
            build.addAll(List.of("--platform", platform));
        }
        build.addAll(List.of("-t", reference(c), dir.toString()));
        System.out.print(Commands.run(build, 3600));
        Files.writeString(
                dir.resolve("image-inspect.json"),
                Commands.run(List.of("docker", "image", "inspect", reference(c))));
        if (c.flag("image.push")) {
            System.out.print(Commands.run(List.of("docker", "push", reference(c)), 3600));
        }
    }
}

package dev.sparkbench.runner;

import dev.sparkbench.core.Config;

import java.net.URI;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;

/** Quanton jobs use a vendor image and a content-addressed application JAR in S3. */
final class Quanton {
    static final String RESOURCE = "quantonsparkapplication";

    static boolean enabled(Config c) {
        return c.get("engine.operator", "spark").equals("quanton");
    }

    static Path jar(Config c) {
        String defaultJar =
                c.get("spark.version").startsWith("3.5.")
                        ? "jobs/spark35/build/libs/spark-bench-jobs-spark35.jar"
                        : "jobs/spark40/build/libs/spark-bench-jobs-spark40.jar";
        Path path = Path.of(c.get("quanton.jarPath", defaultJar));
        if (!Files.isRegularFile(path)) {
            throw new IllegalArgumentException(
                    "Missing Quanton application JAR: " + path + "; run scripts/bench to build it");
        }
        return path;
    }

    static String jobUri(Config c) throws Exception {
        String prefix =
                c.get("quanton.jobsUri", c.get("catalog.warehouse") + "/.sparkbench/jobs")
                        .replaceAll("/+$", "");
        URI uri = URI.create(prefix);
        if (!"s3".equals(uri.getScheme())
                || uri.getHost() == null
                || uri.getQuery() != null
                || uri.getFragment() != null
                || uri.getUserInfo() != null
                || uri.getPort() != -1) {
            throw new IllegalArgumentException(
                    "quanton.jobsUri must be an s3://bucket/prefix URI (set it explicitly for"
                            + " Glue)");
        }
        String hash =
                HexFormat.of()
                        .formatHex(
                                MessageDigest.getInstance("SHA-256")
                                        .digest(Files.readAllBytes(jar(c))));
        return prefix + "/spark-bench-jobs-" + hash + ".jar";
    }

    static void stage(Config c, String uri) throws Exception {
        System.out.print(
                Commands.run(
                        List.of(
                                "aws",
                                "--region",
                                c.get("s3.region"),
                                "s3",
                                "cp",
                                jar(c).toString(),
                                uri,
                                "--only-show-errors"),
                        600));
    }

    /** Mutable identity preserves the discovered child even when submission subsequently fails. */
    static final class Submission {
        final String parent;
        String child;

        Submission(String name) {
            parent = name;
            child = name;
        }

        void await(Config c, Suite suite) throws Exception {
            long timeout = Long.parseLong(c.get("quanton.submissionTimeoutSeconds", "300"));
            long deadline = System.nanoTime() + timeout * 1_000_000_000L;
            while (true) {
                String[] status =
                        suite.kubectlStdout(
                                        60,
                                        "get",
                                        RESOURCE,
                                        parent,
                                        "-o",
                                        "jsonpath={.status.phase}{'|'}{.status.sparkApplicationName}")
                                .trim()
                                .split("\\|", -1);
                if (status.length > 1) rememberChild(status[1]);
                if (Set.of("failed", "canceled", "cancelled", "submissionfailed")
                        .contains(status[0].toLowerCase(Locale.ROOT))) {
                    throw new IllegalStateException(
                            "Quanton submission " + parent + " ended with " + status[0]);
                }
                if (status.length > 1 && !status[1].isBlank()) return;
                if (System.nanoTime() >= deadline)
                    throw new IllegalStateException(
                            "Timed out awaiting Quanton child for " + parent);
                Thread.sleep(1000);
            }
        }

        private void rememberChild(String value) {
            if (value.isBlank()) return;
            if (!value.matches("[a-z0-9][a-z0-9.-]{0,251}[a-z0-9]|[a-z0-9]")) {
                throw new IllegalStateException("Invalid Quanton child application name");
            }
            child = value;
        }

        void stop(Suite suite) throws Exception {
            Exception failure = null;
            // An apply request can fail after the API server accepted it. Discover any
            // reported child before removing the parent, including submission failures.
            try {
                rememberChild(
                        suite.kubectlStdout(
                                        60,
                                        "get",
                                        RESOURCE,
                                        parent,
                                        "--ignore-not-found=true",
                                        "-o",
                                        "jsonpath={.status.sparkApplicationName}")
                                .trim());
            } catch (Exception e) {
                failure =
                        e; // Cleanup still runs, but restoration requires proven identity/deletion.
            }
            // Stop the reconciling parent first; still attempt child cleanup if parent deletion
            // fails.
            for (List<String> command :
                    List.of(
                            List.of(
                                    "delete",
                                    RESOURCE,
                                    parent,
                                    "--ignore-not-found=true",
                                    "--cascade=foreground",
                                    "--wait=true",
                                    "--timeout=120s"),
                            List.of(
                                    "delete",
                                    "sparkapplication",
                                    child,
                                    "--ignore-not-found=true",
                                    "--cascade=foreground",
                                    "--wait=true",
                                    "--timeout=120s"),
                            List.of(
                                    "wait",
                                    "--for=delete",
                                    "pod",
                                    "-l",
                                    "sparkoperator.k8s.io/app-name=" + child,
                                    "--timeout=120s"))) {
                try {
                    suite.kubectl(150, command.toArray(String[]::new));
                } catch (Exception e) {
                    if (failure == null) failure = e;
                    else failure.addSuppressed(e);
                }
            }
            if (failure != null) throw failure;
        }
    }
}

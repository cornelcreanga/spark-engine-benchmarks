package dev.sparkbench.core;

import java.io.*;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;

public final class Config implements Serializable {
    private final TreeMap<String, String> values = new TreeMap<>();

    /** Calibration profile path; its content is embedded under CALIBRATION_JSON when loaded. */
    public static final String CALIBRATION = "dataset.calibration";

    public static final String CALIBRATION_JSON = "dataset.calibration.json";

    public static Config load(Path path) throws IOException {
        Config c = load(path, new HashSet<>());
        // Embed the profile once on the workstation, so job.properties carries it to the driver.
        if (c.values.containsKey(CALIBRATION) && !c.values.containsKey(CALIBRATION_JSON)) {
            String json = Files.readString(Path.of(c.values.get(CALIBRATION)));
            c.values.put(CALIBRATION_JSON, json.replaceAll("\\s*\\n\\s*", ""));
        }
        return c;
    }

    private static Config load(Path path, Set<Path> seen) throws IOException {
        path = path.toAbsolutePath().normalize();
        if (!seen.add(path)) {
            throw new IllegalArgumentException("Cyclic config inheritance: " + path);
        }
        Properties p = new Properties();
        try (Reader in = Files.newBufferedReader(path)) {
            p.load(in);
        }
        Config c =
                p.containsKey("config.parent")
                        ? load(path.resolveSibling(p.getProperty("config.parent")), seen)
                        : new Config();
        if (p.containsKey("config.includes")) {
            for (String include : p.getProperty("config.includes").split(",")) {
                c = c.overlay(load(path.resolveSibling(include.trim()), seen));
            }
        }
        Config merged = c;
        Path file = path;
        p.forEach(
                (k, v) -> {
                    if (!k.equals("config.parent") && !k.equals("config.includes")) {
                        String value = v.toString().trim();
                        // Profile paths resolve against the file that names them.
                        if (k.equals(CALIBRATION) && !value.isEmpty()) {
                            value = file.resolveSibling(value).normalize().toString();
                        }
                        merged.values.put(k.toString(), value);
                    }
                });
        seen.remove(path);
        return merged;
    }

    public Config overlay(Config other) {
        Config c = new Config();
        c.values.putAll(values);
        c.values.putAll(other.values);
        return c;
    }

    public Config with(String key, String value) {
        Config copy = new Config();
        copy.values.putAll(values);
        copy.values.put(key, value);
        return copy;
    }

    public static String sha256(String text) {
        try {
            return HexFormat.of()
                    .formatHex(
                            java.security.MessageDigest.getInstance("SHA-256")
                                    .digest(text.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public boolean calibrated() {
        return values.containsKey(CALIBRATION_JSON);
    }

    public String get(String key) {
        String s = values.get(key);
        if (s == null || s.isBlank()) {
            throw new IllegalArgumentException("Missing config: " + key);
        }
        return s;
    }

    public String get(String key, String fallback) {
        return values.getOrDefault(key, fallback);
    }

    public long number(String key) {
        return Long.parseLong(get(key));
    }

    public int integer(String key) {
        return Math.toIntExact(number(key));
    }

    public double decimal(String key) {
        return Double.parseDouble(get(key));
    }

    public boolean flag(String key) {
        return Boolean.parseBoolean(get(key, "false"));
    }

    public SortedMap<String, String> all() {
        return Collections.unmodifiableSortedMap(values);
    }

    public SortedMap<String, String> prefix(String prefix) {
        SortedMap<String, String> out = new TreeMap<>();
        values.forEach(
                (k, v) -> {
                    if (k.startsWith(prefix)) {
                        out.put(k.substring(prefix.length()), v);
                    }
                });
        return out;
    }

    public void store(Path path) throws IOException {
        Files.createDirectories(path.toAbsolutePath().getParent());
        Properties p = new Properties();
        p.putAll(values);
        try (Writer out = Files.newBufferedWriter(path)) {
            p.store(out, "Spark benchmark effective configuration");
        }
    }

    public String table() {
        return identifier(get("catalog.name"))
                + "."
                + identifier(get("catalog.namespace"))
                + "."
                + identifier(get("catalog.table"));
    }

    public String shortTable() {
        return get("catalog.namespace") + "." + get("catalog.table");
    }

    public static String identifier(String s) {
        if (!s.matches("[A-Za-z_][A-Za-z0-9_]*")) {
            throw new IllegalArgumentException("Invalid SQL identifier: " + s);
        }
        return s;
    }

    public static String literal(String s) {
        return "'" + s.replace("'", "''") + "'";
    }

    public double[] weights(String key, int count) {
        String[] items = get(key).split(",");
        if (items.length != count) {
            throw new IllegalArgumentException(key + " needs " + count + " weights");
        }
        double[] weights = Arrays.stream(items).mapToDouble(Double::parseDouble).toArray();
        if (Arrays.stream(weights).anyMatch(w -> !Double.isFinite(w) || w <= 0)) {
            throw new IllegalArgumentException(key + " weights must be positive");
        }
        return weights;
    }

    /** The runner deploys an Iceberg REST catalog in the benchmark namespace. */
    public boolean inClusterCatalog() {
        return get("catalog.service", "none").equals("rest-fixture");
    }

    public boolean validationEnabled() {
        return Boolean.parseBoolean(get("validation.enabled", "true"));
    }

    /** Validates a deployable configuration: the workload plus storage and catalog. */
    public void validate() {
        validateWorkload();
        if (!Set.of("s3", "gcs").contains(get("storage.backend", ""))) {
            throw new IllegalArgumentException("storage.backend must be s3 or gcs");
        }
        if (!Set.of("none", "rest-fixture").contains(get("catalog.service", "none"))) {
            throw new IllegalArgumentException("catalog.service must be none or rest-fixture");
        }
        if (inClusterCatalog()) {
            String scheme = java.net.URI.create(get("catalog.warehouse", "")).getScheme();
            if (!(get("storage.backend").equals("gcs") ? "gs" : "s3").equals(scheme)) {
                throw new IllegalArgumentException(
                        "With catalog.service=rest-fixture, catalog.warehouse must be an s3:// or"
                                + " gs:// location matching storage.backend");
            }
        } else if (!all().containsKey("catalog.uri")) {
            throw new IllegalArgumentException(
                    "Set catalog.uri (external REST catalog) or catalog.service=rest-fixture");
        }
    }

    /**
     * Validates the dataset, compaction, and resource contract only; local Spark tests configure
     * their own catalog.
     */
    public void validateWorkload() {
        table();
        if (!calibrated()) {
            throw new IllegalArgumentException(
                    "dataset.calibration must name a calibration profile (sessions are generated"
                            + " from its statistics)");
        }
        if (!Set.of("sort", "binpack").contains(get("benchmark.compactionStrategy", "sort"))) {
            throw new IllegalArgumentException(
                    "benchmark.compactionStrategy must be sort or binpack");
        }
        if (!Set.of("true", "false").contains(get("validation.enabled", "true"))) {
            throw new IllegalArgumentException("validation.enabled must be true or false");
        }
        if (values.containsKey("image.icebergVersion")
                && !Set.of("1.10.0", "1.11.0", "1.12.0").contains(get("image.icebergVersion"))) {
            throw new IllegalArgumentException(
                    "Supported Iceberg runtimes: 1.10.0 (Gluten), 1.11.0, and 1.12.0");
        }
        if (values.containsKey("image.sparkLine")
                && !get("spark.version").startsWith(get("image.sparkLine") + ".")) {
            throw new IllegalArgumentException("spark.version and image.sparkLine must agree");
        }
        for (String k :
                List.of(
                        "dataset.targetBytes",
                        "dataset.fileBytes",
                        "dataset.payloadBytes",
                        "dataset.buckets",
                        "dataset.customers",
                        "dataset.systemsPerCustomer",
                        "dataset.partitions",
                        "dataset.calibrationRows",
                        "dataset.maxBatchRows",
                        "dataset.maxBatches",
                        "spark.driver.cores",
                        "spark.executor.instances",
                        "spark.executor.cores",
                        "spark.timeoutSeconds",
                        "benchmark.repetitions")) {
            if (number(k) <= 0) {
                throw new IllegalArgumentException(k + " must be positive");
            }
        }
        if (values.containsKey("dataset.minBatches") && number("dataset.minBatches") <= 0) {
            throw new IllegalArgumentException("dataset.minBatches must be positive");
        }
        if (values.containsKey("dataset.sessions") && number("dataset.sessions") <= 0) {
            throw new IllegalArgumentException("dataset.sessions must be positive");
        }
        if (!Set.of("true", "false").contains(get("dataset.includeAttributes", "true"))) {
            throw new IllegalArgumentException("dataset.includeAttributes must be true or false");
        }
        if (integer("dataset.customers") < integer("dataset.buckets")) {
            throw new IllegalArgumentException("Need at least one customer per bucket");
        }
        if (integer("dataset.payloadBytes") < 512) {
            throw new IllegalArgumentException("payloadBytes must be >= 512");
        }
        double tolerance = decimal("dataset.sizeTolerance");
        if (!(tolerance > 0 && tolerance < 1)) {
            throw new IllegalArgumentException("sizeTolerance must be in (0,1)");
        }
        if (!(decimal("dataset.bucketSkew") >= 1)
                || !Double.isFinite(decimal("dataset.bucketSkew"))) {
            throw new IllegalArgumentException("bucketSkew must be finite and >= 1");
        }
        if (!Instant.parse(get("dataset.hour"))
                .equals(
                        Instant.parse(get("dataset.hour"))
                                .truncatedTo(java.time.temporal.ChronoUnit.HOURS))) {
            throw new IllegalArgumentException("dataset.hour must be an exact UTC hour");
        }
        if (integer("dataset.ocsf.topLevelFields") <= 0) {
            throw new IllegalArgumentException("Need OCSF fields");
        }
        for (String key :
                List.of(
                        "dataset.ocsf.optionalFieldProbability",
                        "dataset.ocsf.recommendedFieldProbability")) {
            double probability = decimal(key);
            if (!Double.isFinite(probability) || probability < 0 || probability > 1) {
                throw new IllegalArgumentException("Invalid " + key);
            }
        }
        if (values.containsKey("dataset.bucketWeights")) {
            weights("dataset.bucketWeights", integer("dataset.buckets"));
        }
        for (String k :
                List.of(
                        "target-file-size-bytes",
                        "min-input-files",
                        "max-file-group-size-bytes",
                        "max-concurrent-file-group-rewrites",
                        "partial-progress.max-commits")) {
            if (Long.parseLong(get("compaction." + k)) <= 0) {
                throw new IllegalArgumentException("Invalid compaction." + k);
            }
        }
        for (String k : List.of("k8s.namespace", "engine.name")) {
            if (values.containsKey(k) && !get(k).matches("[a-z][a-z0-9-]{0,39}")) {
                throw new IllegalArgumentException("Invalid name: " + k);
            }
        }
    }
}

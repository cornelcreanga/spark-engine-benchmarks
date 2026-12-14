package dev.sparkbench.core;

import java.io.*;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;

public final class Config implements Serializable {
    private final TreeMap<String, String> values = new TreeMap<>();
    // Explicit sizing assignments from site/local layers, excluding preset defaults.
    private final TreeMap<String, String> resourceOverrides = new TreeMap<>();
    private boolean forcedResources;

    public static boolean resourceKey(String key) {
        return key.matches(
                        "spark\\.(driver\\.(cores|memory|memoryOverhead)|executor\\.(instances|cores|memory|memoryOverhead)|shufflePartitions)")
                || key.matches(
                        "spark\\.conf\\.spark\\.(memory\\.offHeap\\.(enabled|size)|quanton\\.executor\\.offHeapRatio|kubernetes\\.(driver|executor)\\.(request|limit)\\.cores|scheduler\\.(minRegisteredResourcesRatio|maxRegisteredResourcesWaitingTime))");
    }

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
        if (p.containsKey("config.workload")) {
            c = c.overlay(load(path.resolveSibling(p.getProperty("config.workload")), seen));
        }
        if (p.containsKey("config.resources")) {
            TreeMap<String, String> explicit = new TreeMap<>(c.resourceOverrides);
            Path common =
                    path.resolveSibling(p.getProperty("config.resources"))
                            .resolve("common.properties");
            c = c.overlay(load(common, seen));
            c.values.putAll(explicit);
            c.resourceOverrides.clear();
            c.resourceOverrides.putAll(explicit);
        }
        Config merged = c;
        Path file = path;
        p.forEach(
                (k, v) -> {
                    if (!k.equals("config.parent") && !k.equals("config.includes")) {
                        String value = v.toString().trim();
                        // Profile paths resolve against the file that names them.
                        if ((k.equals(CALIBRATION)
                                        || k.equals("config.workload")
                                        || k.equals("config.resources")
                                        || k.equals("config.overrides"))
                                && !value.isEmpty()) {
                            value = file.resolveSibling(value).normalize().toString();
                        }
                        merged.values.put(k.toString(), value);
                        if (resourceKey(k.toString()))
                            merged.resourceOverrides.put(k.toString(), value);
                    }
                });
        seen.remove(path);
        return merged;
    }

    public Config overlay(Config other) {
        Config c = new Config();
        c.values.putAll(values);
        c.values.putAll(other.values);
        c.resourceOverrides.putAll(resourceOverrides);
        c.resourceOverrides.putAll(other.resourceOverrides);
        c.forcedResources = forcedResources || other.forcedResources;
        return c;
    }

    public Config with(String key, String value) {
        Config copy = new Config();
        copy.values.putAll(values);
        copy.values.put(key, value);
        copy.resourceOverrides.putAll(resourceOverrides);
        if (resourceKey(key)) copy.resourceOverrides.put(key, value);
        copy.forcedResources = forcedResources;
        return copy;
    }

    /**
     * Resolve runtime, preset and explicit sizing without allowing defaults to hide local choices.
     */
    public Config forEngine(Config engine) throws IOException {
        Config result = overlay(engine);
        String preset =
                forcedResources
                        ? get("config.resources")
                        : engine.get(
                                "config.resources",
                                get("config.resources", "config/resources/default"));
        Path directory = Path.of(preset);
        Config allocation = load(directory.resolve("common.properties"));
        Path specific = directory.resolve(engine.get("engine.name") + ".properties");
        if (Files.isRegularFile(specific)) allocation = allocation.overlay(load(specific));
        else if (Set.of("oss", "comet", "gluten", "quanton").contains(engine.get("engine.name"))) {
            throw new IllegalArgumentException(
                    "No resource allocation for " + engine.get("engine.name") + " in " + directory);
        }
        result = result.overlay(allocation);
        result.values.put("config.resources", directory.toString());
        result.values.putAll(engine.resourceOverrides);
        result.values.putAll(resourceOverrides);
        if (values.containsKey("config.overrides"))
            result = result.overlay(load(Path.of(get("config.overrides"))));
        return result;
    }

    public Config withResources(Path directory) {
        Config c = with("config.resources", directory.toAbsolutePath().normalize().toString());
        c.forcedResources = true;
        return c;
    }

    public Config withWorkload(Path file) throws IOException {
        return overlay(load(file));
    }

    public static String sha256(String text) {
        try {
            return HexFormat.of()
                    .formatHex(
                            java.security.MessageDigest.getInstance("SHA-256")
                                    .digest(
                                            text.getBytes(
                                                    java.nio.charset.StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public boolean calibrated() {
        return values.containsKey(CALIBRATION_JSON);
    }

    public boolean customerPartitioning() {
        return switch (get("dataset.partitioning", "hour-customer-eventtype")) {
            case "customer" -> true;
            case "hour-customer-eventtype" -> false;
            default -> throw new IllegalArgumentException("Invalid dataset.partitioning");
        };
    }

    /** Shared by sort compaction and the Spark SELECT preparation paths. */
    public String eventSortOrder() {
        return "eventtype ASC NULLS FIRST, cid ASC NULLS FIRST, sid ASC NULLS FIRST"
                + (customerPartitioning() ? ", eventtime ASC NULLS FIRST" : "");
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
        // Job properties are flattened; the driver must not reopen workstation-only profiles.
        p.remove("config.workload");
        p.remove("config.resources");
        p.remove("config.overrides");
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
        if (!Set.of("spark", "quanton").contains(get("engine.operator", "spark"))) {
            throw new IllegalArgumentException("engine.operator must be spark or quanton");
        }
        if (get("engine.operator", "spark").equals("quanton")) {
            if (!get("storage.backend").equals("s3")
                    || !(get("spark.version").startsWith("3.5.")
                            || get("spark.version").startsWith("4.1."))) {
                throw new IllegalArgumentException(
                        "Quanton adapter requires S3 and a vendor Spark 3.5 or 4.1 runtime");
            }
            String platform = get("image.platform", "linux/amd64");
            if (!platform.equals("linux/amd64")
                    && !(platform.equals("linux/arm64") && flag("quanton.arm64RuntimeVerified"))) {
                throw new IllegalArgumentException(
                        "Verify the vendor image supports ARM64, then set"
                                + " quanton.arm64RuntimeVerified=true");
            }
            if (Long.parseLong(get("quanton.submissionTimeoutSeconds", "300")) <= 0) {
                throw new IllegalArgumentException(
                        "quanton.submissionTimeoutSeconds must be positive");
            }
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
                && !(get("engine.operator", "spark").equals("quanton")
                        && get("image.icebergVersion").equals("bundled"))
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
        customerPartitioning();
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
        if (!Set.of("row-random", "template-v1")
                .contains(get("dataset.ocsf.fieldPresenceMode", "row-random"))) {
            throw new IllegalArgumentException("Unknown dataset.ocsf.fieldPresenceMode");
        }
        for (String key :
                List.of(
                        "dataset.ocsf.templateVariableGroupFraction",
                        "dataset.ocsf.templateGroupPresenceProbability")) {
            double probability =
                    Double.parseDouble(get(key, key.endsWith("Fraction") ? "0.05" : "0.8"));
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

package dev.sparkbench.emr.runner;

import dev.sparkbench.core.Config;

import java.util.*;

/** Builds the EMR step: a command-runner bash script that stages jars and execs spark-submit. */
final class Steps {
    static final String MAIN_CLASS = "dev.sparkbench.emr.jobs.EmrMain";

    static SortedMap<String, String> sparkConf(Config c) {
        String catalog = "spark.sql.catalog." + c.get("catalog.name");
        SortedMap<String, String> conf = new TreeMap<>();
        conf.put(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions");
        conf.put(catalog, "org.apache.iceberg.spark.SparkCatalog");
        conf.put(catalog + ".type", "rest");
        conf.put(catalog + ".uri", c.get("catalog.uri"));
        // Polaris: the Polaris catalog name; Glue's REST endpoint: the catalog (account) ID.
        conf.put(catalog + ".warehouse", c.get("catalog.warehouse"));
        if (!c.get("polaris.credentialUri", "").isBlank()) {
            conf.put(catalog + ".scope", c.get("polaris.scope", "PRINCIPAL_ROLE:ALL"));
            conf.put(
                    catalog + ".oauth2-server-uri",
                    c.get("polaris.oauth2ServerUri", c.get("catalog.uri") + "/v1/oauth/tokens"));
            conf.put(catalog + ".token-refresh-enabled", "true");
        }
        // Extra REST client properties, e.g. SigV4 signing for AWS Glue's Iceberg REST endpoint.
        c.prefix("catalog.property.").forEach((k, v) -> conf.put(catalog + "." + k, v));
        // S3 data access uses the EMR instance profile through the default credential chain.
        conf.put(catalog + ".io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        conf.put(catalog + ".client.region", c.get("s3.region"));
        conf.put("spark.redaction.regex", "(?i)secret|password|token|access[.]key|credential");
        conf.put("spark.sql.shuffle.partitions", c.get("spark.shufflePartitions"));
        conf.put("spark.dynamicAllocation.enabled", "false");
        conf.put("spark.sql.adaptive.enabled", "false");
        conf.put("spark.sql.session.timeZone", "UTC");
        conf.put("spark.yarn.maxAppAttempts", "1");
        conf.put("spark.driver.memory", c.get("spark.driver.memory"));
        conf.put("spark.executor.instances", c.get("spark.executor.instances"));
        conf.put("spark.executor.cores", c.get("spark.executor.cores"));
        conf.put("spark.executor.memory", c.get("spark.executor.memory"));
        conf.put("spark.executor.memoryOverhead", c.get("spark.executor.memoryOverhead"));
        conf.putAll(c.prefix("spark.conf."));
        if (!conf.get("spark.sql.extensions")
                .contains("org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")) {
            throw new IllegalArgumentException(
                    "Custom SQL extensions must retain IcebergSparkSessionExtensions");
        }
        for (String key : List.of("spark.driver.extraClassPath", "spark.executor.extraClassPath")) {
            if (conf.containsKey(key)) {
                throw new IllegalArgumentException(
                        key + " is managed by the EMR runner; list engine jars in emr.jars");
            }
        }
        return conf;
    }

    /**
     * Engine jars go on both system classpaths (Comet's shuffle manager requires it), prepended
     * to EMR's own spark-defaults values so EMRFS and the AWS libraries stay available. Executors
     * reference the YARN-localized copies in their working directory.
     */
    static String script(
            Config c,
            String name,
            String jobsJarUri,
            List<String> jarUris,
            String remote,
            String action) {
        String dir = c.get("emr.stagingDir", "/mnt/tmp/spark-bench") + "/" + name;
        List<String> names = jarUris.stream().map(Steps::basename).toList();
        StringBuilder s = new StringBuilder("set -euo pipefail\n");
        s.append("D=").append(quote(dir)).append("\n");
        s.append("mkdir -p \"$D/jars\"\n");
        s.append("aws s3 cp --only-show-errors ")
                .append(quote(jobsJarUri))
                .append(" \"$D/\"\n");
        for (String uri : jarUris) {
            s.append("aws s3 cp --only-show-errors ").append(quote(uri)).append(" \"$D/jars/\"\n");
        }
        s.append("CONF=/etc/spark/conf/spark-defaults.conf\n");
        s.append("DCP=$(awk '$1==\"spark.driver.extraClassPath\"{print $2}' \"$CONF\")\n");
        s.append("ECP=$(awk '$1==\"spark.executor.extraClassPath\"{print $2}' \"$CONF\")\n");
        s.append("exec spark-submit --master yarn --deploy-mode client");
        s.append(" --name ").append(quote(name));
        s.append(" --class ").append(MAIN_CLASS);
        if (!names.isEmpty()) {
            StringJoiner jars = new StringJoiner(",");
            StringJoiner driver = new StringJoiner(":");
            StringJoiner executor = new StringJoiner(":");
            for (String jar : names) {
                jars.add("$D/jars/" + jar);
                driver.add("$D/jars/" + jar);
                executor.add("./" + jar);
            }
            s.append(" --jars \"").append(jars).append("\"");
            s.append(" --conf \"spark.driver.extraClassPath=").append(driver).append(":$DCP\"");
            s.append(" --conf \"spark.executor.extraClassPath=")
                    .append(executor)
                    .append(":$ECP\"");
        }
        sparkConf(c).forEach((k, v) -> s.append(" --conf ").append(quote(k + "=" + v)));
        s.append(" \"$D/").append(basename(jobsJarUri)).append("\"");
        s.append(" ").append(quote(action));
        s.append(" ").append(quote(remote + "/job.properties"));
        s.append(" ").append(quote(remote));
        s.append("\n");
        return s.toString();
    }

    static List<Map<String, Object>> step(String name, String script) {
        Map<String, Object> step = new LinkedHashMap<>();
        step.put("Type", "CUSTOM_JAR");
        step.put("Name", name);
        step.put("ActionOnFailure", "CONTINUE");
        step.put("Jar", "command-runner.jar");
        step.put("Args", List.of("bash", "-c", script));
        return List.of(step);
    }

    static String basename(String uri) {
        String name = uri.substring(uri.lastIndexOf('/') + 1);
        if (!name.matches("[A-Za-z0-9._-]+\\.jar")) {
            throw new IllegalArgumentException("Unsupported jar name: " + uri);
        }
        return name;
    }

    static String quote(String s) {
        return "'" + s.replace("'", "'\"'\"'") + "'";
    }
}

package dev.sparkbench.benchmarks;

import dev.sparkbench.core.Json;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Map;

/** Lightweight task counters for one sequential SELECT or preparation action. */
public final class QueryMetrics {
    private final SparkSession spark;
    private final TaskCounters counters;

    public QueryMetrics(SparkSession spark) throws Exception {
        this(spark, null);
    }

    /** A job group scopes task events and enables per-stage duration collection. */
    public QueryMetrics(SparkSession spark, String jobGroup) throws Exception {
        this.spark = spark;
        counters = new TaskCounters(jobGroup);
        spark.sparkContext().listenerBus().waitUntilEmpty(30000);
        spark.sparkContext().addSparkListener(counters);
    }

    /** One observation per task attempt. The executor number is local to this measurement. */
    public record TaskSample(
            int index,
            int attempt,
            int executor,
            boolean successful,
            long launchMs,
            long finishMs,
            Long runMs,
            Long cpuNs,
            Long inputBytes,
            Long shuffleReadBytes,
            Long diskSpillBytes) {}

    /** Read after finish(). Keys identify a stage and its attempt number. */
    public Map<String, List<TaskSample>> tasksByStage() {
        return counters.tasksByStage;
    }

    /** Consume all projected values without allowing an aggregate to remove a sort. */
    public static String consume(Dataset<Row> rows) {
        List<String[]> parts =
                rows.javaRDD()
                        .mapPartitions(
                                iterator -> {
                                    MessageDigest digest = MessageDigest.getInstance("SHA-256");
                                    long count = 0;
                                    String sample = null;
                                    BigInteger first = BigInteger.ZERO, second = BigInteger.ZERO;
                                    while (iterator.hasNext()) {
                                        Row row = iterator.next();
                                        if (sample == null) sample = row.toString();
                                        // Length prefixes distinguish commas/brackets inside
                                        // values,
                                        // field boundaries, nulls, and the literal string "null".
                                        for (int i = 0; i < row.size(); i++) {
                                            byte[] value =
                                                    row.isNullAt(i)
                                                            ? null
                                                            : row.get(i)
                                                                    .toString()
                                                                    .getBytes(
                                                                            StandardCharsets.UTF_8);
                                            int length = value == null ? -1 : value.length;
                                            digest.update((byte) (length >>> 24));
                                            digest.update((byte) (length >>> 16));
                                            digest.update((byte) (length >>> 8));
                                            digest.update((byte) length);
                                            if (value != null) digest.update(value);
                                        }
                                        byte[] bytes = digest.digest();
                                        first =
                                                first.add(
                                                        new BigInteger(
                                                                1,
                                                                java.util.Arrays.copyOfRange(
                                                                        bytes, 0, 16)));
                                        second =
                                                second.add(
                                                        new BigInteger(
                                                                1,
                                                                java.util.Arrays.copyOfRange(
                                                                        bytes, 16, 32)));
                                        count++;
                                    }
                                    return java.util.Collections.singletonList(
                                                    new String[] {
                                                        Long.toString(count),
                                                        first.toString(),
                                                        second.toString(),
                                                        sample
                                                    })
                                            .iterator();
                                })
                        .collect();
        long count = 0;
        BigInteger first = BigInteger.ZERO, second = BigInteger.ZERO;
        java.util.ArrayList<String> samples = new java.util.ArrayList<>();
        for (String[] part : parts) {
            if (part[3] != null && samples.size() < 16) samples.add(part[3]);
            count += Long.parseLong(part[0]);
            first = first.add(new BigInteger(part[1]));
            second = second.add(new BigInteger(part[2]));
        }
        return Json.encode(
                java.util.Map.of(
                        "fingerprint",
                        List.of(Long.toString(count), first.toString(), second.toString()),
                        "samples",
                        samples));
    }

    public String finish() throws Exception {
        try {
            spark.sparkContext().listenerBus().waitUntilEmpty(30000);
            return Json.encode(counters.queryValues());
        } finally {
            spark.sparkContext().removeSparkListener(counters);
        }
    }
}

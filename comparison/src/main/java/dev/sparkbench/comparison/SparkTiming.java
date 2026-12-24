package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import dev.sparkbench.benchmarks.QueryMetrics;

import org.apache.iceberg.IcebergBuild;
import org.apache.spark.SparkContext;
import org.apache.spark.scheduler.TaskSchedulerImpl;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.SparkPlan;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.zip.GZIPOutputStream;

/**
 * Timing-only Spark driver. The existing fingerprint implementation remains for verification jobs.
 */
public final class SparkTiming {
    private SparkTiming() {}

    public static void main(String[] args) throws Exception {
        try {
            run();
        } catch (Exception | LinkageError error) {
            FailureDetails.fatal("driver", error);
            throw error;
        }
    }

    static void condition(Throwable error, ObjectNode item) {
        if (error instanceof org.apache.spark.SparkThrowable spark) {
            String condition = spark.getCondition();
            if (condition != null && condition.matches("[A-Z0-9_.]{1,128}"))
                item.put("condition", condition);
            String state = spark.getSqlState();
            if (state != null && state.matches("[A-Z0-9]{5}")) item.put("sqlState", state);
        }
    }

    private static void run() throws Exception {
        JsonNode request = read(RUNTIME.resolve("request.json"));
        try (SparkSession spark = SparkSession.builder().getOrCreate();
                Timing timing = new Timing(OUTPUT)) {
            spark.sparkContext().setLogLevel("WARN");
            require(spark.version().startsWith("4.1."), "Expected Spark 4.1");
            ObjectNode cache = object();
            for (String key :
                    List.of(
                            "spark.sql.catalog.bench.cache-enabled",
                            "spark.sql.iceberg.executor-cache.enabled")) {
                require("false".equals(spark.conf().get(key)), "Unexpected Spark cache setting");
                cache.put(key, "false");
            }
            String engine = request.required("engine").asText();
            String aqe = spark.conf().get("spark.sql.adaptive.enabled");
            require(aqe.equals(request.required("aqe").asText()), "Unexpected Spark AQE setting");
            if (engine.equals("gluten")) {
                for (String key : Gluten.CACHE_KEYS) {
                    require(
                            "false".equals(spark.conf().get(key)),
                            "Unexpected Gluten cache setting");
                    cache.put(key, "false");
                }
            }
            ObjectNode runtime =
                    object(
                            "spark",
                            spark.version(),
                            "iceberg",
                            IcebergBuild.version(),
                            "parallelism",
                            spark.sparkContext().defaultParallelism(),
                            "cacheSettings",
                            cache,
                            "nativeCache",
                            engine.equals("oss") ? null : "unknown",
                            "vectorization",
                            spark.conf().get("spark.sql.iceberg.vectorization.enabled"),
                            "aqe",
                            aqe,
                            "shufflePartitions",
                            spark.conf().get("spark.sql.shuffle.partitions"),
                            "autoBroadcastJoinThreshold",
                            spark.conf().get("spark.sql.autoBroadcastJoinThreshold"),
                            "adaptiveBroadcastThreshold",
                            spark.conf().getOption("spark.sql.adaptive.autoBroadcastJoinThreshold")
                                    .getOrElse(() -> spark.conf().get("spark.sql.autoBroadcastJoinThreshold")),
                            "skewThresholdBytes",
                            spark.conf().get("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes"),
                            "jvm",
                            System.getProperty("java.runtime.version"),
                            "scala",
                            scala.util.Properties.versionNumberString(),
                            "ansi",
                            spark.conf().get("spark.sql.ansi.enabled"),
                            "consumer",
                            "internal-rows");
            if (engine.equals("gluten"))
                Gluten.recordRuntime(
                        runtime,
                        spark.sparkContext().getConf().get("spark.plugins", ""),
                        runtime.get("ansi").asText());
            spark.table(request.at("/tables/map/name").asText()).schema();
            timing.measure(request, runtime, (s, rep) -> execute(spark, s, rep, engine, OUTPUT));
        }
    }

    static long drain(Dataset<Row> frame, String query) {
        // Preserve the terminal take path for bounded LIMITs, including unordered early stop.
        if (query.equals("Q19") || query.equals("Q54")) return frame.collectAsList().size();
        // Cross the SQL optimizer boundary before counting. Each next() materializes the
        // physical projection. Keep Spark's binary rows on workers, even for wide MAP values.
        List<Long> totals =
                frame.queryExecution()
                        .toRdd()
                        .toJavaRDD()
                        .mapPartitions(
                                rows -> {
                                    long n = 0;
                                    while (rows.hasNext()) {
                                        rows.next();
                                        n++;
                                    }
                                    return Collections.singleton(n).iterator();
                                })
                        .collect();
        return totals.stream().mapToLong(Long::longValue).sum();
    }

    // A drained listener queue alone does not mean that cancelled executor tasks have stopped.
    static void awaitIdle(SparkContext context, Duration timeout) throws Timing.IsolationException {
        long start = System.nanoTime();
        try {
            var status = context.statusTracker();
            while (!context.isStopped()) {
                context.listenerBus().waitUntilEmpty(30000);
                boolean busy = false;
                if (context.taskScheduler() instanceof TaskSchedulerImpl scheduler) {
                    var counts = scheduler.runningTasksByExecutors().valuesIterator();
                    while (counts.hasNext()) busy |= (Integer) counts.next() > 0;
                }
                if (!busy
                        && (context.isLocal() || !context.getExecutorIds().isEmpty())
                        && status.getActiveJobIds().length == 0
                        && status.getActiveStageIds().length == 0
                        && Arrays.stream(status.getExecutorInfos())
                                .allMatch(e -> e.numRunningTasks() == 0)) return;
                if (System.nanoTime() - start >= timeout.toNanos()) break;
                Thread.sleep(50);
            }
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new Timing.IsolationException("Cannot check Spark scheduler state", failure);
        }
        throw new Timing.IsolationException(
                "Spark did not become idle with an executor available", null);
    }

    static ObjectNode execute(
            SparkSession spark, JsonNode statement, int rep, String engine, Path output)
            throws Exception {
        String key = switch (statement.required("query").asText()) {
            case "Q66" -> "spark.sql.optimizer.dynamicPartitionPruning.enabled";
            case "Q67" -> "spark.sql.optimizer.runtime.bloomFilter.enabled";
            default -> null;
        };
        String name = statement.required("case").asText();
        if (key == null || name.endsWith("-literal"))
            return measure(spark, statement, rep, engine, output);
        String previous = spark.conf().get(key);
        boolean enabled = !name.endsWith("-off");
        spark.conf().set(key, Boolean.toString(enabled));
        try {
            ObjectNode result = measure(spark, statement, rep, engine, output);
            result.putObject("optimizerSettings").put(key, enabled);
            return result;
        } finally {
            spark.conf().set(key, previous);
        }
    }

    private static ObjectNode measure(
            SparkSession spark, JsonNode statement, int rep, String engine, Path output)
            throws Exception {
        String name = label(statement) + "-" + rep;
        String query = statement.required("query").asText();
        String sql = statement.required("sql").asText();
        var context = spark.sparkContext();
        long before = System.nanoTime();
        awaitIdle(context, Duration.ofMinutes(2));
        QueryMetrics metrics = new QueryMetrics(spark, name);
        context.setJobGroup(name, name, false);
        double readySeconds = (System.nanoTime() - before) / 1e9;
        Dataset<Row> frame;
        double elapsed, drainSeconds;
        long count;
        String counters;
        Throwable original = null;
        try {
            long start = System.nanoTime();
            frame = spark.sql(sql);
            count = drain(frame, query);
            elapsed = (System.nanoTime() - start) / 1e9;
        } catch (Exception | LinkageError failure) {
            original = failure;
            throw failure;
        } finally {
            long drainStart = System.nanoTime();
            try {
                try {
                    context.clearJobGroup();
                    // Retire this unique group even after success, including late asynchronous
                    // jobs.
                    context.cancelJobGroupAndFutureJobs(name);
                    awaitIdle(context, Duration.ofMinutes(2));
                } finally {
                    counters = metrics.finish();
                }
                drainSeconds = (System.nanoTime() - drainStart) / 1e9;
            } catch (Exception cleanup) {
                if (original != null) cleanup.addSuppressed(original);
                if (cleanup instanceof InterruptedException) Thread.currentThread().interrupt();
                throw new Timing.IsolationException("Spark query cleanup failed", cleanup);
            }
            try {
                // Preserve the attempts seen up to failure as well. Serialize outside the timer.
                Path file = output.resolve(name + ".tasks.json.gz");
                Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
                try (var stream = new GZIPOutputStream(Files.newOutputStream(tmp))) {
                    JSON.writeValue(stream, metrics.tasksByStage());
                }
                Files.move(tmp, file);
            } catch (Exception | LinkageError cleanup) {
                if (original == null) throw cleanup;
                original.addSuppressed(cleanup);
            }
        }
        JsonNode tasks = JSON.readTree(counters);
        require(
                tasks.path("ignoredTaskAttempts").asLong() == 0,
                "Another Spark job group was active during this measurement");
        ObjectNode result =
                object(
                        "wallSeconds",
                        elapsed,
                        "rows",
                        count,
                        "taskMetrics",
                        tasks,
                        "readySeconds",
                        readySeconds,
                        "drainSeconds",
                        drainSeconds);
        var stageTimes = new LinkedHashMap<String, List<Long>>();
        metrics.tasksByStage()
                .forEach(
                        (id, samples) ->
                                stageTimes.put(
                                        id,
                                        samples.stream()
                                                .filter(s -> s.successful() && s.runMs() != null)
                                                .map(QueryMetrics.TaskSample::runMs)
                                                .toList()));
        TaskTimes.spark(result, stageTimes);
        try {
            SparkPlan plan = frame.queryExecution().executedPlan();
            SparkEvidence.collect(plan, result);
            if (query.equals("Q66") || query.equals("Q67")) {
                String text = SparkEvidence.executed(plan).toString().toLowerCase(java.util.Locale.ROOT);
                result.put("dynamicPruningInPlan", text.contains("dynamicpruning"));
                result.put("runtimeBloomFilterInPlan", text.contains("bloom_filter"));
            }
            if (!engine.equals("quanton"))
                Files.writeString(output.resolve(name + ".plan.txt"), plan.toString());
            SparkEvidence.phases(frame.queryExecution(), result, tasks, elapsed);
        } catch (RuntimeException | LinkageError e) {
            result.put("unavailablePlanEvidence", e.getClass().getName());
        }
        if ("Q46".equals(query) && !result.at("/plan/orderedByTimeAndId").asBoolean()) {
            throw new MissingGlobalOrder();
        }
        return result;
    }

    static final class MissingGlobalOrder extends IllegalStateException {}
}

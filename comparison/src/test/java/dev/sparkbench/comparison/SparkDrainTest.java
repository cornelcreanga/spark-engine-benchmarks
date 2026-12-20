package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import dev.sparkbench.benchmarks.QueryMetrics;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.types.DataTypes;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.concurrent.*;
import java.util.zip.GZIPInputStream;

public final class SparkDrainTest {
    private static final CountDownLatch running = new CountDownLatch(1);
    private static final CountDownLatch release = new CountDownLatch(1);

    private static void busyExecutor(SparkSession spark) throws Exception {
        spark.udf()
                .register(
                        "block_task",
                        (UDF1<Long, Long>)
                                id -> {
                                    running.countDown();
                                    if (!release.await(20, TimeUnit.SECONDS))
                                        throw new TimeoutException();
                                    return id;
                                },
                        DataTypes.LongType);
        var previous =
                CompletableFuture.runAsync(
                        () -> {
                            spark.sparkContext().setJobGroup("earlier", "earlier", false);
                            try {
                                SparkTiming.drain(
                                        spark.sql("SELECT block_task(id) FROM range(1)"), "Q01");
                            } finally {
                                spark.sparkContext().clearJobGroup();
                            }
                        });
        try {
            assert running.await(20, TimeUnit.SECONDS);
            spark.sparkContext().cancelJobGroupAndFutureJobs("earlier");
            try {
                previous.get(10, TimeUnit.SECONDS);
                throw new AssertionError("Expected cancelled job");
            } catch (ExecutionException expected) {
                assert expected.getCause() instanceof org.apache.spark.SparkException;
            }
            // The caller has seen the failure but a task from that job still holds a slot.
            SparkTiming.awaitIdle(spark.sparkContext(), Duration.ZERO);
            throw new AssertionError("Cancelled task passed the isolation check");
        } catch (Timing.IsolationException expected) {
            assert previous.isCompletedExceptionally();
        } finally {
            release.countDown();
        }
        SparkTiming.awaitIdle(spark.sparkContext(), Duration.ofSeconds(5));
    }

    public static void main(String[] args) throws Exception {
        Path run =
                Files.createTempDirectory(Files.createDirectories(Path.of("build")), "drain-test-");
        Path artifacts = run.resolve("artifacts");
        try (SparkSession spark =
                SparkSession.builder()
                        .appName("spark-drain-test")
                        .master("local[2]")
                        .config("spark.ui.enabled", "false")
                        .config("spark.sql.adaptive.enabled", "false")
                        .config("spark.sql.shuffle.partitions", "3")
                        .getOrCreate()) {
            spark.sparkContext().setLogLevel("WARN");
            busyExecutor(spark);
            var joined =
                    SparkTiming.execute(
                            spark,
                            object(
                                    "query",
                                    "Q54",
                                    "table",
                                    "map",
                                    "case",
                                    "base",
                                    "sql",
                                    "SELECT /*+ BROADCAST(b) */ a.id FROM range(1000) a JOIN"
                                        + " range(10) b ON a.id % 10 = b.id LIMIT 100"),
                            1,
                            "oss",
                            Files.createDirectories(artifacts));
            assert joined.get("rows").asLong() == 100;
            assert joined.at("/taskMetrics/ignoredTaskAttempts").asLong() == 0;
            assert joined.path("taskStages").size() >= 2;
            var calls = spark.sparkContext().longAccumulator("projection calls");
            spark.udf()
                    .register(
                            "count_calls",
                            (UDF1<Long, Long>)
                                    id -> {
                                        calls.add(1);
                                        return id;
                                    },
                            DataTypes.LongType);
            var events =
                    spark.sql(
                            "SELECT map('key',array(count_calls(id),null)) AS attributes FROM"
                                    + " range(1000)");
            assert SparkTiming.drain(events, "Q10") == 1000;
            assert calls.value() == 1000 : "A projected expression was pruned";
            var empty = spark.sql("SELECT * FROM range(0)");
            assert SparkTiming.drain(empty, "Q35") == 0;
            var scoped = new QueryMetrics(spark, "current");
            try {
                spark.sparkContext().setJobGroup("previous", "previous", false);
                SparkTiming.drain(spark.sql("SELECT * FROM range(10,20,1,3)"), "Q01");
                spark.sparkContext().setJobGroup("current", "current", false);
                SparkTiming.drain(spark.sql("SELECT * FROM range(10,20,1,2)"), "Q02");
            } finally {
                spark.sparkContext().clearJobGroup();
            }
            var counters = JSON.readTree(scoped.finish());
            assert counters.get("taskAttempts").asLong() == 2 : counters;
            assert counters.get("ignoredTaskAttempts").asLong() == 3 : counters;
            assert scoped.tasksByStage().size() == 1;
            for (String q : new String[] {"Q19", "Q54"}) {
                var bounded =
                        spark.sql(
                                "SELECT id FROM range(1000) "
                                        + (q.equals("Q19") ? "ORDER BY id DESC " : "")
                                        + "LIMIT 100");
                assert SparkTiming.drain(bounded, q) == 100;
            }
            var statement =
                    object(
                            "query",
                            "Q46",
                            "table",
                            "map",
                            "case",
                            "base",
                            "sql",
                            "SELECT id%100 eventtime, id eventid FROM range(1000) ORDER BY"
                                    + " eventtime,eventid");
            var result =
                    ComparisonTest.checkTaskReport(
                            run,
                            "oss",
                            statement,
                            (s, rep) -> SparkTiming.execute(spark, s, rep, "oss", artifacts));
            try (var gzip =
                    new GZIPInputStream(
                            Files.newInputStream(
                                    run.resolve(result.get("taskEvidence").asText())))) {
                var stages = JSON.readTree(gzip);
                long attempts = 0, elapsedMs = 0, runMs = 0;
                for (var stage : stages) {
                    for (var attempt : stage) {
                        attempts++;
                        elapsedMs +=
                                attempt.required("finishMs").asLong()
                                        - attempt.required("launchMs").asLong();
                        runMs += attempt.required("runMs").asLong();
                        assert attempt.has("inputBytes")
                                && attempt.has("shuffleReadBytes")
                                && attempt.has("diskSpillBytes");
                    }
                }
                assert attempts == result.get("taskCount").asLong();
                assert elapsedMs == result.at("/taskMetrics/taskElapsedMs").asLong();
                assert runMs == result.at("/taskMetrics/executorRunMs").asLong();
            }
            assert result.path("rows").asLong() == 1000
                    && result.at("/plan/sortNodes").asInt() == 1;
            assert result.at("/taskMetrics/taskAttempts").asLong() > 0;
            assert result.path("taskCount").asLong()
                    == result.at("/taskMetrics/taskAttempts").asLong();
            assert result.required("taskElapsedSeconds").asDouble() > 0;
            assert result.required("taskRunSeconds").asDouble()
                    == result.at("/taskMetrics/executorRunMs").asLong() / 1000d;
            assert result.required("averageParallelism").asDouble()
                    == result.get("taskRunSeconds").asDouble()
                            / result.get("wallSeconds").asDouble();
            long successful = 0;
            for (var stage : result.required("taskStages")) {
                successful += stage.required("successfulTasks").asLong();
                assert stage.get("p50RunSeconds").asDouble()
                        <= stage.get("maxRunSeconds").asDouble();
            }
            assert successful == result.get("taskCount").asLong();
            assert result.has("planningSeconds") && result.has("taskSpanSeconds");
            assert result.required("readySeconds").asDouble() >= 0;
            assert result.required("drainSeconds").asDouble() >= 0;
            statement.put("sql", "SELECT id%100 eventtime,id eventid FROM range(1000)");
            try {
                SparkTiming.execute(spark, statement, 2, "oss", artifacts);
                throw new AssertionError("Accepted unordered output");
            } catch (SparkTiming.MissingGlobalOrder expected) {
                assert Files.isRegularFile(artifacts.resolve("Q46-map-base-2.tasks.json.gz"));
            }
            try {
                spark.sql("SELECT missing_column FROM range(1)").collectAsList();
                throw new AssertionError("Expected Spark analysis failure");
            } catch (Exception failure) {
                var details = FailureDetails.describe(failure, true);
                assert details.at("/causes/0/condition").asText().startsWith("UNRESOLVED_COLUMN");
                assert details.at("/causes/0/sqlState").asText().equals("42703");
                assert !details.at("/causes/0/stack").isEmpty();
            }
        } finally {
            try (var stream = Files.walk(run)) {
                for (Path file : stream.sorted(Comparator.reverseOrder()).toList())
                    Files.delete(file);
            }
        }
    }
}

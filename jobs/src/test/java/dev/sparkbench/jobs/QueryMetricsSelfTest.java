package dev.sparkbench.jobs;

import dev.sparkbench.benchmarks.QueryMetrics;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.sql.SparkSession;

/** Protect the result sink from structural collisions and accidentally omitted output values. */
public final class QueryMetricsSelfTest {
    public static void main(String[] args) throws Exception {
        try (SparkSession spark =
                SparkSession.builder()
                        .master("local[2]")
                        .appName("query-sink-test")
                        .config("spark.ui.enabled", "false")
                        .getOrCreate()) {
            QueryMetrics metrics = new QueryMetrics(spark);
            String first = QueryMetrics.consume(spark.sql("SELECT 'a,b' AS a, 'c' AS b"));
            JsonNode counters = new ObjectMapper().readTree(metrics.finish());
            long launch = counters.path("firstTaskLaunchMs").asLong();
            long finish = counters.path("lastTaskFinishMs").asLong();
            if (counters.path("taskAttempts").asLong() < 1 || launch <= 0 || finish < launch) {
                throw new AssertionError("Invalid Spark task interval " + counters);
            }
            String second = QueryMetrics.consume(spark.sql("SELECT 'a' AS a, 'b,c' AS b"));
            if (first.equals(second)) throw new AssertionError("Field boundaries were lost");
            first = QueryMetrics.consume(spark.sql("SELECT cast(null AS string) AS a"));
            second = QueryMetrics.consume(spark.sql("SELECT 'null' AS a"));
            if (first.equals(second)) throw new AssertionError("Null confused with a string");
            System.out.println("Query sink structural-collision checks passed");
        }
    }
}

package dev.sparkbench.jobs;

import dev.sparkbench.core.Config;
import dev.sparkbench.dataset.*;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.nio.file.*;
import java.util.*;

/** Writes/reuses the real wide schema through Spark/Iceberg, without external services. */
public final class OcsfTableIntegrationTest {
    private static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    public static void main(String[] args) throws Exception {
        Path temporary =
                Files.createTempDirectory(Path.of("build"), "ocsf-integration-").toAbsolutePath();
        Config c =
                Config.load(Path.of("config/base.properties"))
                        .overlay(Config.load(Path.of("config/engines/oss.properties")))
                        .with("catalog.namespace", "ocsf_test")
                        .with("catalog.table", "events")
                        .with(
                                "catalog.warehouse",
                                temporary.resolve("warehouse").toUri().toString())
                        .with("dataset.buckets", "1")
                        .with("dataset.customers", "32")
                        .with("dataset.partitions", "2")
                        .with("dataset.sessions", "4096")
                        .with("dataset.calibrationRows", "1100")
                        .with("dataset.maxBatchRows", "1500");
        c.validateWorkload();
        try (SparkSession spark =
                SparkSession.builder()
                        .master("local[2]")
                        .appName("ocsf-integration")
                        .config("spark.ui.enabled", "false")
                        .config("spark.sql.shuffle.partitions", "2")
                        .config("spark.sql.session.timeZone", "UTC")
                        .config(
                                "spark.sql.extensions",
                                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                        .config("spark.sql.catalog.bench", "org.apache.iceberg.spark.SparkCatalog")
                        .config("spark.sql.catalog.bench.type", "hadoop")
                        .config("spark.sql.catalog.bench.warehouse", c.get("catalog.warehouse"))
                        .getOrCreate()) {
            spark.sparkContext().setLogLevel("WARN");
            Generator.prepare(spark, c);
            check(spark.table(c.table()).schema().length() == 206, "wide table column count");
            check(
                    Generator.generatedIndices(spark, c, Generator.snapshot(spark, c)) == 4096
                            && spark.table(c.table()).count() > 4096,
                    "exact session count, several rows per session");
            check(
                    spark.table(c.table() + ".partitions")
                            .schema()
                            .apply("partition")
                            .dataType()
                            .simpleString()
                            .equals("struct<eventtime_hour:int,cid_bucket:int,eventtype_bucket:int>"),
                    "hour, cid bucket, and eventtype bucket partitioning");
            check(
                    spark.sql("SELECT DISTINCT class_uid FROM " + c.table()).count() >= 3,
                    "profile class mix written");
            var row =
                    spark.sql(
                                    "SELECT metadata__version, attributes FROM "
                                            + c.table()
                                            + " WHERE eventtype='process_activity' LIMIT 1")
                            .first();
            check(row.getString(0).equals("1.9.0"), "real schema version");
            check(!row.getJavaMap(1).isEmpty(), "map data survives Parquet round trip");
            long baseline = Generator.snapshot(spark, c);
            Generator.prepare(spark, c);
            check(Generator.snapshot(spark, c) == baseline, "reuse retains baseline snapshot");
            // Calibrated sessions: linked rows through the real Iceberg write path.
            Config calibrated =
                    c.with("catalog.table", "calibrated_events")
                            .with(
                                    Config.CALIBRATION_JSON,
                                    Files.readString(
                                            Path.of(
                                                    "dataset-generator/src/test/resources/"
                                                            + "calibration/synthetic-profile.json")))
                            .with("dataset.sessions", "2000");
            calibrated.validateWorkload();
            Generator.prepare(spark, calibrated);
            long rows = spark.table(calibrated.table()).count();
            check(rows > 2000, "sessions emit several rows: " + rows);
            long unlinked =
                    spark.sql(
                                    "SELECT count(*) FROM "
                                            + calibrated.table()
                                            + " e LEFT ANTI JOIN (SELECT sid, process__pid pid"
                                            + " FROM "
                                            + calibrated.table()
                                            + " WHERE eventtype = 'process_activity' AND activity_id = 1) l"
                                            + " ON e.sid = l.sid AND e.actor__process__pid = l.pid"
                                            + " WHERE e.eventtype NOT IN ('process_activity')")
                            .first()
                            .getLong(0);
            check(unlinked == 0, "every caused event joins to its launch: " + unlinked);
            check(
                    Arrays.asList(spark.table(calibrated.table()).columns())
                            .containsAll(List.of("process__cmd_line", "query__hostname", "dst_endpoint__port")),
                    "calibrated fields are promoted columns");
            Row bytes =
                    spark.sql(
                                    "SELECT sum(file_size_in_bytes), sum(record_count) FROM "
                                            + calibrated.table()
                                            + ".files")
                            .first();
            System.out.println(
                    "CALIBRATED_BYTES_PER_ROW " + bytes.getLong(0) / (double) bytes.getLong(1));
            System.out.println(
                    "OCSF table integration passed: 206 columns, 4096 sessions, map round"
                            + " trip, baseline reuse, calibrated linkage");
        } finally {
            try (var paths = Files.walk(temporary)) {
                for (Path p : paths.sorted(Comparator.reverseOrder()).toList())
                    Files.deleteIfExists(p);
            }
        }
    }
}

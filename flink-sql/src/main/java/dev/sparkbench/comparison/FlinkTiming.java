package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.accumulators.LongCounter;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.util.EnvironmentInformation;
import org.apache.flink.streaming.api.environment.RemoteStreamEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.apache.iceberg.IcebergBuild;

import java.nio.file.Path;
import java.time.ZoneOffset;
import java.util.concurrent.TimeUnit;

/** Bounded Flink SQL. Drain projected rows in worker tasks and return only the accumulator. */
public final class FlinkTiming {
    private static final String ROWS = "lake.output.rows";
    private final String host;
    private final int port, slots;
    private final String warehouse;
    private final Path out;
    private final FlinkJobs jobs;

    FlinkTiming(String host, int port, int slots, String warehouse, Path out) {
        this.host = host;
        this.port = port;
        this.slots = slots;
        this.warehouse = warehouse;
        this.out = out;
        jobs = new FlinkJobs(host, port, slots);
    }

    public static final class Drain extends RichFlatMapFunction<Row, Integer> {
        private transient LongCounter rows;

        @Override
        public void open(OpenContext context) {
            rows = getRuntimeContext().getLongCounter(ROWS);
        }

        @Override
        public void flatMap(Row row, Collector<Integer> unused) {
            // Conversion to external Row forces the entire projection before the counter.
            rows.add(1L);
        }
    }

    static void catalog(StreamTableEnvironment sql, String location) {
        sql.getConfig().setLocalTimeZone(ZoneOffset.UTC);
        sql.getConfig().set("table.dynamic-table-options.enabled", "true");
        sql.executeSql(
                "CREATE CATALOG bench WITH ('type'='iceberg','catalog-type'='hadoop',"
                        + "'cache-enabled'='false','warehouse'='"
                        + location.replace("'", "''")
                        + "')");
    }

    private ObjectNode execute(JsonNode statement, int rep) throws Exception {
        long preflight = System.nanoTime();
        jobs.awaitIdle(false);
        var config = new Configuration();
        config.setString("execution.batch.adaptive.auto-parallelism.enabled", "false");
        config.setString("restart-strategy.type", "none");
        // Fresh table environment per repetition prevents catalog/view or configuration carryover.
        try (var env = new RemoteStreamEnvironment(host, port, config, new String[0])) {
            env.setRuntimeMode(RuntimeExecutionMode.BATCH);
            env.setParallelism(slots);
            var sql = StreamTableEnvironment.create(env, EnvironmentSettings.inBatchMode());
            catalog(sql, warehouse);
            String name = label(statement) + "-" + rep;
            JobClient job = null;
            boolean submitting = false;
            try {
                long start = System.nanoTime();
                double ready = (start - preflight) / 1e9;
                var result = sql.sqlQuery(statement.required("sql").asText());
                var stream = sql.toDataStream(result);
                // Keep a single ordered result stream for the global sort.
                int parallelism = statement.path("query").asText().equals("Q46") ? 1 : slots;
                stream.flatMap(new Drain())
                        .name("lake-output-drain")
                        .setParallelism(parallelism)
                        .sinkTo(new DiscardingSink<>())
                        .name("lake-discard")
                        .setParallelism(parallelism);
                double planning = (System.nanoTime() - start) / 1e9;
                submitting = true;
                job = env.executeAsync(name);
                var finished = job.getJobExecutionResult().get(3, TimeUnit.HOURS);
                double wall = (System.nanoTime() - start) / 1e9;
                require(finished.getJobID().equals(job.getJobID()), "Unexpected Flink job result");
                Long rows = finished.getAccumulatorResult(ROWS);
                require(rows != null && rows >= 0, "Missing Flink drain accumulator");
                String id = job.getJobID().toString();
                ObjectNode record =
                        object(
                                "queryId",
                                id,
                                "rows",
                                rows,
                                "wallSeconds",
                                wall,
                                "planningSeconds",
                                planning,
                                "engineRuntimeMs",
                                finished.getNetRuntime());
                record.put("readySeconds", ready);
                jobs.evidence(id, name, out, record);
                return record;
            } catch (Exception | LinkageError error) {
                if (submitting && job == null)
                    throw new Timing.IsolationException("Unconfirmed Flink submission", error);
                if (job != null) {
                    try {
                        if (!job.getJobStatus().get(15, TimeUnit.SECONDS).isGloballyTerminalState())
                            job.cancel().get(60, TimeUnit.SECONDS);
                        jobs.awaitTerminal(job.getJobID().toString());
                    } catch (Exception cleanup) {
                        cleanup.addSuppressed(error);
                        throw new Timing.IsolationException("Flink job state unknown", cleanup);
                    }
                }
                throw error;
            } finally {
                sql.getCatalog("bench").orElseThrow().close();
                jobs.awaitIdle(false);
            }
        }
    }

    void measure(JsonNode request) throws Exception {
        String version = EnvironmentInformation.getVersion();
        require(
                request.required("engine").asText().equals("flink")
                        && request.required("version").asText().equals(version)
                        && request.required("icebergConnector").asText().equals(FlinkSql.CONNECTOR)
                        && request.required("icebergVersion")
                                .asText()
                                .equals(IcebergBuild.version())
                        && request.required("cpus").asInt() == slots + 1,
                "Flink runtime does not match request");
        jobs.awaitIdle(true);
        var runtime =
                object(
                        "flink",
                        version,
                        "iceberg",
                        IcebergBuild.version(),
                        "icebergConnector",
                        FlinkSql.CONNECTOR,
                        "java",
                        System.getProperty("java.version"),
                        "parallelism",
                        slots,
                        "mode",
                        "BATCH",
                        "consumer",
                        "flink-row-drain",
                        "cacheSettings",
                        object(
                                "catalog",
                                "disabled",
                                "resultReuse",
                                "disabled",
                                "filesystem",
                                "uncontrolled"));
        try (var timing = new Timing(out)) {
            timing.measure(request, runtime, this::execute);
        }
    }

    public static void main(String[] args) throws Exception {
        try {
            var conf = read(RUNTIME.resolve("config.yaml"));
            new FlinkTiming(
                            conf.required("rest.address").asText(),
                            conf.required("rest.port").asInt(),
                            conf.required("taskmanager.numberOfTaskSlots").asInt(),
                            "file:" + Manifests.WAREHOUSE,
                            OUTPUT)
                    .measure(read(RUNTIME.resolve("request.json")));
        } catch (Exception | LinkageError error) {
            FailureDetails.fatal("client", error);
            throw error;
        }
    }
}

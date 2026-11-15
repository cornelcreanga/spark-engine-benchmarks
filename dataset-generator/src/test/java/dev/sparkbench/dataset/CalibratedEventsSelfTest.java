package dev.sparkbench.dataset;

import dev.sparkbench.core.Config;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;

/** Session structure, linkage, determinism, and mix of calibrated generation (synthetic profile). */
public final class CalibratedEventsSelfTest {
    private static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    public static void main(String[] args) throws Exception {
        String json = Files.readString(
                Path.of("dataset-generator/src/test/resources/calibration/synthetic-profile.json"));
        Config c = Config.load(Path.of("config/base.properties"))
                .with(Config.CALIBRATION_JSON, json)
                .with("dataset.customers", "64")
                .with("dataset.systemsPerCustomer", "32");
        c.validateWorkload();
        StructType schema = EventTable.generationSchema(c);
        CalibratedEvents events = new CalibratedEvents(c);
        CalibratedEvents repeated = new CalibratedEvents(c);
        long start = Instant.parse(c.get("dataset.hour")).toEpochMilli();
        Map<String, Long> classes = new TreeMap<>();
        Map<String, String> platformBySystem = new HashMap<>();
        Map<String, Long> launchesBySystem = new HashMap<>();
        long launches = 0, exits = 0, sessions = 20_000;
        for (long index = 0; index < sessions; index++) {
            List<Row> rows = events.session(index);
            check(rows.equals(repeated.session(index)), "deterministic sessions");
            Row launch = rows.get(0);
            check(launch.getString(4).equals("process_activity")
                    && ((Number) field(launch, schema, "activity_id")).longValue() == 1, "launch first");
            launches++;
            String pid = String.valueOf(field(launch, schema, "process.pid"));
            String system = launch.getString(3);
            String os = String.valueOf(field(launch, schema, "device.os.name"));
            check(Objects.equals(platformBySystem.putIfAbsent(system, os), null)
                    || platformBySystem.get(system).equals(os), "one platform per machine");
            launchesBySystem.merge(system, 1L, Long::sum);
            if (os.equals("Windows")) {
                check(String.valueOf(field(launch, schema, "process.file.name")).endsWith(".exe")
                        || String.valueOf(field(launch, schema, "process.file.name")).startsWith("app-"),
                        "Windows executable names");
            }
            long launchTime = ((java.sql.Timestamp) launch.get(1)).getTime();
            for (Row row : rows) {
                long time = ((java.sql.Timestamp) row.get(1)).getTime();
                check(time >= launchTime && time < start + 3_600_000, "times within session and hour");
                check(row.getString(3).equals(system), "session stays on one machine");
                classes.merge(row.getString(4), 1L, Long::sum);
                if (row == launch) continue;
                boolean exit = row.getString(4).equals("process_activity")
                        && ((Number) field(row, schema, "activity_id")).longValue() == 2;
                if (exit) {
                    exits++;
                    check(String.valueOf(field(row, schema, "process.pid")).equals(pid), "exit pid");
                } else {
                    check(String.valueOf(field(row, schema, "actor.process.pid")).equals(pid),
                            "caused events link to their process");
                }
            }
        }
        // Expected rows per launch, weighted 0.6 Windows / 0.4 Linux by machine.
        double dns = 0.6 * 0.05 / 0.35 + 0.4 * 0.03 / 0.70;
        double network = 0.6 * 0.10 / 0.35 + 0.4 * 0.10 / 0.70;
        double observedDns = classes.getOrDefault("dns_activity", 0L) / (double) launches;
        double observedNetwork = classes.getOrDefault("network_activity", 0L) / (double) launches;
        check(Math.abs(observedDns / dns - 1) < 0.25, "DNS per launch " + observedDns + " vs " + dns);
        check(Math.abs(observedNetwork / network - 1) < 0.25,
                "network per launch " + observedNetwork + " vs " + network);
        check(exits > 0 && exits < launches, "some processes exit within the hour");
        check(!classes.containsKey("other"), "unmapped events are not generated");
        List<Long> perMachine = new ArrayList<>(launchesBySystem.values());
        Collections.sort(perMachine);
        double median = perMachine.get(perMachine.size() / 2);
        double p99 = perMachine.get((int) (perMachine.size() * 0.99));
        check(p99 / median > 3, "heavy-tailed machine activity " + p99 / median);
        System.out.println("Calibrated events self-test passed: " + sessions + " sessions, "
                + classes + ", exits=" + exits + ", machine p99/p50=" + p99 / median);
    }

    /** A promoted column (dots become __) or the attributes map entry for an OCSF path. */
    static Object field(Row row, StructType schema, String path) {
        String column = path.replace(".", "__");
        if (Arrays.asList(schema.fieldNames()).contains(column)) return row.get(schema.fieldIndex(column));
        scala.collection.Map<String, String> map = row.getAs(schema.fieldIndex("attributes"));
        return map.get(path).getOrElse(() -> null);
    }
}

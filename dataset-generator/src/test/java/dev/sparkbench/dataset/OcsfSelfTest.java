package dev.sparkbench.dataset;

import dev.sparkbench.core.Config;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder;

import java.nio.file.*;
import java.util.*;

public final class OcsfSelfTest {
    private static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    public static void main(String[] args) throws Exception {
        Config c = Config.load(Path.of("config/base.properties"));
        c.validateWorkload();
        String tableSql = Generator.createTableSql(c);
        check(!tableSql.contains("LOCATION '"), "default catalog resolves its own table location");
        Config glue = c.with("catalog.tableLocationRoot", "s3://benchmark/warehouse/");
        check(
                Generator.createTableSql(glue)
                        .contains(
                                "LOCATION 's3://benchmark/warehouse/"
                                        + c.get("catalog.namespace")
                                        + "/"
                                        + c.get("catalog.table")
                                        + "' TBLPROPERTIES"),
                "Glue table location uses S3 rather than the account-ID warehouse");
        check(
                Generator.createTableSql(
                                glue.with("catalog.tableLocationRoot", "s3://benchmark/a'b"))
                        .contains("LOCATION 's3://benchmark/a''b/"),
                "table location escapes SQL quotes");
        OcsfCatalog cat = OcsfCatalog.INSTANCE;
        OcsfEvents events = new OcsfEvents(c);
        var schema = EventTable.generationSchema(c);
        check(cat.classes.length == 86, "all concrete OCSF classes");
        check(schema.length() == 207, "200 scalar + 5 benchmark + map + generation bucket");
        check(c.calibrated(), "the workload contract names a calibration profile");
        try {
            Config.load(Path.of("config/workloads/ocsf-64m-sort.properties")).validateWorkload();
            throw new AssertionError("Workload without a calibration profile accepted");
        } catch (IllegalArgumentException expected) {
        }
        var serializer = ExpressionEncoder.apply(schema).createSerializer();
        int uid = schema.fieldIndex("class_uid"),
                activity = schema.fieldIndex("activity_id"),
                type = schema.fieldIndex("type_uid");
        int attrs = schema.fieldIndex("attributes"),
                version = schema.fieldIndex("metadata__version");
        int samples = 0;
        Set<String> seenTypes = new HashSet<>();
        long maps = 0;
        for (var cls : cat.classes) {
            for (String aid : cls.byPath.get("activity_id").enumKeys) {
                long n = samples++;
                Row row = events.rowForClass(n, cls, Long.valueOf(aid));
                serializer.apply(row);
                check(row.getLong(uid) == cls.uid, "class_uid");
                check(row.getLong(activity) == Long.parseLong(aid), "activity_id");
                check(
                        row.getLong(type) == cls.uid * 100L + Long.parseLong(aid),
                        "type_uid classification formula");
                check(row.getString(version).equals("1.9.0"), "schema version");
                check(row.getString(4).equals(cls.name), "eventtype identity");
                seenTypes.add(cls.name + ":" + aid);
                for (var entry : row.<String, String>getJavaMap(attrs).entrySet()) {
                    check(
                            cls.byPath.containsKey(entry.getKey()),
                            "map key exists in OCSF: " + entry.getKey());
                    check(entry.getValue() != null, "non-null map value");
                    maps++;
                }
                check(
                        row.equals(events.rowForClass(n, cls, Long.valueOf(aid))),
                        "deterministic row values");
            }
        }
        check(maps > samples, "real overflow fields populated");
        Config changed = c.with("dataset.seed", "43");
        check(
                !Generator.inputFingerprint(c).equals(Generator.inputFingerprint(changed)),
                "dataset settings invalidate input fingerprint");
        Path temporary = Files.createTempDirectory("ocsf-effective-config-");
        try {
            Path file = temporary.resolve("job.properties");
            c.store(file);
            check(
                    Config.load(file)
                            .get(Config.CALIBRATION_JSON)
                            .equals(c.get(Config.CALIBRATION_JSON)),
                    "standalone effective config embeds the profile");
        } finally {
            try (var files = Files.walk(temporary)) {
                for (Path f : files.sorted(Comparator.reverseOrder()).toList()) Files.delete(f);
            }
        }
        System.out.println(
                "OCSF self-test passed: "
                        + cat.classes.length
                        + " classes, "
                        + seenTypes.size()
                        + " class/activity types, 200 promoted fields, "
                        + maps
                        + " schema-backed map values");
    }
}

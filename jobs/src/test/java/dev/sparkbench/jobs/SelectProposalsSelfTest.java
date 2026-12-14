package dev.sparkbench.jobs;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Execute the new SELECT templates on bounded local fixtures; no catalog or cloud is used. */
public final class SelectProposalsSelfTest {
    public static void main(String[] args) throws Exception {
        Map<String, String> queries = new HashMap<>();
        for (JsonNode query :
                new ObjectMapper().readTree(Path.of("sql/select/queries.json").toFile())) {
            queries.put(query.get("id").asText(), query.get("sql").asText());
        }
        try (SparkSession spark =
                SparkSession.builder()
                        .master("local[2]")
                        .appName("select-proposals-fixtures")
                        .config("spark.ui.enabled", "false")
                        .config("spark.sql.shuffle.partitions", "2")
                        .config("spark.sql.session.timeZone", "UTC")
                        .getOrCreate()) {
            spark.sparkContext().setLogLevel("ERROR");
            String values =
                    "('p1','a','s',10,NULL,'process_activity',1,'2026-01-01"
                        + " 12:00:00'),('n1','a','s',NULL,10,'network_activity',1,'2026-01-01"
                        + " 12:00:10'),('n2','a','s',NULL,10,'network_activity',1,'2026-01-01"
                        + " 12:00:20'),('d1','a','s',NULL,10,'dns_activity',1,'2026-01-01"
                        + " 12:00:05'),('d2','a','s',NULL,10,'dns_activity',1,'2026-01-01"
                        + " 12:00:07'),('p2','a','s',20,NULL,'process_activity',1,'2026-01-01"
                        + " 12:00:00'),('n3','a','s',NULL,20,'network_activity',1,'2026-01-01"
                        + " 12:06:00'),('p3','a','s',30,NULL,'process_activity',1,'2026-01-01"
                        + " 12:00:00'),('n4','a','s',NULL,30,'network_activity',1,'2026-01-01"
                        + " 11:59:59'),('d3','a','s',NULL,30,'dns_activity',1,'2026-01-01"
                        + " 12:00:01'),('p4','b','s',10,NULL,'process_activity',1,'2026-01-01"
                        + " 12:00:00'),('p5','a','other',10,NULL,'process_activity',1,'2026-01-01"
                        + " 12:00:00'),('p6','a','s',NULL,NULL,'process_activity',1,'2026-01-01"
                        + " 12:00:00'),('n5','a','s',NULL,NULL,'network_activity',1,'2026-01-01"
                        + " 12:00:03'),('p7','a','s',70,NULL,'process_activity',1,'2026-01-01"
                        + " 12:00:00'),('n7','a','s',NULL,70,'network_activity',1,'2026-01-01"
                        + " 12:05:00'),('p8','a','s',80,NULL,'process_activity',1,'2026-01-01"
                        + " 12:00:00'),('n8','a','s',NULL,80,'network_activity',1,'2026-01-01"
                        + " 12:00:00'),('d8','a','s',NULL,80,'dns_activity',1,'2026-01-01"
                        + " 12:00:00'),('p9','a','s',90,NULL,'process_activity',2,'2026-01-01"
                        + " 12:00:00')";
            spark.sql(
                    "CREATE OR REPLACE TEMP VIEW events AS SELECT"
                        + " eventid,cid,sid,process_pid,actor_pid,eventtype,activity_id,CAST(ts AS"
                        + " TIMESTAMP) AS eventtime FROM VALUES "
                            + values
                            + " AS v(eventid,cid,sid,process_pid,actor_pid,eventtype,activity_id,ts)");
            Map<String, String> parameters =
                    Map.of(
                            "table",
                            "events",
                            "process_pid",
                            "process_pid",
                            "actor_pid",
                            "actor_pid");
            List<Row> unmatched = spark.sql(render(queries.get("Q12"), parameters)).collectAsList();
            Set<String> ids =
                    unmatched.stream()
                            .map(row -> row.<String>getAs("eventid"))
                            .collect(Collectors.toSet());
            if (unmatched.size() != 6 || !ids.equals(Set.of("p2", "p3", "p4", "p5", "p6", "p7"))) {
                throw new AssertionError(
                        "Anti-join identity, NULL or time-bound semantics failed: " + unmatched);
            }
            List<Row> correlated =
                    spark.sql(render(queries.get("Q14"), parameters)).collectAsList();
            if (correlated.size() != 2)
                throw new AssertionError("Unexpected three-way cardinality: " + correlated);
            for (Row row : correlated) {
                int pid = row.getAs("pid");
                long expected = pid == 10 ? 2 : pid == 80 ? 1 : -1;
                if (row.<Long>getAs("dns_events") != expected
                        || row.<Long>getAs("network_events") != expected) {
                    throw new AssertionError("Raw streams multiplied or identities leaked: " + row);
                }
            }
            spark.sql(
                    "CREATE OR REPLACE TEMP VIEW map_events AS SELECT * FROM VALUES"
                        + " ('process_activity',map('alpha','1','literal.dotted','2','null_value',CAST(NULL"
                        + " AS STRING))),"
                        + "('process_activity',map('alpha','3')),('network_activity',map('beta','4')),('network_activity',CAST(map()"
                        + " AS MAP<STRING,STRING>)),('network_activity',CAST(NULL AS"
                        + " MAP<STRING,STRING>)) AS v(eventtype,attributes)");
            spark.sql(
                    "CREATE OR REPLACE TEMP VIEW variant_events AS SELECT eventtype,"
                            + "parse_json(to_json(attributes)) AS attributes FROM map_events");
            Map<String, String> expansion = new HashMap<>();
            expansion.put("table", "map_events");
            expansion.put("attribute_generator", "explode(e.attributes)");
            expansion.put("expanded_scope", "e.eventtype='process_activity'");
            expansion.put("expanded_keys", "'alpha','literal.dotted','null_value'");
            List<String> mapRows =
                    sorted(spark.sql(render(queries.get("Q13"), expansion)).collectAsList());
            expansion.put("table", "variant_events");
            expansion.put("attribute_generator", "variant_explode(e.attributes)");
            List<String> variantRows =
                    sorted(spark.sql(render(queries.get("Q13"), expansion)).collectAsList());
            List<String> expected =
                    List.of(
                            "[process_activity,alpha,2]",
                            "[process_activity,literal.dotted,1]",
                            "[process_activity,null_value,1]");
            if (!mapRows.equals(expected) || !variantRows.equals(expected)) {
                throw new AssertionError(
                        "MAP/VARIANT expansion differs: " + mapRows + " vs " + variantRows);
            }
            System.out.println(
                    "SELECT proposal fixtures passed: anti-join, MAP/VARIANT expansion and bounded"
                        + " three-way join");
        }
    }

    private static String render(String sql, Map<String, String> parameters) {
        for (var entry : parameters.entrySet())
            sql = sql.replace("{" + entry.getKey() + "}", entry.getValue());
        if (sql.contains("{")) throw new AssertionError("Unresolved SQL template: " + sql);
        return sql;
    }

    private static List<String> sorted(List<Row> rows) {
        return rows.stream().map(Row::toString).sorted().toList();
    }
}

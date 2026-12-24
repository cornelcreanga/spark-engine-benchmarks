package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.*;

/** Dialect adapter for the calibrated, bounded Iceberg workload. */
final class FlinkSql {
    static final String VERSION = "2.4.0", ICEBERG = "1.12.0";
    // The connector's build target is independent of the Flink engine version.
    static final String CONNECTOR = "iceberg-flink-runtime-2.3";

    private FlinkSql() {}

    // Replace syntax in trusted templates before inserting any calibrated strings.
    static String template(String id, String sql, String layout) {
        if (Set.of("Q33", "Q39", "Q43", "Q74", "Q75", "Q77").contains(id))
            sql = TrinoSql.template(id, sql);
        if (id.equals("Q72"))
            sql = sql.replace("lag(eventtime)", "lag(CAST(eventtime AS TIMESTAMP(6)))");
        if (layout.equals("map") && Set.of("Q39", "Q43", "Q77").contains(id)) sql = headers(sql);
        if (id.equals("Q79") && !sql.contains("percentile_approx"))
            sql =
                    "SELECT latency[1] AS p50, latency[2] AS p95 FROM (SELECT"
                        + " PERCENTILE(http_response__latency, ARRAY[0.5, 0.95]) AS latency FROM"
                        + " {table} WHERE eventtype = 'http_activity') quantiles";
        if (id.equals("Q85"))
            sql =
                    sql.replace(
                            "FROM dns FULL OUTER JOIN net USING (cid, sid, minute_ts)",
                            "FROM (SELECT cid, sid, minute_ts, lookups, contacts FROM dns FULL"
                                    + " OUTER JOIN net USING (cid, sid, minute_ts)) joined");
        if (id.equals("Q13"))
            sql =
                    sql.replace(
                                    ", LATERAL {attribute_generator} a",
                                    " CROSS JOIN UNNEST(e.attributes) AS a(attr_key, attr_value)")
                            .replace("a.key", "a.attr_key");
        return sql.replaceAll("/\\*\\+ [^*]*\\*/", "")
                .replaceAll("INTERVAL (\\d+) (MINUTE|SECOND)S?\\b", "INTERVAL '$1' $2")
                .replace("date_trunc('minute',eventtime)", "FLOOR(eventtime TO MINUTE)")
                .replace("date_trunc('minute', eventtime)", "FLOOR(eventtime TO MINUTE)")
                .replace("date_trunc('minute', e.eventtime)", "FLOOR(e.eventtime TO MINUTE)")
                .replace("grouping_id(", "grouping(");
    }

    private static String unsupported(JsonNode s) {
        String variant = s.required("case").asText();
        if (variant.endsWith("-off")) return "Spark-only optimizer toggle";
        if (variant.endsWith("-anti")) return "Explicit LEFT ANTI JOIN syntax control";
        if (Set.of("mixed", "variant").contains(s.path("table").asText()))
            return "Iceberg VARIANT layout is outside this Flink adapter";
        return switch (s.required("query").asText()) {
            case "Q29" -> "No equivalent approximate distinct and percentile estimators";
            case "Q79" ->
                    variant.equals("approx")
                            ? "No equivalent approximate percentile estimator"
                            : null;
            case "Q38" -> "Filter and transform header arrays with a lambda";
            case "Q40" -> "Fold a header array within each row";
            case "Q51" -> "Canonical MAP serialization";
            case "Q78" -> variant.equals("typed") ? "Typed JSON array conversion" : null;
            default -> null;
        };
    }

    // Unlike the nested layout, MAP headers are an array of JSON objects encoded as strings.
    private static String headers(String sql) {
        return sql.replace("h(name,value)", "h(header_json)")
                .replace("head(name,value)", "head(header_json)")
                .replace("h.name", "JSON_VALUE(h.header_json,'$.name')")
                .replace("h.value", "JSON_VALUE(h.header_json,'$.value')")
                .replace("head.name", "JSON_VALUE(head.header_json,'$.name')")
                .replace("head.value", "JSON_VALUE(head.header_json,'$.value')");
    }

    static ArrayNode translate(ArrayNode statements, JsonNode tables, ArrayNode excluded) {
        Map<String, String> pins = new HashMap<>();
        tables.forEach(t -> pins.put(t.required("name").asText(), t.required("snapshot").asText()));
        ArrayNode out = JSON.createArrayNode();
        for (JsonNode s : statements) {
            String reason = unsupported(s);
            ObjectNode result = s.deepCopy();
            if (reason != null) {
                result.remove("sql");
                excluded.add(result.put("reason", reason));
            } else {
                String sql = s.required("sql").asText();
                if (s.path("query").asText().equals("Q70"))
                    sql =
                            sql.replace(
                                    " AS k WHERE false",
                                    " AS k FROM (VALUES (1)) AS t(dummy) WHERE false");
                out.add(result.put("sql", translate(sql, pins)));
            }
        }
        return out;
    }

    private static final Set<String> QUOTED =
            Set.of(
                    "bytes",
                    "domain",
                    "matches",
                    "minute",
                    "previous",
                    "time",
                    "version",
                    "value",
                    "key");

    static String translate(String sql, Map<String, String> pins) {
        List<String> words = SqlTokens.tokens(sql, "`");
        List<String> out = new ArrayList<>();
        int scans = 0;
        for (int i = 0; i < words.size(); i++) {
            String w = words.get(i);
            if (w.equals("bench") && i + 1 < words.size() && words.get(i + 1).equals(".")) {
                require(
                        i + 8 < words.size()
                                && words.subList(i + 5, i + 8)
                                        .equals(List.of("VERSION", "AS", "OF")),
                        "Flink source requires a snapshot");
                String table = String.join("", words.subList(i, i + 5)),
                        snapshot = words.get(i + 8);
                require(
                        snapshot.matches("[1-9][0-9]*") && snapshot.equals(pins.get(table)),
                        "SQL snapshot differs from inventory");
                out.add(
                        "`"
                                + table.replace(".", "`.`")
                                + "` /*+ OPTIONS('snapshot-id'='"
                                + snapshot
                                + "') */");
                i += 8;
                scans++;
            } else if (w.equalsIgnoreCase("element_at") && i + 5 < words.size()) {
                int start = i + 2, comma = start;
                while (comma < words.size() && !words.get(comma).equals(",")) comma++;
                require(
                        comma + 2 < words.size()
                                && words.get(start - 1).equals("(")
                                && words.get(comma - 1).equals("attributes")
                                && words.get(comma + 1).startsWith("'")
                                && words.get(comma + 2).equals(")"),
                        "Expected a MAP key literal");
                out.add(
                        String.join("", words.subList(start, comma))
                                + "["
                                + words.get(comma + 1)
                                + "]");
                i = comma + 2;
            } else if (w.equals("RLIKE")) {
                int start = out.size() - 1;
                if (out.get(start).equals(")")) {
                    int depth = 1;
                    while (depth > 0) {
                        String t = out.get(--start);
                        if (t.equals(")")) depth++;
                        if (t.equals("(")) depth--;
                    }
                    require(
                            out.get(--start).equalsIgnoreCase("coalesce"),
                            "Unsupported RLIKE expression");
                }
                String regex = words.get(++i);
                require(regex.startsWith("'"), "Expected a regex literal");
                out.set(start, "REGEXP(" + out.get(start));
                out.add("," + regex + ")");
            } else if (w.equals(".")
                    && i > 0
                    && i + 1 < words.size()
                    && words.get(i - 1).matches("[0-9]+")
                    && words.get(i + 1).matches("[0-9]+[Dd]?")) {
                out.set(
                        out.size() - 1,
                        words.get(i - 1) + "." + words.get(++i).replaceAll("[Dd]$", ""));
            } else if (w.equals("get_json_object")) out.add("JSON_VALUE");
            else if (w.equalsIgnoreCase("length")) out.add("CHAR_LENGTH");
            else if (QUOTED.contains(w) && (i + 1 == words.size() || !words.get(i + 1).equals("(")))
                out.add("`" + w + "`");
            else out.add(w);
        }
        require(scans > 0, "Unpinned input");
        return String.join(" ", out);
    }
}

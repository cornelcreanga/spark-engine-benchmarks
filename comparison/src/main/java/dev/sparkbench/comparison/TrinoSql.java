package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.require;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Dialect changes for the checked-in queries only. Keep sampled strings and identifiers intact. */
final class TrinoSql {
    private TrinoSql() {}

    static String template(String id, String sql) {
        return switch (id) {
            case "Q29" ->
                    "WITH rates AS (SELECT sid,count(*) n FROM {table} GROUP BY sid) SELECT"
                        + " approx_distinct(sid,CAST(2 AS DOUBLE)/100)"
                        + " machines,approx_percentile(n,CAST(95 AS DOUBLE)/100) p95 FROM rates";
            case "Q33" ->
                    "SELECT e.eventtype,count(*) n FROM {table} e WHERE EXISTS (SELECT 1 FROM"
                        + " {inventory} m WHERE e.cid=m.cid AND e.sid=m.sid AND m.is_critical AND"
                        + " m.region={region}) GROUP BY e.eventtype";
            case "Q38" ->
                    "SELECT eventid,json_format(CAST(transform(filter({headers},h -> h.name LIKE"
                            + " 'X-Tag-%'),h -> upper(h.value)) AS JSON)) tags FROM {table} WHERE"
                            + " eventtype='http_activity'";
            case "Q39" ->
                    "SELECT h.name,count(*) n,sum(length(h.value)) chars FROM {table} CROSS JOIN"
                            + " UNNEST({headers}) AS h(name,value) WHERE eventtype='http_activity'"
                            + " GROUP BY h.name";
            case "Q40" ->
                    "SELECT cid,sum(reduce({headers},CAST(0 AS BIGINT),(acc,h) ->"
                            + " acc+length(h.value),s -> s)) chars FROM {table} WHERE"
                            + " eventtype='http_activity' GROUP BY cid";
            case "Q43" ->
                    "WITH h AS (SELECT head.value host FROM {table} CROSS JOIN UNNEST({headers}) AS"
                        + " head(name,value) WHERE eventtype='http_activity' AND head.name='Host')"
                        + " SELECT d.domain,count(*) n FROM h JOIN {domains} d ON h.host=d.domain"
                        + " GROUP BY d.domain";
            case "Q51" ->
                    sql.replace(
                            "to_json(map_from_entries(array_sort(map_entries(attributes))))",
                            "CASE WHEN attributes IS NULL THEN NULL ELSE"
                                + " concat('{',array_join(transform(array_sort(map_keys(attributes)),k"
                                + " -> concat(json_format(CAST(k AS"
                                + " JSON)),':',coalesce(json_format(CAST(element_at(attributes,k)"
                                + " AS JSON)),'null'))),','),'}') END");
            default ->
                    sql.replaceAll("/\\*\\+ [^*]*\\*/", "")
                            .replaceAll("INTERVAL (\\d+) (MINUTE|SECOND)S?\\b", "INTERVAL '$1' $2")
                            .replace("array_contains(", "contains(")
                            .replace("grouping_id(", "grouping(");
        };
    }

    private static boolean word(char c) {
        return Character.isLetterOrDigit(c) || c == '_';
    }

    private static List<String> tokens(String sql) {
        List<String> result = new ArrayList<>();
        int i = 0;
        while (i < sql.length()) {
            int start = i;
            char c = sql.charAt(i++);
            if (Character.isWhitespace(c)) continue;
            if (word(c)) {
                while (i < sql.length() && word(sql.charAt(i))) i++;
            } else if (c == '\'' || c == '`') {
                StringBuilder value = new StringBuilder();
                while (true) {
                    require(i < sql.length(), "Unterminated string");
                    char next = sql.charAt(i++);
                    if (next == c) {
                        if (i == sql.length() || sql.charAt(i) != c) break;
                        i++;
                    } else if (next == '\\' && c == '\'') {
                        char escape = sql.charAt(i++);
                        next =
                                switch (escape) {
                                    case 'n' -> '\n';
                                    case 'r' -> '\r';
                                    case 't' -> '\t';
                                    case 'b' -> '\b';
                                    case '0' -> '\0';
                                    case 'Z' -> 26;
                                    default -> escape;
                                };
                    }
                    value.append(next);
                }
                String quote = c == '\'' ? "'" : "\"";
                result.add(quote + value.toString().replace(quote, quote + quote) + quote);
                continue;
            } else if (i < sql.length()
                    && List.of("->", ">=", "<=", "<>", "!=").contains(sql.substring(start, i + 1)))
                i++;
            result.add(sql.substring(start, i));
        }
        require(
                !result.isEmpty()
                        && List.of("SELECT", "WITH").contains(result.get(0))
                        && !result.contains(";"),
                "Expected one SELECT/WITH");
        return result;
    }

    static String translate(String sql, Map<String, String> pins) {
        List<String> tokens = tokens(sql);
        int versions = 0;
        for (int i = 0; i < tokens.size(); i++) {
            if (tokens.get(i).equals("VERSION")) {
                require(
                        i >= 5
                                && i + 3 < tokens.size()
                                && tokens.get(i + 1).equals("AS")
                                && tokens.get(i + 2).equals("OF")
                                && tokens.get(i + 3)
                                        .equals(
                                                pins.get(
                                                        String.join("", tokens.subList(i - 5, i)))),
                        "SQL snapshot differs from inventory");
                tokens.set(i, "FOR VERSION");
                versions++;
            } else if (tokens.get(i).equals("RLIKE")) {
                int start = i - 1;
                if (tokens.get(start).equals(")")) {
                    int depth = 1;
                    while (depth > 0) {
                        String t = tokens.get(--start);
                        if (t.equals(")")) depth++;
                        if (t.equals("(")) depth--;
                    }
                    require(
                            tokens.get(--start).equalsIgnoreCase("coalesce"),
                            "Unsupported RLIKE expression");
                }
                require(tokens.get(i + 1).startsWith("'"), "Expected a regex literal");
                tokens.set(start, "regexp_like ( " + tokens.get(start));
                tokens.set(i, ",");
                tokens.set(i + 1, tokens.get(i + 1) + " )");
            }
        }
        require(versions > 0, "Unpinned input");
        return String.join(" ", tokens)
                .replace(
                        ", LATERAL explode ( e . attributes ) a",
                        "CROSS JOIN UNNEST(e.attributes) AS a(key,value)")
                .replace(
                        "ORDER BY launches DESC , cid , executable LIMIT",
                        "ORDER BY launches DESC NULLS LAST,cid ASC NULLS FIRST,executable ASC NULLS"
                                + " FIRST LIMIT")
                .replace("ORDER BY minute )", "ORDER BY minute ASC NULLS FIRST )");
    }
}

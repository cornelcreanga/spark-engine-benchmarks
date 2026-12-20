package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Render the registered cases from a calibrated analytics export, without a Spark session. */
final class Workload {
    private static final Pattern PARAMETER = Pattern.compile("\\{([a-z_0-9]+)\\}");
    private static final Map<String, String> HTTP =
            Map.of(
                    "domain",
                    "http_request.url.domain",
                    "url",
                    "http_request.url.url_string",
                    "agent",
                    "http_request.user_agent",
                    "categories",
                    "http_request.url.categories",
                    "headers",
                    "http_request.http_headers");
    private static final List<String> KINDS =
            List.of("file_activity", "http_activity", "network_activity", "process_activity");

    static ArrayNode registry() throws IOException {
        ArrayNode queries = JSON.createArrayNode();
        for (String file : List.of("queries.json", "analytics-v1.json")) {
            for (JsonNode row : read(Path.of("sql/select", file))) {
                ObjectNode q = (ObjectNode) row;
                if (q.has("analyticsPredicate")) {
                    q.put(
                            "sql",
                            q.required("sql").asText()
                                    + " AND "
                                    + q.remove("analyticsPredicate").asText());
                    q.put(
                            "description",
                            q.required("description").asText()
                                    + " Require the first contact within one second after the first"
                                    + " lookup.");
                }
                queries.add(q);
            }
        }
        return queries;
    }

    static ObjectNode inventory(Path root, JsonNode export) throws IOException {
        JsonNode state = read(root.resolve("prepared.json"));
        require(
                "analytics-v1".equals(state.path("version").asText())
                        && state.required("sourceFingerprint")
                                .equals(export.required("sourceFingerprint"))
                        && state.required("tables").size() == export.required("snapshots").size(),
                "Prepared source changed");
        ObjectNode result = object();
        var fields = state.get("tables").fields();
        while (fields.hasNext()) {
            var entry = fields.next();
            String key = entry.getKey();
            JsonNode table = entry.getValue(), snapshot = table.required("snapshot");
            String name = table.required("table").asText();
            require(
                    name.matches("bench\\.[a-z_][a-z0-9_]*\\.[a-z_][a-z0-9_]*")
                            && snapshot.isIntegralNumber()
                            && snapshot.longValue() > 0
                            && snapshot.equals(export.get("snapshots").required(key)),
                    "Invalid table or snapshot for " + key);
            Path folder =
                    root.resolve("warehouse")
                            .resolve(name.substring(6).replace('.', '/'))
                            .resolve("metadata");
            int version =
                    Integer.parseInt(Files.readString(folder.resolve("version-hint.text")).strip());
            Path location = folder.resolve("v" + version + ".metadata.json");
            JsonNode metadata = read(location);
            require(
                    metadata.at("/properties/benchmark.input.fingerprint")
                                    .equals(state.get("sourceFingerprint"))
                            && metadata.required("current-snapshot-id").equals(snapshot)
                            && metadata.at("/refs/benchmark_input/snapshot-id")
                                    .equals(
                                            table.has("inputSnapshot")
                                                    ? table.get("inputSnapshot")
                                                    : snapshot)
                            && (!Set.of("map", "variant", "mixed", "nested").contains(key)
                                    || metadata.at("/refs/select_sorted/snapshot-id")
                                            .equals(snapshot)),
                    "Source, snapshot or tag changed for " + key);
            result.set(
                    key,
                    object(
                            "name",
                            name,
                            "snapshot",
                            snapshot,
                            "metadata",
                            root.relativize(location).toString()));
        }
        return result;
    }

    static ArrayNode load(
            Path folder, JsonNode export, JsonNode tables, List<String> ids, boolean trino)
            throws Exception {
        byte[] raw = Files.readAllBytes(folder.resolve("parameters.json"));
        String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(raw));
        require(
                digest.equals(export.required("parametersSha256").asText()),
                "Exported parameters changed");
        ArrayNode suite = registry();
        require(
                suite.equals(read(folder.resolve("query-suite.json"))),
                "Registry changed since calibration");
        return render(suite, (ObjectNode) JSON.readTree(raw), tables, ids, trino);
    }

    static String literal(String text) {
        return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'";
    }

    private static String fill(String template, JsonNode values) {
        return PARAMETER
                .matcher(template)
                .replaceAll(m -> Matcher.quoteReplacement(values.required(m.group(1)).asText()));
    }

    private static void http(ObjectNode p, String layout, boolean trino) {
        HTTP.forEach(
                (name, path) -> {
                    String type =
                            switch (name) {
                                case "categories" -> trino ? "ARRAY(VARCHAR)" : "array<string>";
                                case "headers" ->
                                        trino
                                                ? "ARRAY(ROW(name VARCHAR,value VARCHAR))"
                                                : "array<struct<name:string,value:string>>";
                                default -> trino ? "VARCHAR" : "string";
                            };
                    boolean mixed = layout.equals("mixed");
                    String expr;
                    if (layout.equals("variant") || (mixed && name.equals("url"))) {
                        String column = mixed ? "extra" : "attributes";
                        expr =
                                trino
                                        ? "TRY_CAST(" + column + "['" + path + "'] AS " + type + ")"
                                        : "try_variant_get("
                                                + column
                                                + ","
                                                + literal("$['" + path + "']")
                                                + ","
                                                + literal(type)
                                                + ")";
                    } else if (layout.equals("nested") || (mixed && !name.equals("agent"))) {
                        expr = "http." + name;
                    } else {
                        expr = "element_at(attributes,'" + path + "')";
                        if (name.equals("categories") || name.equals("headers"))
                            expr =
                                    trino
                                            ? "CAST(json_parse(" + expr + ") AS " + type + ")"
                                            : "from_json("
                                                    + expr
                                                    + ",'"
                                                    + type
                                                    + "',map('mode','FAILFAST'))";
                    }
                    p.put(name, expr);
                });
    }

    static ArrayNode render(
            JsonNode registry,
            ObjectNode params,
            JsonNode tables,
            List<String> ids,
            boolean trino) {
        ObjectNode p = params.deepCopy();
        Map<String, String> pins = new HashMap<>();
        tables.fields()
                .forEachRemaining(
                        e -> {
                            String name = e.getValue().required("name").asText(),
                                    snapshot = e.getValue().required("snapshot").asText();
                            p.put(e.getKey(), name + " VERSION AS OF " + snapshot);
                            pins.put(name, snapshot);
                        });
        // Keep payloads typed. Canonicalizing a MAP belongs to verification, except when
        // explicitly requested by a query such as Q51.
        p.put("attribute_payload", "attributes");
        p.put(
                "wide_fields",
                p.required("wide_fields")
                        .asText()
                        .replace(
                                "ocsf_typed_map_digest(eventtype,attributes) AS attributes",
                                "attributes"));
        ArrayNode result = JSON.createArrayNode();
        Set<String> rendered = new HashSet<>(), labels = new HashSet<>();
        for (JsonNode q : registry) {
            String id = q.required("id").asText();
            if (!ids.contains(id)) continue;
            for (JsonNode layoutNode :
                    q.has("layouts") ? q.get("layouts") : JSON.createArrayNode().add("map")) {
                String layout = layoutNode.asText();
                if (!tables.has(layout)) continue;
                p.set("table", p.get(layout));
                http(p, layout, trino);
                String table =
                        switch (id) {
                            case "Q26" -> "enrichment";
                            case "Q28" -> "versions";
                            case "Q32" -> "aligned";
                            default -> layout;
                        };
                for (var entry : cases(q, p, trino).entrySet()) {
                    String sql = entry.getValue();
                    if (trino) sql = TrinoSql.translate(sql, pins);
                    ObjectNode statement =
                            object("query", id, "table", table, "case", entry.getKey(), "sql", sql);
                    require(labels.add(label(statement)), "Duplicate case");
                    rendered.add(id);
                    result.add(statement);
                }
            }
        }
        require(
                !result.isEmpty() && rendered.size() == ids.size(),
                "Duplicate or unsupported query IDs");
        return result;
    }

    private static Map<String, String> cases(JsonNode q, ObjectNode p, boolean trino) {
        String id = q.get("id").asText();
        String template = q.required("sql").asText();
        if (trino) template = TrinoSql.template(id, template);
        Map<String, String> cases = new LinkedHashMap<>();
        if (id.equals("Q62")) {
            for (String form : List.of("compact", "expanded"))
                cases.put(
                        form,
                        fill(template, p.put("policy_columns", policy(form.equals("expanded")))));
        } else if (q.has("branchCounts")) {
            for (JsonNode n : q.get("branchCounts"))
                cases.put("branches-" + n, union(template, p, n.intValue()));
        } else if (q.has("points")) {
            for (JsonNode point : q.get("points")) {
                String tier = point.asText();
                JsonNode values = p.required("points").required(tier);
                for (String k : List.of("id", "cid", "sid", "kind"))
                    p.put(k, literal(values.required(k).asText()));
                addSuffixes(cases, tier + "-", q, template, p);
            }
        } else if (q.has("listSizes")) {
            for (JsonNode n : q.get("listSizes")) {
                p.set("domain_list", p.required("domains_" + n));
                cases.put("in-" + n, fill(template, p));
            }
        } else if (q.has("widths")) {
            String fields = p.required("wide_fields").asText();
            for (JsonNode width : q.get("widths")) {
                String projection =
                        width.isInt()
                                ? Arrays.stream(fields.split(","))
                                        .limit(width.intValue())
                                        .collect(Collectors.joining(","))
                                : fields;
                cases.put(width.asText(), fill(template, p.put("projection", projection)));
            }
        } else {
            addSuffixes(cases, "", q, template, p);
            q.path("variants")
                    .fields()
                    .forEachRemaining(
                            e ->
                                    cases.put(
                                            e.getKey(),
                                            fill(
                                                    trino
                                                            ? TrinoSql.template(
                                                                    id, e.getValue().asText())
                                                            : e.getValue().asText(),
                                                    p)));
        }
        return cases;
    }

    private static void addSuffixes(
            Map<String, String> cases, String prefix, JsonNode q, String template, JsonNode p) {
        cases.put(prefix + "base", fill(template, p));
        q.path("suffixes")
                .fields()
                .forEachRemaining(
                        e ->
                                cases.put(
                                        prefix + e.getKey(),
                                        fill(template + e.getValue().asText(), p)));
    }

    private static String union(String template, ObjectNode p, int n) {
        List<String> customers = new ArrayList<>();
        p.required("union_customers").forEach(v -> customers.add(v.asText()));
        require(
                new HashSet<>(customers).size() == 8
                        && customers.size() == 8
                        && Set.of(1, 8, 32).contains(n),
                "Invalid Q63 panel");
        StringJoiner union = new StringJoiner("\nUNION ALL\n");
        for (int i = 0; i < n; i++) {
            List<String> ids = n == 1 ? customers : List.of(customers.get(n == 8 ? i : i / 4));
            List<String> types = n == 32 ? List.of(KINDS.get(i % 4)) : KINDS;
            union.add(
                    fill(
                            template,
                            p.put(
                                            "customers",
                                            ids.stream()
                                                    .map(Workload::literal)
                                                    .collect(Collectors.joining(",")))
                                    .put(
                                            "event_types",
                                            types.stream()
                                                    .map(Workload::literal)
                                                    .collect(Collectors.joining(",")))));
        }
        return union.toString();
    }

    private static String policy(boolean expanded) {
        String prefix = "machine_signals.";
        String score = prefix + "inventory_risk_score";
        String[] yes = {
            prefix + "is_critical_asset",
            prefix + "outbound_network_bytes > " + prefix + "inbound_network_bytes",
            prefix + "http_error_count > 0"
        };
        String[] no = {
            "NOT " + yes[0], yes[1].replace(" > ", " <= "), yes[2].replace(" > ", " = ")
        };
        int[] bonus = {8, 6, 4};
        StringJoiner columns = new StringJoiner(",\n");
        for (int threshold = 20; threshold < 104; threshold += 3) {
            StringJoiner rules = new StringJoiner("\n    OR ");
            for (int flags = 0; flags < (expanded ? 8 : 1); flags++) {
                int limit = threshold;
                StringBuilder rule = new StringBuilder(expanded ? "(" : score);
                for (int i = 0; i < 3; i++) {
                    if (expanded) {
                        boolean on = (flags & (4 >> i)) != 0;
                        if (on) limit -= bonus[i];
                        rule.append(on ? yes[i] : no[i]).append(" AND ");
                    } else
                        rule.append(" + CASE WHEN ")
                                .append(yes[i])
                                .append(" THEN ")
                                .append(bonus[i])
                                .append(" ELSE 0 END");
                }
                rules.add(rule + (expanded ? score : "") + " >= " + limit + (expanded ? ")" : ""));
            }
            columns.add(
                    "SUM(CASE WHEN "
                            + rules
                            + " THEN CASE WHEN machine_signals.is_critical_asset THEN 2 ELSE 1 END"
                            + " ELSE 0 END) AS risk_"
                            + threshold);
        }
        return columns.toString();
    }
}

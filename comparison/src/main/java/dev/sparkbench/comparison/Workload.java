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
        return registry(false);
    }

    static ArrayNode registry(boolean extended) throws IOException {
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
        if (extended)
            queries.addAll((ArrayNode) read(Path.of("sql/select/analytics-extended.json")));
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

    enum Dialect {
        SPARK,
        LAKESERVE,
        TRINO,
        FLINK;

        String template(String id, String sql, String layout) {
            return switch (this) {
                case SPARK -> sql;
                case LAKESERVE -> LakeserveSql.template(id, sql);
                case TRINO -> TrinoSql.template(id, sql);
                case FLINK -> FlinkSql.template(id, sql, layout);
            };
        }
    }

    // Existing exports contain the entire registry. Accept the exact prior definitions
    // of these cases without editing the export or executing its historical SQL.
    private static boolean priorJoin(JsonNode current, JsonNode exported) {
        if (!"unhinted".equals(current.path("defaultCase").asText())) return false;
        String id = current.required("id").asText();
        String hint =
                switch (id) {
                    case "Q23" -> "/*+ BROADCAST(m) */ ";
                    case "Q25", "Q32" -> "/*+ MERGE(e,x) */ ";
                    case "Q26" -> "/*+ MERGE(x,p) */ ";
                    default -> null;
                };
        if (hint == null) return false;
        ObjectNode prior = current.deepCopy();
        prior.remove("defaultCase");
        String sql = current.required("sql").asText();
        // Q26 has a SELECT in its CTE before the SELECT that had the hint.
        int offset = sql.lastIndexOf("SELECT ") + "SELECT ".length();
        prior.put("sql", sql.substring(0, offset) + hint + sql.substring(offset));
        if (id.equals("Q25")) {
            String description =
                    "Aggregate enrichment risk by tenant and classification with a merge join.";
            prior.put("description", description).put("featureDescription", description);
        }
        return prior.equals(exported);
    }

    private static boolean matchesRegistry(ArrayNode suite, JsonNode exported) {
        if (suite.equals(exported)) return true;
        if (!exported.isArray() || exported.size() != suite.size()) return false;
        var oldQ54 =
                object(
                        "id", "Q54",
                        "name", "unordered-limit",
                        "description", "Return any 100 events for the same customer and projection as Q19.",
                        "feature", "unordered-limit",
                        "featureDescription",
                                "Check how much input the scan can avoid when no ordering is required.",
                        "sql",
                                "SELECT eventtime,eventid,eventtype,severity_id FROM {table} WHERE cid={customer} LIMIT 100");
        for (int i = 0; i < suite.size(); i++) {
            JsonNode current = suite.get(i);
            if (current.equals(exported.get(i)) || priorJoin(current, exported.get(i))) continue;
            if (!current.path("id").asText().equals("Q54") || !oldQ54.equals(exported.get(i)))
                return false;
        }
        return true;
    }

    static ArrayNode load(
            Path folder,
            JsonNode export,
            JsonNode tables,
            List<String> ids,
            String onlyCase,
            Dialect dialect)
            throws Exception {
        byte[] raw = Files.readAllBytes(folder.resolve("parameters.json"));
        String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(raw));
        require(
                digest.equals(export.required("parametersSha256").asText()),
                "Exported parameters changed");
        // The entire export determines the registry, even for a single-query replay.
        boolean extended = false, skewJoin = false;
        for (JsonNode id : export.at("/selection/ids")) {
            if (id.asText().matches("Q(6[4-9]|7[0-9]|8[0-8])")) extended = true;
            if (id.asText().equals("Q88")) skewJoin = true;
        }
        ArrayNode suite = registry(extended);
        JsonNode saved = read(folder.resolve("query-suite.json"));
        // Existing Q64–Q87 exports predate the optional final entry. Keep every
        // original row checked and never add Q88 to their calibrated selection.
        if (extended && !skewJoin && saved.size() == 87 && suite.size() == 88
                && suite.at("/87/id").asText().equals("Q88")) suite.remove(87);
        require(matchesRegistry(suite, saved), "Registry changed since calibration");
        if (onlyCase != null) require(ids.size() == 1, "--case requires one query ID");
        ArrayNode statements = render(suite, (ObjectNode) JSON.readTree(raw), tables, ids, dialect);
        if (onlyCase == null) return statements;
        ArrayNode selected = JSON.createArrayNode();
        for (JsonNode statement : statements)
            if (onlyCase.equals(statement.required("case").asText())) selected.add(statement);
        require(!selected.isEmpty(), "Unknown or unavailable case for " + ids.get(0));
        return selected;
    }

    static String literal(String text) {
        return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'";
    }

    private static String fill(String template, JsonNode values) {
        return PARAMETER
                .matcher(template)
                .replaceAll(m -> Matcher.quoteReplacement(values.required(m.group(1)).asText()));
    }

    private static void http(ObjectNode p, String layout, Dialect dialect) {
        boolean trino = dialect == Dialect.TRINO;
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
                        if (name.equals("categories") || name.equals("headers")) {
                            if (dialect == Dialect.FLINK) {
                                p.put(
                                        name,
                                        "JSON_QUERY("
                                                + expr
                                                + ", '$' RETURNING ARRAY<STRING> ERROR ON ERROR)");
                                return;
                            }
                            expr =
                                    trino
                                            ? "CAST(json_parse(" + expr + ") AS " + type + ")"
                                            : "from_json("
                                                    + expr
                                                    + ",'"
                                                    + type
                                                    + "',map('mode','FAILFAST'))";
                        }
                    }
                    p.put(name, expr);
                });
    }

    static ArrayNode render(
            JsonNode registry,
            ObjectNode params,
            JsonNode tables,
            List<String> ids,
            Dialect dialect) {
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
                "path_set",
                dialect == Dialect.TRINO || dialect == Dialect.FLINK
                        ? "array_agg(DISTINCT file__path) FILTER (WHERE file__path IS NOT NULL)"
                        : "collect_set(file__path)");
        p.put(
                "path_list",
                dialect == Dialect.TRINO || dialect == Dialect.FLINK
                        ? "array_agg(file__path) FILTER (WHERE file__path IS NOT NULL)"
                        : "collect_list(file__path)");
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
                http(p, layout, dialect);
                String table =
                        switch (id) {
                            case "Q26" -> "enrichment";
                            case "Q28" -> "versions";
                            case "Q32" -> "aligned";
                            default -> layout;
                        };
                for (var entry : cases(q, p, dialect, layout).entrySet()) {
                    String sql = entry.getValue();
                    if (dialect == Dialect.TRINO) sql = TrinoSql.translate(sql, pins);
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

    private static Map<String, String> cases(
            JsonNode q, ObjectNode p, Dialect dialect, String layout) {
        String id = q.get("id").asText();
        String template = dialect.template(id, q.required("sql").asText(), layout);
        Map<String, String> cases = new LinkedHashMap<>();
        if (q.has("panel")) {
            for (JsonNode row : p.required(q.get("panel").asText())) {
                ObjectNode values = p.deepCopy().setAll((ObjectNode) row);
                String prefix = row.required("label").asText() + "-";
                cases.put(prefix + "base", fill(template, values));
                var variants = q.required("variants").fields();
                while (variants.hasNext()) {
                    var variant = variants.next();
                    String name = variant.getKey();
                    // These controls exercise Spark-specific operators or session switches.
                    if (dialect == Dialect.TRINO && (name.equals("off") || name.equals("anti")))
                        continue;
                    String sql = variant.getValue().asText();
                    cases.put(prefix + name, fill(dialect.template(id, sql, layout), values));
                }
            }
        } else if (id.equals("Q62")) {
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
                                                    dialect.template(
                                                            id, e.getValue().asText(), layout),
                                                    p)));
        }
        return cases;
    }

    private static void addSuffixes(
            Map<String, String> cases, String prefix, JsonNode q, String template, JsonNode p) {
        cases.put(prefix + q.path("defaultCase").asText("base"), fill(template, p));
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

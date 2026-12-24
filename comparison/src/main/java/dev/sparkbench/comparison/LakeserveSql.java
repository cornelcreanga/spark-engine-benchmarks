package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.util.Set;

final class LakeserveSql {
    // Bind the exploded struct before filtering its members. Lakeserve resolves WHERE before
    // the LATERAL VIEW alias in the original Spark form of Q43.
    static String template(String id, String sql) {
        if (!id.equals("Q43")) return sql;
        String original =
                "WITH h AS (SELECT head.value host FROM {table} LATERAL VIEW explode({headers}) a"
                        + " AS head WHERE eventtype='http_activity' AND head.name='Host')";
        require(sql.startsWith(original), "Unexpected Q43 template");
        return "WITH expanded AS (SELECT explode({headers}) AS head FROM {table} WHERE"
                + " eventtype='http_activity'), h AS (SELECT head.value host FROM expanded WHERE"
                + " head.name='Host')"
                + sql.substring(original.length());
    }

    static byte[] body(String sql) throws IOException {
        return JSON.writeValueAsBytes(object("sql", "EXPLAIN ANALYZE " + sql));
    }

    static ArrayNode select(ArrayNode statements, ArrayNode excluded) throws IOException {
        var selected = JSON.createArrayNode();
        for (JsonNode s : statements) {
            String id = s.required("query").asText();
            String reason = null;
            if (s.required("case").asText().endsWith("-off"))
                reason = "Spark-only optimizer toggle";
            else if (id.equals("Q29"))
                reason = "approx_count_distinct cannot honor the requested relative error";
            else if (s.required("table").asText().equals("variant")
                    && Set.of("Q37", "Q38", "Q39", "Q40", "Q43").contains(id))
                reason = "try_variant_get cannot decode the requested Spark array type";
            else if (Set.of("Q13", "Q39", "Q77").contains(id))
                reason = "Lakeserve 0.2.1 cannot distribute this UnnestExec";
            else if (id.equals("Q16") && s.required("case").asText().equals("base"))
                reason = "Metadata-only count has no worker stage";
            else if (id.equals("Q54"))
                reason = "Lakeserve 0.2.1 keeps this limited scan on the coordinator";
            else if (body(s.required("sql").asText()).length > 1048576)
                reason = "SQL exceeds the 1 MiB HTTP request limit";
            if (reason == null) selected.add(s);
            else {
                ObjectNode skip = s.deepCopy();
                skip.remove("sql");
                excluded.add(skip.put("reason", reason));
            }
        }
        return selected;
    }
}

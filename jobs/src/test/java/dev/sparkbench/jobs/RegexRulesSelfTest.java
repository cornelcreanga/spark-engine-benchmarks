package dev.sparkbench.jobs;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.re2j.Pattern;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** Compile benchmark patterns with RE2/J and verify inert fixtures in both regex engines. */
public final class RegexRulesSelfTest {
    public static void main(String[] args) throws Exception {
        ObjectMapper json = new ObjectMapper();
        List<JsonNode> rules = new ArrayList<>();
        json.readTree(Path.of("sql/select/regex-rules.json").toFile()).forEach(rules::add);
        rules.add(json.readTree(Path.of("sql/select/powershell-hunt.json").toFile()));
        for (JsonNode rule : rules) {
            String expression = rule.get("pattern").asText();
            // Avoid inline flags and constructs that trigger Comet's compatibility dispatcher.
            if (expression.replace("(?:", "").contains("(?")) {
                throw new AssertionError(
                        "Only noncapturing groups are allowed: " + rule.get("name"));
            }
            Pattern re2 = Pattern.compile(expression);
            java.util.regex.Pattern jvm = java.util.regex.Pattern.compile(expression);
            check(re2, jvm, rule.get("positive").asText(), true);
            check(re2, jvm, rule.get("positive").asText().toUpperCase(java.util.Locale.ROOT), true);
            check(re2, jvm, rule.get("negative").asText(), false);
            for (JsonNode negative : rule.path("negatives")) {
                check(re2, jvm, negative.asText(), false);
            }
        }
        for (String invalid : List.of("a(?=b)", "a(?!b)", "(?<=a)b", "(a)\\1", "a++", "(?>a)")) {
            try {
                Pattern.compile(invalid);
                throw new AssertionError("RE2/J accepted unsupported syntax: " + invalid);
            } catch (com.google.re2j.PatternSyntaxException expected) {
                // Unsupported backtracking-only constructs must not enter the fixture catalogue.
            }
        }
        System.out.println(
                "RE2/J and Java fixture checks passed for " + rules.size() + " patterns");
    }

    private static void check(
            Pattern re2, java.util.regex.Pattern jvm, String input, boolean expected) {
        if (re2.matcher(input).find() != expected || jvm.matcher(input).find() != expected) {
            throw new AssertionError("Regex fixture mismatch for pattern " + re2.pattern());
        }
    }
}

package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.require;

import java.util.ArrayList;
import java.util.List;

/** Lex the calibrated Spark statements before translating dialect-specific expressions. */
final class SqlTokens {
    private SqlTokens() {}

    private static boolean word(char c) {
        return Character.isLetterOrDigit(c) || c == '_';
    }

    static List<String> tokens(String sql, String identifierQuote) {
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
                String quote = c == '\'' ? "'" : identifierQuote;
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
}

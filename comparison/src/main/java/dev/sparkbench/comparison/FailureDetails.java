package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Only bounded diagnostics go to the private run directory. Never serialize a Throwable or
 * response.
 */
final class FailureDetails {
    private static final int DEPTH = 12, FRAMES = 16;
    private static final Pattern SENSITIVE =
            Pattern.compile(
                    "(?i)secret|token|password|passwd|authorization|credential|bearer|license|onehouse|api[_."
                        + " -]?key|access[_. -]?key|private[_. -]?key|session[_."
                        + " -]?key|cookie|signature|"
                        + "spark\\.(?:hadoop|kubernetes|quanton)\\.|\\b(?:select|insert|update|delete|merge|create|drop)\\b|"
                        + "(?:https?|s3a?|gs|file|hdfs)://|[A-Za-z0-9+/_=-]{40,}|\\b(?:AKIA|ASIA)[A-Z0-9]{16}\\b");
    private static final Pattern QUOTED = Pattern.compile("'[^']*'|\"[^\"]*\"|`[^`]*`");
    private static final Pattern ADDRESS =
            Pattern.compile(
                    "(?:\\b[0-9]{1,3}\\.){3}[0-9]{1,3}(?::[0-9]+)?|\\b[0-9]{12,}\\b|"
                            + "\\b[0-9a-fA-F-]{32,}\\b|(?:^|\\s)/[^\\s]+");
    private static final Pattern SYMBOL = Pattern.compile("[A-Za-z_$][A-Za-z0-9_$.<>-]{0,255}");
    private static final Pattern QUANTON_EXCEPTION =
            Pattern.compile(
                    "(?<!\\S)ai\\.onehouse\\.quanton\\.(?:exception\\.(QuantonException)"
                            + "|memory\\.memtarget\\.(ThrowOnOomMemoryTarget\\$OutOfMemoryException))"
                            + "(?=:|$)");
    private static final Pattern NATIVE_FIELD =
            Pattern.compile("(?i)(reason|error code|error source|exception):.*");
    private static final Pattern OTHER_FIELD = Pattern.compile("(?i)(caused by|context|message):.*");
    private static final Pattern LOST_QUANTON_TASK =
            Pattern.compile(
                    "TaskSetManager: Lost task (\\d{1,10}\\.\\d{1,10}) in stage"
                            + " (\\d{1,10}\\.\\d{1,10})\\b.{0,512}? "
                            + "(ai\\.onehouse\\.quanton\\.exception\\.QuantonException: .*)");

    private FailureDetails() {}

    // Spark can recover the query on retry. Do not copy the log prefix, host or executor ID.
    static ObjectNode quantonTaskErrors(String logs) {
        ObjectNode report = object();
        var failures = report.putArray("failures");
        var warnings = LOST_QUANTON_TASK.matcher(logs);
        while (warnings.find()) {
            if (failures.size() == 32) {
                report.put("truncated", true);
                break;
            }
            var item =
                    failures.addObject().put("stage", warnings.group(2)).put("task", warnings.group(1));
            message(item, warnings.group(3));
        }
        return report;
    }

    // Never treat a continuation of a redacted line as a new, unlabelled message.
    static void message(ObjectNode entry, String text) {
        if (text == null || text.isBlank()) return;
        String excerpt = text.substring(0, Math.min(text.length(), 8192));
        StringBuilder selected = new StringBuilder();
        boolean redacted = false;
        for (String line : excerpt.lines().limit(20).toList()) {
            line = line.strip();
            if (line.isEmpty()) continue;
            if (!NATIVE_FIELD.matcher(line).matches()
                    && (redacted || (!selected.isEmpty() && !OTHER_FIELD.matcher(line).matches())))
                continue;
            // Spark and native errors embed class names. Shorten only the two known names
            // before checking the entire line, including any adjacent vendor configuration.
            line = QUANTON_EXCEPTION.matcher(line).replaceAll("$1$2");
            if (SENSITIVE.matcher(line).find()) {
                redacted = true;
                entry.put("messageRedacted", true);
                continue;
            }
            String cleaned = QUOTED.matcher(line).replaceAll("[value]");
            if (cleaned.matches(".*['\"`].*")
                    || cleaned.startsWith("==")
                    || cleaned.startsWith("+-")) break;
            if (!selected.isEmpty()) selected.append('\n');
            selected.append(ADDRESS.matcher(cleaned).replaceAll("[redacted]"));
            if (selected.length() >= 768) break;
        }
        if (!selected.isEmpty())
            entry.put("message", selected.substring(0, Math.min(768, selected.length())));
    }

    private static void symbol(ObjectNode details, String key, String value) {
        if (value != null && SYMBOL.matcher(value).matches()) details.put(key, value);
    }

    static ObjectNode describe(Throwable error, boolean spark) {
        ObjectNode details = object();
        var chain = details.putArray("causes");
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable next = error; next != null; next = next.getCause()) {
            if (chain.size() == DEPTH || !seen.add(next)) {
                details.put("truncated", true);
                break;
            }
            var item = chain.addObject().put("type", next.getClass().getName());
            message(item, next.getMessage());
            if (spark) SparkTiming.condition(next, item);
            if (next instanceof TrinoTiming.TrinoQueryFailure failure)
                details.set("trino", failure.details);
            var frames = item.putArray("stack");
            for (StackTraceElement frame : next.getStackTrace()) {
                if (frames.size() >= FRAMES) break;
                String name = frame.getClassName() + "." + frame.getMethodName();
                if (SYMBOL.matcher(name).matches()) frames.add(name + ":" + frame.getLineNumber());
            }
        }
        return details;
    }

    static ObjectNode trino(String id, JsonNode error) {
        ObjectNode details = object("queryId", id);
        for (String key : new String[] {"errorName", "errorType", "sqlState"}) {
            String value = error.path(key).asText();
            if (value.matches("[A-Z0-9_]{1,100}")) details.put(key, value);
        }
        if (error.path("errorCode").isIntegralNumber())
            details.put("errorCode", error.get("errorCode").longValue());
        for (String key : new String[] {"lineNumber", "columnNumber"}) {
            JsonNode number = error.path("errorLocation").path(key);
            if (number.isIntegralNumber()) details.put(key, number.intValue());
        }
        message(details, error.path("message").asText(null));
        var causes = details.putArray("causes");
        for (JsonNode next = error.path("failureInfo");
                next.isObject() && causes.size() < DEPTH;
                next = next.path("cause")) {
            var item = causes.addObject();
            symbol(item, "type", next.path("type").asText());
            message(item, next.path("message").asText(null));
            var frames = item.putArray("stack");
            for (JsonNode frame : next.path("stack")) {
                if (frames.size() >= FRAMES) break;
                String name = frame.asText().split("\\(", 2)[0];
                if (SYMBOL.matcher(name).matches()) frames.add(name);
            }
        }
        return details;
    }

    static void save(Path folder, String name, ObjectNode header, Throwable error, boolean spark) {
        try {
            var report = header.deepCopy();
            report.setAll(describe(error, spark));
            Files.writeString(
                    folder.resolve(name),
                    JSON.writerWithDefaultPrettyPrinter().writeValueAsString(report) + "\n",
                    StandardOpenOption.CREATE_NEW);
            header.put("diagnostic", "artifacts/" + name);
        } catch (IOException | RuntimeException | LinkageError unavailable) {
            // Diagnostics must not replace the original error or invalidate later cases.
            header.put("diagnosticUnavailable", unavailable.getClass().getName());
        }
    }

    static void fatal(String role, Throwable error) {
        save(
                OUTPUT,
                role + ".error.json",
                object("role", role, "failedAt", Instant.now().toString()),
                error,
                role.equals("driver"));
    }
}

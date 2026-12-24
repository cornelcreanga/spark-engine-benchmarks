package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** Shared measurement protocol. Only the engine adapter owns the timer. */
final class Timing implements AutoCloseable {
    private final BufferedWriter events;
    private final Path out;
    static final String CONTRACT = "java-drain-v1";
    static final String PREFIX = "LAKE_TIMING ";

    Timing(Path out) throws IOException {
        this.out = out;
        events = Files.newBufferedWriter(out.resolve("events.log"), StandardOpenOption.CREATE_NEW);
    }

    interface Execution {
        ObjectNode run(JsonNode statement, int repetition) throws Exception;
    }

    /** A query error is recoverable. An uncertain engine state must stop the sequence. */
    static final class IsolationException extends IOException {
        IsolationException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    static double median(List<Double> samples) {
        List<Double> sorted = samples.stream().sorted().toList();
        return (sorted.get((sorted.size() - 1) / 2) + sorted.get(sorted.size() / 2)) / 2;
    }

    static int target(JsonNode policy, List<Double> samples) {
        int n = policy.required("minRepetitions").intValue();
        return samples.size() >= n
                        && median(samples.subList(0, n))
                                < policy.required("shortQuerySeconds").doubleValue()
                ? policy.required("maxRepetitions").intValue()
                : n;
    }

    private void emit(String kind, ObjectNode row) throws IOException {
        events.write(PREFIX + row.put("kind", kind) + "\n");
        events.flush();
    }

    void measure(JsonNode request, ObjectNode runtime, Execution execution) throws IOException {
        require(CONTRACT.equals(request.path("contract").asText()), "Wrong measurement contract");
        emit(
                "runtime",
                runtime.put("contract", CONTRACT)
                        .put("hostPageCache", "uncontrolled")
                        .put("isolation", "serial-drain-v1"));
        int failures = 0;
        for (JsonNode s : request.required("statements")) {
            ObjectNode id =
                    object("query", s.get("query"), "table", s.get("table"), "case", s.get("case"));
            List<Double> samples = new ArrayList<>();
            JsonNode policy = request.required("sampling");
            // Repetition zero uses the same adapter and isolation checks as measured work.
            int first = policy.path("warmups").asInt() == 1 ? 0 : 1;
            for (int rep = first; samples.size() < target(policy, samples); rep++) {
                String evidence =
                        label(s) + "-" + rep + (runtime.has("spark") ? ".tasks.json.gz" : ".json");
                String started = Instant.now().toString();
                ObjectNode attempt = id.deepCopy().put("repetition", rep).put("startedAt", started);
                // A killed JVM cannot emit a failure record. Leave the in-flight ID on disk.
                emit("attempt", attempt.deepCopy());
                ObjectNode stats;
                try {
                    stats = execution.run(s, rep);
                    double wall = stats.required("wallSeconds").asDouble(-1);
                    require(
                            Double.isFinite(wall)
                                    && wall >= 0
                                    && (stats.required("rows").asLong(-1) >= 0
                                        || (runtime.has("lakeserve") && LakeserveEvidence.rounded(stats))),
                            "Invalid timing or row count");
                    if (rep != 0) samples.add(wall);
                } catch (Exception | LinkageError e) {
                    Throwable cause = e;
                    for (int i = 0; i < 10 && cause.getCause() != null; i++)
                        cause = cause.getCause();
                    failures++;
                    attempt.put("completed", samples.size())
                            .put("failedAt", Instant.now().toString())
                            .put("engine", request.required("engine").asText())
                            .put("error", e.getClass().getName())
                            .put("cause", cause.getClass().getName());
                    if (Files.isRegularFile(out.resolve(evidence)))
                        attempt.put("taskEvidence", "artifacts/" + evidence);
                    FailureDetails.save(
                            out,
                            label(s) + "-" + rep + ".error.json",
                            attempt,
                            e,
                            runtime.has("spark"));
                    emit("failure", attempt);
                    if (e instanceof IsolationException unsafe) throw unsafe;
                    if (e instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                        throw new IOException("Measurement interrupted");
                    }
                    if (e instanceof LinkageError fatal) throw fatal;
                    break;
                }
                stats.setAll(id);
                if (Files.isRegularFile(out.resolve(evidence)))
                    stats.put("taskEvidence", "artifacts/" + evidence);
                emit(
                        rep == 0 ? "warmup" : "execution",
                        stats.put("startedAt", started).put("repetition", rep));
            }
        }
        emit("complete", object("cases", request.get("statements").size(), "failures", failures));
    }

    public void close() throws IOException {
        events.close();
    }
}

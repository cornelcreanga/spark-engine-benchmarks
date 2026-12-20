package dev.sparkbench.comparison;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

final class FilesJson {
    static final ObjectMapper JSON = new ObjectMapper();
    static final Path RUNTIME = Path.of("/opt/lake-comparison");
    static final Path OUTPUT = Path.of("/out");

    private FilesJson() {}

    static ObjectNode object(Object... fields) {
        ObjectNode node = JSON.createObjectNode();
        for (int i = 0; i < fields.length; i += 2) {
            node.set((String) fields[i], JSON.valueToTree(fields[i + 1]));
        }
        return node;
    }

    static JsonNode read(Path path) throws IOException {
        return JSON.readTree(path.toFile());
    }

    static void write(Path path, Object value) throws IOException {
        Files.writeString(
                path, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(value) + "\n");
    }

    static void require(boolean valid, String message) {
        if (!valid) throw new IllegalArgumentException(message);
    }

    static String label(JsonNode s) {
        return String.join(
                "-",
                s.required("query").asText(),
                s.required("table").asText(),
                s.required("case").asText());
    }
}

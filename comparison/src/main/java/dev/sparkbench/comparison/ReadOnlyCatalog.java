package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Serve only the already pinned local metadata. No file browser or catalog mutations. */
final class ReadOnlyCatalog implements AutoCloseable {
    private final HttpServer server;

    ReadOnlyCatalog(Path data, JsonNode tables, InetSocketAddress bind) throws IOException {
        Map<String, byte[]> routes = new HashMap<>();
        Set<String> reports = new HashSet<>();
        routes.put(
                "/v1/config",
                JSON.writeValueAsBytes(object("defaults", object(), "overrides", object())));
        for (JsonNode table : tables) {
            String[] parts = table.required("name").asText().split("\\.");
            String namespace = "/v1/namespaces/" + parts[1];
            String route = namespace + "/tables/" + parts[2];
            Path path = data.resolve(table.required("metadata").asText()).normalize();
            require(path.startsWith(data.resolve("warehouse")), "Invalid metadata location");
            JsonNode metadata = read(path);
            require(
                    metadata.required("current-snapshot-id").equals(table.required("snapshot")),
                    "Snapshot changed after planning");
            routes.put(
                    namespace,
                    JSON.writeValueAsBytes(
                            object("namespace", List.of(parts[1]), "properties", object())));
            routes.put(
                    route,
                    JSON.writeValueAsBytes(
                            object(
                                    "metadata-location",
                                    path.toUri().toString(),
                                    "metadata",
                                    metadata)));
            reports.add(route + "/metrics");
        }
        server = HttpServer.create(bind, 0);
        server.createContext(
                "/",
                exchange -> {
                    try (exchange) {
                        String path = exchange.getRequestURI().getPath();
                        String method = exchange.getRequestMethod();
                        if (method.equals("POST") && reports.contains(path)) {
                            exchange.sendResponseHeaders(204, -1);
                        } else if (!method.equals("GET")) {
                            exchange.sendResponseHeaders(405, -1);
                        } else if (!routes.containsKey(path)) {
                            exchange.sendResponseHeaders(404, -1);
                        } else {
                            byte[] body = routes.get(path);
                            exchange.getResponseHeaders().set("Content-Type", "application/json");
                            exchange.sendResponseHeaders(200, body.length);
                            exchange.getResponseBody().write(body);
                        }
                    }
                });
        server.start();
    }

    int port() {
        return server.getAddress().getPort();
    }

    public void close() {
        server.stop(0);
    }
}

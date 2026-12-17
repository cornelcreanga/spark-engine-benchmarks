package dev.sparkbench.dataset;

import dev.sparkbench.core.Config;
import dev.sparkbench.events.EventMetadata;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Versioned synthetic event mix for analytical queries. The calibrated profile still supplies
 * machine activity, executable names, command lengths, file names and logon types. */
final class AnalyticsEvents implements Serializable {
    private final double missing;
    private final int maximum;

    static boolean enabled(Config c) {
        return switch (c.get("dataset.model", "calibrated")) {
            case "calibrated" -> false;
            case "analytics-v1" -> true;
            default -> throw new IllegalArgumentException("Unknown dataset.model");
        };
    }

    AnalyticsEvents(Config c) {
        missing = c.decimal("dataset.analytics.headerMissingProbability");
        maximum = c.integer("dataset.analytics.headerMax");
        if (!(missing >= 0 && missing < 1) || maximum < 2 || maximum > 1024)
            throw new IllegalArgumentException("Invalid analytics header distribution");
    }

    static List<OcsfCatalog.Promoted> promoted(int n) {
        if (n != 200) throw new IllegalArgumentException("analytics-v1 requires 200 promoted fields");
        return Schema.FIELDS;
    }

    private static class Schema {
        static final List<OcsfCatalog.Promoted> FIELDS = load();

        static List<OcsfCatalog.Promoted> load() {
            Map<String, OcsfCatalog.Promoted> fields = new HashMap<>();
            for (var field : OcsfCatalog.INSTANCE.rankedFields) fields.put(field.path(), field);
            try (var stream = AnalyticsEvents.class.getResourceAsStream("/ocsf/analytics-v1.fields")) {
                if (stream == null) throw new FileNotFoundException("Missing analytics schema");
                var names = new String(stream.readAllBytes(), StandardCharsets.UTF_8).lines().toList();
                if (names.size() != 200 || new HashSet<>(names).size() != 200
                        || !fields.keySet().containsAll(names))
                    throw new IllegalStateException("Invalid analytics schema");
                return names.stream().map(fields::get).toList();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    interface Sink {
        void add(String name, long activity, Map<String, Object> values, long offsetMs);
    }

    // One block contains 64 launches, 16 exits and 920 linked events. The first
    // 40 slots have a DNS -> network -> HTTP chain, the first 32 also have API calls.
    private record Stream(String name, int rows, int slots, int activity) {}

    private static final List<Stream> STREAMS = List.of(
            new Stream("dns_activity", 60, 48, 2),
            new Stream("network_activity", 180, 48, 1),
            new Stream("http_activity", 120, 40, 3),
            new Stream("api_activity", 50, 32, 2),
            new Stream("file_activity", 250, 64, 3),
            new Stream("module_activity", 150, 64, 1),
            new Stream("authentication", 40, 64, 1),
            new Stream("win/registry_value_activity", 30, 64, 2),
            new Stream("script_activity", 15, 64, 1),
            new Stream("email_activity", 10, 64, 1),
            new Stream("detection_finding", 8, 64, 1),
            new Stream("scheduled_job_activity", 5, 64, 6),
            new Stream("vulnerability_finding", 2, 64, 1));

    static String user(EventMetadata machine) {
        return machine.customerId() + "/" + machine.username();
    }

    static long launchTime(long hourStart, EventMetadata machine) {
        // Departures and arrivals are properties of a machine, stable across all its sessions.
        // Reserve the final minute of each reporting interval for linked events and exits.
        long elapsed = machine.eventTime().toEpochMilli() - hourStart;
        return hourStart + switch (machine.systemId().charAt(0)) {
            case '0' -> elapsed * 29 / 60;
            case '1' -> 1_800_000 + elapsed * 29 / 60;
            default -> elapsed * 59 / 60;
        };
    }

    void emit(long index, long seed, EventMetadata machine, String launchId, Sink sink) {
        // Odd multiplier permutes the 64 slots. No dependency on Spark task or batch boundaries.
        int slot = (int) (index * 37 + OcsfCatalog.mix(index >>> 6)) & 63;
        var random = new SplittableRandom(seed);
        int host = (int) Math.pow(8192, random.nextDouble());
        String domain = "d" + host + ".example";
        String ip = "10.1." + (host / 254) + "." + (1 + host % 254);
        long offset = 0;
        for (Stream stream : STREAMS) {
            // Slots 40–47 connect without a lookup (cached address), 48–55 only resolve.
            int streamSlot = slot;
            if (stream.name.equals("dns_activity") && slot >= 40 && slot < 56)
                streamSlot = slot < 48 ? slot + 8 : slot - 8;
            if (streamSlot >= stream.slots) continue;
            for (int i = streamSlot; i < stream.rows; i += stream.slots) {
                var values = new HashMap<String, Object>();
                values.put("actor.user.uid", user(machine));
                values.put("actor.user.name", machine.username());
                int activity = stream.activity;
                switch (stream.name) {
                    case "dns_activity" -> {
                        values.put("query.hostname", domain);
                        values.put("query.type", "A");
                        List<Object> answers = new ArrayList<>();
                        int length = random.nextInt(1, 6);
                        for (int j = 0; j < length; j++)
                            answers.add(new TreeMap<>(Map.of("rdata", j == 0 ? ip : "192.0.2." + j,
                                    "ttl", random.nextLong(10, 3600), "type", "A")));
                        values.put("answers", answers);
                    }
                    case "network_activity" -> {
                        values.put("dst_endpoint.ip", ip);
                        // Keep the first connection for the HTTP chain. Other traffic
                        // includes plain HTTP and a tail of non-web destinations.
                        long port = i == slot && slot < 40 ? 443L : switch (random.nextInt(10)) {
                            case 0 -> 8080L;
                            case 1 -> 8443L;
                            case 2, 3 -> 80L;
                            default -> 443L;
                        };
                        values.put("dst_endpoint.port", port);
                        values.put("connection_info.protocol_num", 6L);
                        values.put("connection_info.direction_id", 2L);
                        long in = bytes(random), out = bytes(random);
                        values.put("traffic.bytes_in", in);
                        values.put("traffic.bytes_out", out);
                        values.put("traffic.bytes", in + out);
                    }
                    case "http_activity" -> {
                        if (random.nextInt(5) == 0) activity = 6;
                        http(values, random, domain, ip, activity);
                    }
                    case "api_activity" -> {
                        values.put("api.service.name", domain);
                        values.put("api.operation", "getObject");
                        values.put("http_request.url.domain", domain);
                        values.put("resources", List.of(Map.of("name", "object-" + random.nextInt(50000))));
                    }
                    case "file_activity" -> values.put("file.size", bytes(random));
                    case "authentication" -> values.put("user.uid", user(machine));
                    case "script_activity" -> values.put("script.script_content.value",
                            "inventory ".repeat(random.nextInt(8, 600)));
                    case "email_activity" -> {
                        values.put("email.subject", "Report " + random.nextInt(2000));
                        List<String> to = new ArrayList<>();
                        int count = random.nextInt(1, 10);
                        for (int j = 0; j < count; j++) to.add("user" + random.nextInt(100) + "@" + domain);
                        values.put("email.to", to);
                    }
                    case "detection_finding", "vulnerability_finding" -> {
                        values.put("finding_info.uid", stream.name + "-" + launchId);
                        values.put("finding_info.related_events", List.of(Map.of("uid", launchId)));
                        if (stream.name.equals("vulnerability_finding"))
                            values.put("vulnerabilities", List.of(Map.of("desc", "Synthetic issue " + host)));
                    }
                }
                offset += random.nextLong(1, 2001);
                sink.add(stream.name, activity, values, offset);
            }
        }
        if (slot >= 48) sink.add("process_activity", 2, new HashMap<>(), 59_999);
    }

    private static long bytes(SplittableRandom random) {
        return Math.round(Math.exp(4 + 13 * random.nextDouble()));
    }

    private void http(Map<String, Object> values, SplittableRandom random, String domain,
            String ip, int activity) {
        String path = "/products/" + random.nextInt(100_000);
        values.put("dst_endpoint.ip", ip);
        values.put("dst_endpoint.port", 443L);
        values.put("http_request.http_method", activity == 3 ? "GET" : "POST");
        values.put("http_request.url.domain", domain);
        values.put("http_request.url.hostname", domain);
        values.put("http_request.url.path", path);
        values.put("http_request.url.url_string", "https://" + domain + path);
        values.put("http_request.user_agent", "Client/" + random.nextInt(8));
        values.put("http_request.url.categories", random.nextBoolean()
                ? List.of("products", "store") : List.of("products"));
        values.put("http_response.code", random.nextInt(10) == 0 ? 404L : 200L);
        values.put("http_response.body_length", bytes(random));
        values.put("http_response.latency", Math.round(Math.exp(random.nextDouble() * 8)));
        // Explicit null suppresses generic optional-field generation. Empty arrays remain present.
        List<Object> headers = null;
        if (random.nextDouble() >= missing) {
            headers = new ArrayList<>();
            int draw = random.nextInt(100);
            int length = draw < 12 ? 0 : draw < 50 ? 1 :
                    draw < 99 ? random.nextInt(2, Math.min(20, maximum) + 1) : maximum;
            for (int j = 0; j < length; j++)
                headers.add(new TreeMap<>(Map.of("name", j == 0 ? "Host" : "X-Tag-" + j,
                        "value", j == 0 ? domain : "tag-" + random.nextInt(500))));
        }
        values.put("http_request.http_headers", headers);
    }
}

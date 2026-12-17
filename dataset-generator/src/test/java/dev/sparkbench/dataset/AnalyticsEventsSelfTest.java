package dev.sparkbench.dataset;

import static dev.sparkbench.dataset.CalibratedEventsSelfTest.field;

import com.fasterxml.jackson.databind.ObjectMapper;

import dev.sparkbench.core.Config;

import org.apache.spark.sql.Row;

import java.nio.file.Path;
import java.time.Instant;
import java.util.*;

/** Fast contract test over two complete blocks, including the slot permutation boundary. */
public final class AnalyticsEventsSelfTest {
    private static void check(boolean ok, String message) {
        if (!ok) throw new AssertionError(message);
    }

    public static void main(String[] args) throws Exception {
        Config base = Config.load(Path.of("config/base.properties"));
        check(Generator.partitioning(base).equals(
                "hours(eventtime), bucket(16, cid), bucket(16, eventtype)"), "legacy transforms");
        check(!base.eventSortOrder().contains("eventtime"), "legacy sort order");
        Config large = base.withWorkload(Path.of("config/workloads/ocsf-analytics-v1.properties"));
        Config tib = base.withWorkload(Path.of("config/workloads/ocsf-analytics-1t.properties"));
        for (Config profile : List.of(large, tib)) {
            profile.validateWorkload();
            check(Generator.partitioning(profile).equals("bucket(50, cid)"), "customer buckets only");
            check(profile.eventSortOrder().equals("eventtype ASC NULLS FIRST, cid ASC NULLS FIRST, "
                    + "sid ASC NULLS FIRST, eventtime ASC NULLS FIRST"), "event order");
        }
        check(large.number("dataset.targetBytes") == (200L << 30)
                && tib.number("dataset.targetBytes") == (1L << 40)
                && !large.table().equals(tib.table()), "distinct scale profiles");
        var fleet = new Identities(large).fleetJson();
        check(fleet.equals(new Identities(tib).fleetJson()), "same identities at both scales");
        var tenants = new HashMap<Integer, Set<String>>();
        for (var machine : new ObjectMapper().readTree(fleet)) {
            String cid = machine.get(0).asText();
            tenants.computeIfAbsent(Identities.bucket(cid, 50), k -> new HashSet<>()).add(cid);
        }
        check(tenants.size() == 50 && tenants.values().stream().filter(v -> v.size() == 5).count() == 44
                && tenants.values().stream().filter(v -> v.size() == 6).count() == 6, "256 tenants in 50 buckets");

        Config c = base.withWorkload(Path.of("config/workloads/ocsf-analytics-smoke.properties"));
        c.validateWorkload();
        check(Generator.partitioning(c).equals("bucket(2, cid)"), "smoke buckets");
        check(!Generator.inputFingerprint(c).equals(Generator.inputFingerprint(
                c.with("dataset.partitioning", "hour-customer-eventtype"))), "layout invalidates reuse");
        var schema = EventTable.generationSchema(c);
        check(schema.fieldIndex("attributes") == 205, "frozen 200-column projection");
        check(!Arrays.asList(schema.fieldNames()).contains("http_request__url__domain"),
                "HTTP domain stays in the MAP source");
        CalibratedEvents events = new CalibratedEvents(c);
        var again = new CalibratedEvents(c);
        long start = Instant.parse(c.get("dataset.hour")).toEpochMilli();
        Set<String> ids = new HashSet<>();
        Set<Long> ports = new HashSet<>();
        boolean missing = false, empty = false, populated = false;
        for (int block = 0; block < 2; block++) {
            var counts = new TreeMap<String, Integer>();
            int chains = 0, cached = 0, unused = 0, rapid = 0;
            for (int i = 0; i < 64; i++) {
                int index = block * 64 + i;
                List<Row> session = events.session(index);
                check(session.equals(again.session(index)), "non-deterministic session");
                Row launch = session.get(0);
                if (index < 2) {
                    String cmd = String.valueOf(field(launch, schema, "process.cmd_line"));
                    check(cmd.endsWith(" -enc " + "A".repeat(120 - index)), "Q11 fixture boundary");
                }
                String pid = String.valueOf(field(launch, schema, "process.pid"));
                Object uid = field(launch, schema, "process.uid");
                check(uid != null, "launch UID");
                String domain = null;
                boolean linked = false, requested = false;
                long last = start - 1, lookup = -1, contact = -1;
                for (Row row : session) {
                    check(ids.add(row.getString(0)), "unique event ID");
                    String type = row.getString(4);
                    counts.merge(type, 1, Integer::sum);
                    long time = row.getTimestamp(1).getTime();
                    check(time > last && time < start + 3_600_000, "ordered session in one hour");
                    char cohort = row.getString(3).charAt(0);
                    if (cohort == '0') check(time < start + 1_800_000, "departed machine");
                    if (cohort == '1') check(time >= start + 1_800_000, "arriving machine");
                    last = time;
                    check(row.getString(3).equals(launch.getString(3)), "machine changed");
                    if (type.equals("process_activity")) continue;
                    Object actor = field(row, schema, "actor.process.pid");
                    if (actor != null) {
                        check(actor.toString().equals(pid), "actor PID");
                        check(uid.equals(field(row, schema, "actor.process.uid")), "actor UID");
                    }
                    if (type.equals("dns_activity")) {
                        if (lookup < 0) lookup = time;
                        domain = (String) field(row, schema, "query.hostname");
                    }
                    if (type.equals("network_activity")) {
                        if (contact < 0) contact = time;
                        long port = (long) field(row, schema, "dst_endpoint.port");
                        ports.add(port);
                        linked |= port == 443 && domain != null;
                    }
                    if (type.equals("http_activity")) {
                        check(linked && domain.equals(field(row, schema, "http_request.url.domain")), "HTTP chain");
                        requested = true;
                        Object headers = field(row, schema, "http_request.http_headers");
                        missing |= headers == null;
                        empty |= "[]".equals(headers);
                        populated |= headers != null && headers.toString().contains("Host");
                    }
                    if (type.endsWith("_finding")) {
                        check(field(row, schema, "finding_info.related_events").toString()
                                .contains(launch.getString(0)), "finding launch reference");
                    }
                }
                if (requested) chains++;
                if (contact >= 0 && lookup < 0) cached++;
                if (lookup >= 0 && contact < 0) unused++;
                if (lookup >= 0 && contact >= lookup && contact - lookup <= 1000) rapid++;
            }
            check(chains == 40, "chains per block");
            check(cached == 8 && unused == 8 && rapid > 0 && rapid < chains, "Q14 selectivity");
            check(counts.equals(Map.ofEntries(
                    Map.entry("file_activity", 250), Map.entry("network_activity", 180),
                    Map.entry("module_activity", 150), Map.entry("http_activity", 120),
                    Map.entry("process_activity", 80), Map.entry("dns_activity", 60),
                    Map.entry("api_activity", 50), Map.entry("authentication", 40),
                    Map.entry("win/registry_value_activity", 30), Map.entry("script_activity", 15),
                    Map.entry("email_activity", 10), Map.entry("detection_finding", 8),
                    Map.entry("scheduled_job_activity", 5), Map.entry("vulnerability_finding", 2))),
                    "unexpected event mix " + counts);
        }
        for (int index : new int[]{4097, 65536}) {
            Row launch = events.session(index).get(0);
            String cmd = String.valueOf(field(launch, schema, "process.cmd_line"));
            check(cmd.endsWith(" -enc " + "A".repeat(index == 4097 ? 119 : 120)), "Q11 fixture cadence");
        }
        check(ports.size() > 1 && missing && empty && populated, "missing port or header variation");
        System.out.println("Analytics fixture self-test passed");
    }
}

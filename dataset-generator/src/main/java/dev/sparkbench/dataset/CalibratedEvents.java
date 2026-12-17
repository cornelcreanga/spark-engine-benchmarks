package dev.sparkbench.dataset;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import dev.sparkbench.core.Config;
import dev.sparkbench.events.EventMetadata;

import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Row;

import java.io.Serializable;
import java.time.Instant;
import java.util.*;

/**
 * Calibrated OCSF generation: each index is one process session on one machine. A session emits
 * its launch, an exit when the process ends within the hour, and the DNS, network, file, module,
 * and other events it causes, all linked through {@code actor.process}. Rates, mixes, and value
 * distributions come from a calibration profile ({@code dataset.calibration}); see
 * scripts/build-calibration-profile.py for its format. Generation stays deterministic per index.
 */
public final class CalibratedEvents implements MapPartitionsFunction<Long, Row> {
    private static final String[] PLATFORMS = {"win", "mac", "lin"};
    private static final String[] OS_NAMES = {"Windows", "macOS", "Linux"};
    private static final long[] OS_TYPES = {100, 300, 200};
    /** Fields a session always sets for the process it describes and for its parent. */
    static final List<String> PROCESS_FIELDS = List.of("pid", "file.name", "file.path", "cmd_line");

    static final List<String> OS_FIELDS = List.of("device.os.name", "device.os.type_id");

    /** Class-specific fields a session always sets on caused events (see {@link #caused}). */
    static final Map<String, List<String>> CAUSED_FIELDS = Map.of(
            "dns_activity", List.of("query.hostname", "query.type"),
            "network_activity", List.of("dst_endpoint.ip", "dst_endpoint.port",
                    "connection_info.protocol_num", "connection_info.direction_id"),
            "file_activity", List.of("file.name", "file.path"),
            "module_activity", List.of("module.file.name", "module.file.path"),
            "authentication", List.of("logon_type_id", "user.name"));

    /** Bounds one session's caused events; the measured per-process p99 is in the low hundreds. */
    private static final int MAX_CAUSED = 10_000;

    private final OcsfEvents rows;
    private final PowerShellTexts powershell;
    private final Identities identities;
    private final Archetype[] archetypes;
    private final long seed, hourStart;
    private final double sessionsPerMachine;
    private final AnalyticsEvents analytics;

    public CalibratedEvents(Config c) {
        analytics = AnalyticsEvents.enabled(c) ? new AnalyticsEvents(c) : null;
        rows = new OcsfEvents(c);
        powershell = new PowerShellTexts(c);
        try {
            JsonNode profile = new ObjectMapper().readTree(c.get(Config.CALIBRATION_JSON));
            List<Archetype> list = new ArrayList<>();
            for (JsonNode a : profile.get("archetypes")) list.add(new Archetype(a));
            if (list.isEmpty()) throw new IllegalArgumentException("Profile has no archetypes");
            archetypes = list.toArray(Archetype[]::new);
        } catch (java.io.IOException e) {
            throw new IllegalArgumentException("Invalid calibration profile", e);
        }
        double sigma = Arrays.stream(archetypes).mapToDouble(a -> a.machineSigma).average().orElse(0);
        identities = new Identities(c, sigma);
        seed = c.number("dataset.seed");
        hourStart = Instant.parse(c.get("dataset.hour")).toEpochMilli();
        long machines = c.number("dataset.customers") * c.number("dataset.systemsPerCustomer");
        double rowsPerSession = rowsPerSession();
        // Only parent-pool sizing depends on this estimate; the byte target still sets the size.
        sessionsPerMachine =
                Double.parseDouble(
                        c.get(
                                "dataset.calibration.sessionsPerMachine",
                                Double.toString(
                                        c.number("dataset.targetBytes")
                                                / (c.integer("dataset.payloadBytes") * 0.8)
                                                / rowsPerSession
                                                / machines)));
    }

    /** Expected rows per session, averaged over archetypes. */
    double rowsPerSession() {
        if (analytics != null) return 1000.0 / 64;
        return Arrays.stream(archetypes).mapToDouble(a -> a.rowsPerSession).average().orElse(1);
    }

    // ---------------------------------------------------------------------------------------
    // Profile model

    /** Weighted choice over values by a cumulative distribution. */
    static final class Choice<T> implements Serializable {
        final List<T> values;
        final double[] cumulative;

        Choice(List<T> values, List<Double> weights) {
            if (values.isEmpty()) throw new IllegalArgumentException("Empty distribution");
            this.values = List.copyOf(values);
            cumulative = new double[weights.size()];
            double total = weights.stream().mapToDouble(Double::doubleValue).sum(), sum = 0;
            for (int i = 0; i < cumulative.length; i++) {
                sum += weights.get(i) / total;
                cumulative[i] = sum;
            }
            cumulative[cumulative.length - 1] = 1;
        }

        T pick(double u) {
            int index = Arrays.binarySearch(cumulative, u);
            index = index < 0 ? -index - 1 : index;
            return values.get(Math.min(index, values.size() - 1));
        }
    }

    /** Counts of caused events per causing process: lognormal with a share of processes causing. */
    record Caused(String className, long activity, double probability, double mu,
            double sigma, double scale) implements Serializable {
        /** Looked up per use: catalog classes are not serializable and stay on each executor. */
        OcsfCatalog.EventClass cls() {
            return OcsfCatalog.INSTANCE.byName(className);
        }
    }

    /** Executable names: measured top names, then a power-law tail of anonymous names. */
    static final class Names implements Serializable {
        final Choice<String> top;
        final double topMass, exponent;
        final int first, last;
        final String tailPrefix, tailSuffix;

        Names(List<String> names, List<Double> weights, double topMass, double exponent, int last,
                boolean windows) {
            top = new Choice<>(names, weights);
            this.topMass = topMass;
            this.exponent = exponent;
            first = names.size() + 1;
            this.last = Math.max(last, first);
            tailPrefix = windows ? "app-" : "tool-";
            tailSuffix = windows ? ".exe" : "";
        }

        String pick(long seed) {
            double u = unit(seed);
            if (u < topMass || last <= first) return top.pick(unit(seed ^ 0x4e414d45L));
            return tailPrefix + powerLaw(unit(seed ^ 0x5441494cL), first, last, exponent) + tailSuffix;
        }
    }

    static final class Platform implements Serializable {
        final int id;
        final Caused[] caused;
        final double exitProbability, meanKids;
        final Names names;

        Platform(int id, Caused[] caused, double exitProbability, double meanKids, Names names) {
            this.id = id;
            this.caused = caused;
            this.exitProbability = exitProbability;
            this.meanKids = meanKids;
            this.names = names;
        }
    }

    record Endpoint(long protocol, long direction, Choice<Long> ports, double otherPorts,
            long distinctIps) implements Serializable {}

    static final class Archetype implements Serializable {
        final Choice<Platform> platforms;
        final double machineSigma, lifetimeMu, lifetimeSigma, rowsPerSession;
        final double cmdDistinct, cmdLengthMu, cmdLengthSigma;
        final Map<String, Choice<Integer>> commandLengths = new HashMap<>();
        final long registeredDomains, domainsPerRegistered;
        final Choice<Endpoint> endpoints;
        final Choice<String> extensions;
        final Map<String, Long> pathsPerExtension = new HashMap<>();
        final Choice<Long> logonTypes;

        Archetype(JsonNode a) {
            JsonNode tree = a.path("perMachineHour").path("process_launch");
            machineSigma = sigma(tree.path("per_machine_p50").asDouble(1),
                    tree.path("per_machine_p99").asDouble(1), 2.3263);
            JsonNode life = a.path("lifetime");
            lifetimeMu = Math.log(Math.max(1, life.path("lifetime_ms_p50").asDouble(1000)));
            lifetimeSigma = sigma(life.path("lifetime_ms_p50").asDouble(1000),
                    life.path("lifetime_ms_p90").asDouble(1000), 1.2816);
            JsonNode processes = a.path("processes");
            double launches = Math.max(1, processes.path("launches").asDouble(1));
            for (JsonNode executable : processes.path("executableProfiles")) {
                List<Integer> sizes = new ArrayList<>();
                List<Double> weights = new ArrayList<>();
                for (JsonNode entry : executable.path("lengthHistogram")) {
                    int size = entry.get(0).asInt(-1);
                    double count = entry.get(1).asDouble();
                    if (size < 0 || size > 1_048_576 || !Double.isFinite(count) || count <= 0)
                        throw new IllegalArgumentException("Invalid executable command histogram");
                    sizes.add(size);
                    weights.add(count);
                }
                int missing = executable.path("missingCommandLines").asInt(0);
                if (missing > 0) {
                    sizes.add(-1);
                    weights.add((double) missing);
                }
                if (!sizes.isEmpty()) commandLengths.put(executable.path("name").asText(),
                        new Choice<>(sizes, weights));
            }
            cmdDistinct = Math.min(1, processes.path("distinct_cmdlines").asDouble(0) / launches);
            cmdLengthMu = Math.log(Math.max(8, processes.path("cmdline_len_p50").asDouble(64)));
            cmdLengthSigma = sigma(processes.path("cmdline_len_p50").asDouble(64),
                    processes.path("cmdline_len_p99").asDouble(64), 2.3263);
            JsonNode dns = a.path("dns");
            registeredDomains = Math.max(1, dns.path("distinct_registered_domains").asLong(1000));
            domainsPerRegistered = Math.max(1,
                    dns.path("distinct_domains").asLong(1000) / registeredDomains);
            endpoints = endpoints(a.path("network"));
            List<String> ext = new ArrayList<>();
            List<Double> extWeights = new ArrayList<>();
            a.path("fileWrites").fields().forEachRemaining(e -> {
                if (!e.getKey().matches("[a-z][a-z0-9]{0,7}")) return; // numeric temp suffixes
                ext.add(e.getKey());
                extWeights.add(e.getValue().path("writes").asDouble(0));
                pathsPerExtension.put(e.getKey(), Math.max(1, e.getValue().path("distinct_paths").asLong(1)));
            });
            if (ext.isEmpty()) {
                ext.add("dat");
                extWeights.add(1.0);
            }
            extensions = new Choice<>(ext, extWeights);
            List<Long> logon = new ArrayList<>();
            List<Double> logonWeights = new ArrayList<>();
            a.path("logonTypes").fields().forEachRemaining(e -> {
                logon.add(Long.parseLong(e.getKey()));
                logonWeights.add(e.getValue().path("logons").asDouble(0));
            });
            if (logon.isEmpty()) {
                logon.add(2L);
                logonWeights.add(1.0);
            }
            logonTypes = new Choice<>(logon, logonWeights);

            NamesFit fit = new NamesFit(a.path("processes"));
            List<Platform> platformList = new ArrayList<>();
            List<Double> platformWeights = new ArrayList<>();
            double rows = 0, weightSum = 0;
            for (int p = 0; p < PLATFORMS.length; p++) {
                double share = a.path("platformMix").path(PLATFORMS[p]).asDouble(0);
                JsonNode platform = a.path("platforms").path(PLATFORMS[p]);
                if (share <= 0 || platform.isMissingNode()) continue;
                Platform built = platform(p, platform, a.path("linkage"), fit);
                platformList.add(built);
                platformWeights.add(share);
                double sessionRows = 1 + built.exitProbability;
                for (Caused c : built.caused) sessionRows += c.probability * c.scale
                        * Math.exp(c.mu + c.sigma * c.sigma / 2);
                rows += share * sessionRows;
                weightSum += share;
            }
            if (platformList.isEmpty()) throw new IllegalArgumentException("No platforms in profile");
            platforms = new Choice<>(platformList, platformWeights);
            rowsPerSession = rows / weightSum;
        }

        private static Choice<Endpoint> endpoints(JsonNode network) {
            List<Endpoint> list = new ArrayList<>();
            List<Double> weights = new ArrayList<>();
            for (JsonNode n : network) {
                double connections = n.path("connections").asDouble(0);
                if (connections <= 0) continue;
                List<Long> ports = new ArrayList<>();
                List<Double> portWeights = new ArrayList<>();
                double listed = 0;
                Iterator<Map.Entry<String, JsonNode>> it = n.path("topRemotePorts").fields();
                while (it.hasNext()) {
                    Map.Entry<String, JsonNode> e = it.next();
                    ports.add(Long.parseLong(e.getKey()));
                    portWeights.add(e.getValue().asDouble());
                    listed += e.getValue().asDouble();
                }
                if (ports.isEmpty()) {
                    ports.add(0L);
                    portWeights.add(1.0);
                    listed = connections;
                }
                list.add(new Endpoint(n.path("protocol").asLong(6), n.path("connectiondirection").asLong(0),
                        new Choice<>(ports, portWeights), Math.max(0, 1 - listed / connections),
                        Math.max(1, n.path("distinct_remote_ips").asLong(1))));
                weights.add(connections);
            }
            if (list.isEmpty()) {
                list.add(new Endpoint(6, 0, new Choice<>(List.of(443L), List.of(1.0)), 0, 1000));
                weights.add(1.0);
            }
            return new Choice<>(list, weights);
        }

        private static Platform platform(int id, JsonNode platform, JsonNode linkage, NamesFit fit) {
            JsonNode mix = platform.path("eventMix");
            double launch = mix.path("process_activity:1").asDouble(0);
            if (launch <= 0) throw new IllegalArgumentException(PLATFORMS[id] + " has no launches");
            Map<String, String> linked = Map.of(
                    "dns_activity:1", "dns_request",
                    "network_activity:1", "network_connection",
                    "file_activity:1", "file_write");
            List<Caused> caused = new ArrayList<>();
            double exit = 0;
            Iterator<Map.Entry<String, JsonNode>> it = mix.fields();
            while (it.hasNext()) {
                Map.Entry<String, JsonNode> e = it.next();
                String[] key = e.getKey().split(":");
                if (key[0].equals("other") || e.getKey().equals("process_activity:1")) continue;
                double perLaunch = e.getValue().asDouble() / launch;
                if (e.getKey().equals("process_activity:2")) {
                    exit = Math.min(1, perLaunch);
                    continue;
                }
                OcsfCatalog.INSTANCE.byName(key[0]); // fail fast on unknown classes
                JsonNode link = linkage.path(linked.getOrDefault(e.getKey(), ""));
                double p50 = link.path("events_per_process_p50").asDouble(1);
                double p99 = link.path("events_per_process_p99").asDouble(link.isMissingNode() ? 8 : 1);
                double mu = Math.log(Math.max(1, p50)), sigma = sigma(p50, p99, 2.3263);
                double mean = Math.exp(mu + sigma * sigma / 2);
                double probability = Math.min(1, perLaunch / mean);
                double scale = Math.max(1, perLaunch / mean);
                caused.add(new Caused(key[0], Long.parseLong(key[1]), probability, mu, sigma, scale));
            }
            JsonNode tree = platform.path("processTree");
            double meanKids = tree.path("parents").asDouble(0) > 0
                    ? tree.path("launches").asDouble() / tree.path("parents").asDouble()
                    : 2;
            return new Platform(id, caused.toArray(Caused[]::new), exit, Math.max(1, meanKids),
                    fit.names(id == 0));
        }
    }

    /** Fits the anonymous-name tail exponent to the measured top-N launch shares. */
    static final class NamesFit {
        final List<String> windows = new ArrayList<>(), unix = new ArrayList<>();
        final List<Double> windowsWeights = new ArrayList<>(), unixWeights = new ArrayList<>();
        final double topMass, exponent;
        final int distinct;

        NamesFit(JsonNode processes) {
            double launches = Math.max(1, processes.path("launches").asDouble(1)), listed = 0;
            for (JsonNode entry : processes.path("vocabulary")) {
                String name = entry.get(0).asText();
                double count = entry.get(1).asDouble();
                boolean win = processes.has("executableProfiles") || name.matches(".*\\.(exe|com|bat|scr|cmd)");
                (win ? windows : unix).add(name);
                (win ? windowsWeights : unixWeights).add(count);
                listed += count;
            }
            if (windows.isEmpty()) { windows.add("svchost.exe"); windowsWeights.add(1.0); }
            if (unix.isEmpty()) { unix.add("bash"); unixWeights.add(1.0); }
            int listedCount = processes.path("vocabulary").size();
            distinct = Math.max(listedCount + 1, processes.path("distinct_basenames").asInt(listedCount + 1));
            topMass = Math.min(1, listed / launches);
            double top1000 = processes.path("top1000_share").asDouble(Math.min(1, topMass + 0.01));
            double target = topMass >= 1 ? 0.5 : Math.max(0.01, Math.min(0.99,
                    (top1000 - topMass) / (1 - topMass)));
            int first = listedCount + 1, cut = Math.max(first + 1, Math.min(1000, distinct));
            double lo = 0.01, hi = 6;
            for (int i = 0; i < 60; i++) {
                double s = (lo + hi) / 2;
                double share = integral(first, cut, s) / integral(first, distinct + 1, s);
                if (share < target) lo = s; else hi = s;
            }
            exponent = (lo + hi) / 2;
        }

        Names names(boolean win) {
            return new Names(win ? windows : unix, win ? windowsWeights : unixWeights, topMass,
                    exponent, distinct, win);
        }
    }

    // ---------------------------------------------------------------------------------------
    // Generation

    /** The process a session describes, as reused by every row the session emits. */
    private record Proc(long pid, String name, String path, String cmd) {}

    @Override
    public Iterator<Row> call(Iterator<Long> indices) {
        return new Iterator<>() {
            private Iterator<Row> current = Collections.emptyIterator();

            public boolean hasNext() {
                while (!current.hasNext() && indices.hasNext()) current = session(indices.next()).iterator();
                return current.hasNext();
            }

            public Row next() {
                if (!hasNext()) throw new NoSuchElementException();
                return current.next();
            }
        };
    }

    List<Row> session(long index) {
        long s = OcsfCatalog.mix(seed ^ (index * 0x9e3779b97f4a7c15L) ^ 0x63616c69L);
        EventMetadata machine = identities.metadata(index);
        long customer = OcsfCatalog.hash(machine.customerId());
        long system = OcsfCatalog.hash(machine.systemId());
        Archetype a = archetypes[(int) Long.remainderUnsigned(customer, archetypes.length)];
        Platform p = a.platforms.pick(unit(system ^ 0x706c6174L));
        long start = machine.eventTime().toEpochMilli(), end = hourStart + 3_600_000 - 1;

        Proc generated = process(a, p, s, p.names.pick(s ^ 0x6e616d65L));
        Proc proc = analytics == null ? generated : analyticsLaunch(generated, p, index);
        // Parents, two tiers per machine: a share 1 - 1/meanKids of launches comes from about
        // sqrt(N) busy parents (services, shells; power law), the rest from a pool of 2N where most
        // parents have one child. N is this machine's expected session count. Simulated, this gives
        // children per parent p50 1, p90 2, p99 ~45 for mean 3, as measured.
        double n = Math.max(1, sessionsPerMachine * identities.activity(index));
        long slot;
        if (unit(s ^ 0x687562L) < 1 - 1 / p.meanKids) {
            slot = powerLaw(unit(s ^ 0x706172L), 1, (int) Math.min(1 << 20, Math.max(1, Math.sqrt(n))), 1.0);
        } else {
            slot = (1L << 32) + Long.remainderUnsigned(OcsfCatalog.mix(s ^ 0x706f6f6cL), (long) Math.ceil(2 * n));
        }
        long parentSeed = OcsfCatalog.mix(system ^ (slot * 0xc2b2ae3d27d4eb4fL));
        Proc parent = process(a, p, parentSeed, p.names.pick(parentSeed ^ 0x6e616d65L));

        List<Row> out = new ArrayList<>();
        Map<String, Object> launch = new HashMap<>();
        processFields(launch, "process.", proc);
        processFields(launch, "actor.process.", parent);
        osFields(launch, p);
        launch.put("actor.user.name", machine.username());
        if (analytics != null) {
            long first = AnalyticsEvents.launchTime(hourStart, machine);
            launch.put("actor.user.uid", AnalyticsEvents.user(machine));
            launch.put("process.uid", machine.eventId().toString());
            launch.put("actor.process.uid", new UUID(parentSeed, OcsfCatalog.mix(parentSeed)).toString());
            Row initial = row(s, 0, machine, first, OcsfCatalog.INSTANCE.byName("process_activity"), 1, launch);
            out.add(initial);
            analytics.emit(index, s, machine, initial.getString(0), (name, activity, fields, offset) -> {
                if (name.equals("process_activity")) fields.putAll(launch);
                else {
                    processFields(fields, "actor.process.", proc);
                    fields.put("actor.process.uid", machine.eventId().toString());
                    osFields(fields, p);
                    if (name.equals("file_activity") || name.equals("module_activity") || name.equals("authentication"))
                        caused(fields, a, name, OcsfCatalog.mix(s + out.size()), machine);
                }
                out.add(row(s, out.size(), machine, first + offset,
                        OcsfCatalog.INSTANCE.byName(name), activity, fields));
            });
            return out;
        }
        out.add(row(s, 0, machine, start, OcsfCatalog.INSTANCE.byName("process_activity"), 1, launch));

        long lifetime = Math.round(Math.exp(a.lifetimeMu + a.lifetimeSigma * normal(unit(s ^ 0x6c696665L))));
        long last = end;
        if (unit(s ^ 0x65786974L) < p.exitProbability && start + lifetime <= end) {
            last = start + lifetime;
            Map<String, Object> exit = new HashMap<>(launch);
            out.add(row(s, 1, machine, last, OcsfCatalog.INSTANCE.byName("process_activity"), 2, exit));
        }
        int sequence = 2;
        for (Caused c : p.caused) {
            OcsfCatalog.EventClass cls = c.cls();
            long cs = OcsfCatalog.mix(s ^ OcsfCatalog.hash(cls.name) ^ c.activity());
            if (unit(cs) >= c.probability()) continue;
            long count = Math.min(MAX_CAUSED, Math.max(1, Math.round(
                    c.scale() * Math.exp(c.mu() + c.sigma() * normal(unit(cs ^ 0x636e74L))))));
            for (long k = 0; k < count; k++, sequence++) {
                long es = OcsfCatalog.mix(cs + k * 0xd1b54a32d192ed03L);
                long time = start + (long) (unit(es ^ 0x74696d65L) * Math.max(1, last - start));
                Map<String, Object> fields = new HashMap<>();
                processFields(fields, "actor.process.", proc);
                if (cls.name.equals("process_activity")) processFields(fields, "process.", proc);
                osFields(fields, p);
                caused(fields, a, cls.name, es, machine);
                out.add(row(s, sequence, machine, Math.min(time, end), cls, c.activity(), fields));
            }
        }
        return out;
    }

    private Row row(long sessionSeed, long sequence, EventMetadata machine, long time,
            OcsfCatalog.EventClass cls, long activity, Map<String, Object> overrides) {
        long rowSeed = OcsfCatalog.mix(sessionSeed + (sequence + 1) * 0x9e3779b97f4a7c15L);
        EventMetadata identity = new EventMetadata(
                new UUID((rowSeed & 0xffffffffffff0fffL) | 0x4000L,
                        (OcsfCatalog.mix(rowSeed) & 0x3fffffffffffffffL) | 0x8000000000000000L),
                Instant.ofEpochMilli(time), machine.customerId(), machine.systemId(),
                machine.hostname(), machine.username());
        if (analytics != null) overrides.put("metadata.tenant_uid", machine.customerId());
        return rows.build(rowSeed, identity, cls, activity, overrides);
    }

    private static Proc analyticsLaunch(Proc original, Platform p, long index) {
        // Inert Q11 log fixtures. One match per 65,536 launches and one near miss per 4,096.
        // Indexing from zero also exercises both boundaries on the small correctness fixture.
        boolean hit = index % 65_536 == 0;
        if (!hit && index % 4_096 != 1) return original;
        String name = p.id == 0 ? "powershell.exe" : "pwsh";
        String path = (p.id == 0 ? "C:\\Windows\\System32\\" : "/usr/bin/") + name;
        return new Proc(original.pid(), name, path, path + " -enc " + "A".repeat(hit ? 120 : 119));
    }

    private Proc process(Archetype a, Platform p, long s, String name) {
        boolean usePowerShell = powershell.select(s, p.id == 0);
        if (usePowerShell) {
            name = "powershell.exe";
        } else if (powershell.share > 0 && isPowerShell(name)) {
            // The override is the total PowerShell share, not an addition to the base mix.
            int attempt = 0;
            do {
                if (++attempt > 1024)
                    throw new IllegalArgumentException("PowerShell override requires non-PowerShell executables");
                name = p.names.pick(OcsfCatalog.mix(s + attempt * 0x9e3779b97f4a7c15L));
            } while (isPowerShell(name));
        }
        long pid = 4 + Long.remainderUnsigned(OcsfCatalog.mix(s ^ 0x706964L), 1L << 22) * 4;
        String path = p.id == 0
                ? (unit(s ^ 0x646972L) < 0.6 ? "C:\\Windows\\System32\\"
                        : "C:\\Program Files\\Vendor" + Long.remainderUnsigned(OcsfCatalog.hash(name), 97) + "\\")
                        + name
                : (p.id == 2 && unit(s ^ 0x646972L) >= 0.7 ? "/usr/sbin/" : "/usr/bin/") + name;
        // Command lines repeat: most launches reuse one of a few argument sets per executable.
        long variant = unit(s ^ 0x766172L) < a.cmdDistinct
                ? OcsfCatalog.mix(s ^ 0x756e71L)
                : OcsfCatalog.hash(name) ^ powerLaw(unit(s ^ 0x76726eL), 1, 64, 1.2);
        int length = (int) Math.max(path.length() + 2, Math.min(32_000,
                Math.exp(a.cmdLengthMu + a.cmdLengthSigma * normal(unit(OcsfCatalog.mix(variant))))));
        if (usePowerShell) return new Proc(pid, name, path, powershell.command(path, s));
        Choice<Integer> measured = a.commandLengths.get(name);
        if (measured != null) {
            length = measured.pick(unit(s ^ 0x434d444c454eL));
            // Preserve empirical lengths exactly; raw command contents never enter the profile.
            String commandPath = path.length() <= length ? path : name;
            String command = length < 0 ? null
                    : (name.equals("powershell.exe") || name.equals("pwsh.exe")) && length >= 256
                            ? PowerShellTexts.inline(commandPath, s, length) : commandLine(commandPath, variant, length);
            return new Proc(pid, name, path, command);
        }
        return new Proc(pid, name, path, commandLine(path, variant, length));
    }

    private static boolean isPowerShell(String name) {
        return Set.of("powershell.exe", "pwsh.exe", "powershell", "pwsh").contains(name);
    }

    private static String commandLine(String path, long variant, int length) {
        StringBuilder b = new StringBuilder(length).append(path);
        String alphabet = "abcdefghijklmnopqrstuvwxyz0123456789";
        long x = variant;
        while (b.length() < length) {
            x = OcsfCatalog.mix(x + 0x9e3779b97f4a7c15L);
            b.append(' ').append((x & 3) == 0 ? "--" : "-");
            int word = 2 + (int) ((x >>> 8) % 10);
            for (int i = 0; i < word && b.length() < length; i++) {
                b.append(alphabet.charAt((int) ((x >>> (12 + i * 5)) & 31) % alphabet.length()));
            }
        }
        return b.substring(0, length);
    }

    private static void processFields(Map<String, Object> fields, String prefix, Proc proc) {
        Object[] values = {proc.pid(), proc.name(), proc.path(), proc.cmd()};
        for (int i = 0; i < values.length; i++) fields.put(prefix + PROCESS_FIELDS.get(i), values[i]);
    }

    private static void osFields(Map<String, Object> fields, Platform p) {
        fields.put(OS_FIELDS.get(0), OS_NAMES[p.id]);
        fields.put(OS_FIELDS.get(1), OS_TYPES[p.id]);
    }

    // ---------------------------------------------------------------------------------------
    // Column promotion

    private static final Map<String, List<OcsfCatalog.Promoted>> RANKINGS =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * The {@code n} promoted paths under this profile: first every field a session sets (the
     * calibrated values, which real EDR schemas keep as columns), then the remaining paths by
     * expected share of rows populated (class row share x presence under the sparse field
     * probabilities). Ties keep catalogue order.
     */
    static List<OcsfCatalog.Promoted> promoted(Config c, int n) {
        if (AnalyticsEvents.enabled(c)) return AnalyticsEvents.promoted(n);
        return RANKINGS.computeIfAbsent(
                Config.sha256(c.get(Config.CALIBRATION_JSON)) + ":" + n + ":"
                        + c.get("dataset.ocsf.optionalFieldProbability") + ":"
                        + c.get("dataset.ocsf.recommendedFieldProbability"),
                key -> rank(c, n));
    }

    private static List<OcsfCatalog.Promoted> rank(Config c, int n) {
        Map<String, Double> rows = new HashMap<>();
        try {
            JsonNode profile = new ObjectMapper().readTree(c.get(Config.CALIBRATION_JSON));
            int count = profile.get("archetypes").size();
            for (JsonNode node : profile.get("archetypes")) {
                Archetype a = new Archetype(node);
                for (int i = 0; i < a.platforms.values.size(); i++) {
                    Platform p = a.platforms.values.get(i);
                    double share = (a.platforms.cumulative[i] - (i == 0 ? 0 : a.platforms.cumulative[i - 1]))
                            / count;
                    rows.merge("process_activity", share * (1 + p.exitProbability), Double::sum);
                    for (Caused k : p.caused) {
                        rows.merge(k.className(), share * k.probability() * k.scale()
                                * Math.exp(k.mu() + k.sigma() * k.sigma() / 2), Double::sum);
                    }
                }
            }
        } catch (java.io.IOException e) {
            throw new IllegalArgumentException("Invalid calibration profile", e);
        }
        double total = rows.values().stream().mapToDouble(Double::doubleValue).sum();
        double optional = c.decimal("dataset.ocsf.optionalFieldProbability");
        double recommended = c.decimal("dataset.ocsf.recommendedFieldProbability");
        Map<String, Double> score = new HashMap<>();
        Set<String> calibrated = new HashSet<>();
        rows.forEach((name, weight) -> {
            OcsfCatalog.EventClass cls = OcsfCatalog.INSTANCE.byName(name);
            Set<String> set = new HashSet<>(OS_FIELDS);
            for (String f : PROCESS_FIELDS) set.add("actor.process." + f);
            if (name.equals("process_activity")) {
                for (String f : PROCESS_FIELDS) set.add("process." + f);
                set.add("actor.user.name");
            }
            set.addAll(CAUSED_FIELDS.getOrDefault(name, List.of()));
            for (OcsfCatalog.Field f : cls.fields) {
                if (set.contains(f.path)) calibrated.add(f.path);
                double presence = 1;
                if (!set.contains(f.path) && !OcsfEvents.FORCED_FIELDS.contains(f.path)) {
                    for (OcsfCatalog.Guard g : f.guards) presence *= g.recommended() ? recommended : optional;
                }
                score.merge(f.path, weight / total * presence, Double::sum);
            }
        });
        List<OcsfCatalog.Promoted> ranked = new ArrayList<>(OcsfCatalog.INSTANCE.rankedFields);
        Map<String, Integer> order = new HashMap<>();
        for (int i = 0; i < ranked.size(); i++) order.put(ranked.get(i).path(), i);
        ranked.sort(Comparator.comparing((OcsfCatalog.Promoted f) -> !calibrated.contains(f.path()))
                .thenComparingDouble(f -> -score.getOrDefault(f.path(), 0.0))
                .thenComparingInt(f -> order.get(f.path())));
        return List.copyOf(ranked.subList(0, n));
    }

    private static void caused(Map<String, Object> fields, Archetype a, String cls, long s,
            EventMetadata machine) {
        switch (cls) {
            case "dns_activity" -> {
                long registered = powerLaw(unit(s ^ 0x726567L), 1, (int) Math.min(Integer.MAX_VALUE, a.registeredDomains), 1.0);
                long sub = powerLaw(unit(s ^ 0x737562L), 1, (int) Math.min(Integer.MAX_VALUE, a.domainsPerRegistered), 1.0);
                fields.put("query.hostname", "h" + Long.toString(sub, 36) + ".d"
                        + Long.toString(registered, 36) + ".example");
                fields.put("query.type", unit(s ^ 0x747970L) < 0.75 ? "A" : "AAAA");
            }
            case "network_activity" -> {
                Endpoint e = a.endpoints.pick(unit(s ^ 0x656e64L));
                long port = unit(s ^ 0x6f7468L) < e.otherPorts()
                        ? 1024 + Long.remainderUnsigned(OcsfCatalog.mix(s ^ 0x706f72L), 64_512)
                        : e.ports().pick(unit(s ^ 0x707274L));
                long ip = powerLaw(unit(s ^ 0x6970L), 1, (int) Math.min(Integer.MAX_VALUE, e.distinctIps()), 1.0);
                long h = OcsfCatalog.mix(ip ^ 0x616464L);
                fields.put("dst_endpoint.ip", (11 + (h & 0x7f)) + "." + ((h >>> 8) & 0xff) + "."
                        + ((h >>> 16) & 0xff) + "." + (1 + ((h >>> 24) & 0xfd)));
                fields.put("dst_endpoint.port", port);
                fields.put("connection_info.protocol_num", e.protocol());
                fields.put("connection_info.direction_id", e.direction() == 1 ? 1L : 2L);
            }
            case "file_activity" -> {
                String ext = a.extensions.pick(unit(s ^ 0x657874L));
                long rank = powerLaw(unit(s ^ 0x70617468L), 1,
                        (int) Math.min(Integer.MAX_VALUE, a.pathsPerExtension.getOrDefault(ext, 1000L)), 1.0);
                String name = "f" + Long.toString(OcsfCatalog.mix(rank ^ OcsfCatalog.hash(ext)) >>> 40, 36) + "." + ext;
                fields.put("file.name", name);
                fields.put("file.path", "C:\\Users\\" + machine.username() + "\\AppData\\Local\\d"
                        + Long.toString(rank % 4096, 36) + "\\" + name);
            }
            case "module_activity" -> {
                long rank = powerLaw(unit(s ^ 0x6d6f64L), 1, 5000, 1.0);
                fields.put("module.file.name", "lib" + Long.toString(rank, 36) + ".dll");
                fields.put("module.file.path", "C:\\Windows\\System32\\lib" + Long.toString(rank, 36) + ".dll");
            }
            case "authentication" -> {
                fields.put("logon_type_id", a.logonTypes.pick(unit(s ^ 0x6c6f67L)));
                fields.put("user.name", machine.username());
            }
            default -> {}
        }
    }

    // ---------------------------------------------------------------------------------------
    // Distributions

    static double unit(long value) {
        return (OcsfCatalog.mix(value) >>> 11) * 0x1.0p-53;
    }

    /** Lognormal sigma from a median and an upper quantile at {@code z} standard deviations. */
    static double sigma(double p50, double upper, double z) {
        return p50 > 0 && upper > p50 ? Math.log(upper / p50) / z : 0;
    }

    /** Integer in [first, last] with density proportional to x^-s (continuous inverse CDF). */
    static long powerLaw(double u, int first, int last, double s) {
        if (last <= first) return first;
        double a = first, b = last + 1.0, x;
        if (Math.abs(s - 1) < 1e-9) x = a * Math.pow(b / a, u);
        else {
            double e = 1 - s;
            x = Math.pow(Math.pow(a, e) + u * (Math.pow(b, e) - Math.pow(a, e)), 1 / e);
        }
        return Math.min(last, Math.max(first, (long) Math.floor(x)));
    }

    static double integral(double a, double b, double s) {
        return Math.abs(s - 1) < 1e-9 ? Math.log(b / a)
                : (Math.pow(b, 1 - s) - Math.pow(a, 1 - s)) / (1 - s);
    }

    /** Standard normal quantile (Acklam's rational approximation, |error| < 1.2e-9). */
    static double normal(double p) {
        p = Math.min(1 - 1e-12, Math.max(1e-12, p));
        double[] a = {-3.969683028665376e+01, 2.209460984245205e+02, -2.759285104469687e+02,
                1.383577518672690e+02, -3.066479806614716e+01, 2.506628277459239e+00};
        double[] b = {-5.447609879822406e+01, 1.615858368580409e+02, -1.556989798598866e+02,
                6.680131188771972e+01, -1.328068155288572e+01};
        double[] c = {-7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e+00,
                -2.549732539343734e+00, 4.374664141464968e+00, 2.938163982698783e+00};
        double[] d = {7.784695709041462e-03, 3.224671290700398e-01, 2.445134137142996e+00,
                3.754408661907416e+00};
        if (p < 0.02425) {
            double q = Math.sqrt(-2 * Math.log(p));
            return (((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5])
                    / ((((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1);
        }
        if (p > 1 - 0.02425) return -normal(1 - p);
        double q = p - 0.5, r = q * q;
        return (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * q
                / (((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1);
    }
}

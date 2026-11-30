package dev.sparkbench.dataset;

import com.fasterxml.jackson.databind.ObjectMapper;

import dev.sparkbench.core.Config;

import org.apache.spark.sql.Row;

import java.nio.file.Path;
import java.util.*;

/** Exercises real catalogue rows, including optional objects inside arrays. */
public final class TemplatePresenceSelfTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    private static void check(boolean value, String message) {
        if (!value) throw new AssertionError(message);
    }

    private static void paths(Object value, String prefix, Set<String> out) {
        if (value instanceof Map<?, ?> map) {
            map.forEach((k, v) -> paths(v, prefix + "/" + k, out));
        } else if (value instanceof List<?> list) {
            out.add(prefix + "[]");
            list.forEach(v -> paths(v, prefix + "[]", out));
        } else if (value != null) out.add(prefix);
    }

    private static Set<String> shape(Row row, int attrs) throws Exception {
        Set<String> out = new TreeSet<>();
        for (int j = 0; j < row.length() - 1; j++)
            if (j != attrs && !row.isNullAt(j)) out.add("column/" + j);
        for (var e : row.<String, String>getJavaMap(attrs).entrySet()) {
            Object value;
            try {
                value = JSON.readValue(e.getValue(), Object.class);
            } catch (Exception ex) {
                value = e.getValue();
            }
            paths(value, "attributes/" + e.getKey(), out);
        }
        return out;
    }

    /** Deterministic sample of the same calibrated generator used by the Minikube tables. */
    private static List<Map<String, Object>> calibratedShapes(Config config) throws Exception {
        CalibratedEvents events = new CalibratedEvents(config);
        int attrs = EventTable.generationSchema(config).fieldIndex("attributes");
        int activity = EventTable.generationSchema(config).fieldIndex("activity_id");
        Map<String, List<Set<String>>> groups = new TreeMap<>();
        for (long session = 0; session < 128; session++) {
            for (Row row : events.session(session)) {
                String key = row.getString(4) + ":" + row.getLong(activity);
                List<Set<String>> samples = groups.computeIfAbsent(key, k -> new ArrayList<>());
                if (samples.size() < 64) samples.add(shape(row, attrs));
            }
        }
        List<Map<String, Object>> result = new ArrayList<>();
        for (var entry : groups.entrySet()) {
            List<Set<String>> shapes = entry.getValue();
            Set<String> common = new TreeSet<>(shapes.get(0)), union = new TreeSet<>();
            Set<Set<String>> distinct = new HashSet<>();
            for (Set<String> sample : shapes) {
                common.retainAll(sample);
                union.addAll(sample);
                distinct.add(sample);
            }
            Map<String, Object> stats = new LinkedHashMap<>();
            stats.put("classActivity", entry.getKey());
            stats.put("sampleEvents", shapes.size());
            stats.put("distinctShapes", distinct.size());
            stats.put("commonPaths", common.size());
            stats.put("unionPaths", union.size());
            stats.put("commonFraction", (double) common.size() / union.size());
            result.add(stats);
        }
        return result;
    }

    public static void main(String[] args) throws Exception {
        PowerShellTexts text =
                new PowerShellTexts(
                        Config.load(Path.of("config/base.properties"))
                                .with("dataset.powershell.sessionShare", "1")
                                .with("dataset.powershell.inlineShare", "1"));
        List<Integer> lengths = new ArrayList<>();
        for (long i = 0; i < 10000; i++) {
            check(text.select(i, true) && !text.select(i, false), "PowerShell Windows scope");
            String command = text.command("C:\\Windows\\System32\\powershell.exe", i);
            check(
                    command.equals(text.command("C:\\Windows\\System32\\powershell.exe", i)),
                    "PowerShell determinism");
            check(
                    command.length() >= 128 && command.length() <= 24700,
                    "PowerShell bounded command length");
            check(
                    command.contains("-Command") && command.endsWith("}\""),
                    "Complete inline script");
            lengths.add(command.length());
        }
        Collections.sort(lengths);
        check(lengths.get(5000) > 1700 && lengths.get(5000) < 2400, "PowerShell median");
        check(lengths.get(9900) > 13000 && lengths.get(9900) < 19000, "PowerShell long tail");
        PowerShellTexts fivePercent =
                new PowerShellTexts(
                        Config.load(Path.of("config/base.properties"))
                                .with("dataset.powershell.sessionShare", "0.05"));
        int powershellSessions = 0;
        for (long i = 0; i < 100000; i++) if (fivePercent.select(i, true)) powershellSessions++;
        check(
                powershellSessions > 4700 && powershellSessions < 5300,
                "Five percent PowerShell selection");
        Config measuredConfig =
                Config.load(Path.of("config/deployments/minikube/prototype.properties"));
        var measuredJson =
                JSON.readTree(measuredConfig.get(Config.CALIBRATION_JSON))
                        .path("archetypes")
                        .get(0);
        var archetype = new CalibratedEvents.Archetype(measuredJson);
        var measuredNames =
                new CalibratedEvents.NamesFit(measuredJson.path("processes")).names(true);
        Map<String, Integer> observed = new HashMap<>();
        Map<String, Long> sums = new HashMap<>();
        for (long i = 0; i < 200000; i++) {
            String name = measuredNames.pick(i);
            check(
                    archetype.commandLengths.containsKey(name),
                    "Every measured executable has a histogram");
            int size =
                    archetype
                            .commandLengths
                            .get(name)
                            .pick(CalibratedEvents.unit(i ^ 0x434d444c454eL));
            observed.merge(name, 1, Integer::sum);
            sums.merge(name, (long) size, Long::sum);
        }
        for (var executable : measuredJson.path("processes").path("executableProfiles")) {
            String name = executable.path("name").asText();
            double expectedShare = executable.path("share").asDouble();
            check(
                    Math.abs(observed.getOrDefault(name, 0) / 200000.0 - expectedShare) < 0.005,
                    "Measured executable share: " + name);
            if (observed.getOrDefault(name, 0) > 1000
                    && executable.path("missingCommandLines").asInt() == 0)
                check(
                        Math.abs(
                                        sums.get(name) / (double) observed.get(name)
                                                - executable.path("meanBytes").asDouble())
                                < 4,
                        "Measured length mean: " + name);
        }
        Config c = Config.load(Path.of("config/base.properties"));
        Config fixed =
                c.with("dataset.ocsf.fieldPresenceMode", "template-v1")
                        .with("dataset.ocsf.templateVariableGroupFraction", "0");
        fixed.validateWorkload();
        int attrs = EventTable.generationSchema(c).fieldIndex("attributes");
        OcsfEvents stable = new OcsfEvents(fixed), stress = new OcsfEvents(c);
        boolean changedByActivity = false, stressVaries = false;
        for (var cls : OcsfCatalog.INSTANCE.classes) {
            long activity = Long.parseLong(cls.byPath.get("activity_id").enumKeys[0]);
            Row first = stable.rowForClass(0, cls, activity);
            Set<String> expected = shape(first, attrs);
            for (int i = 1; i <= 8; i++) {
                check(
                        expected.equals(shape(stable.rowForClass(i, cls, activity), attrs)),
                        "stable nested shape for " + cls.name);
            }
            check(first.equals(new OcsfEvents(fixed).rowForClass(0, cls, activity)), "determinism");
            if (cls.byPath.get("activity_id").enumKeys.length > 1) {
                long next = Long.parseLong(cls.byPath.get("activity_id").enumKeys[1]);
                changedByActivity |=
                        !expected.equals(shape(stable.rowForClass(0, cls, next), attrs));
            }
            stressVaries |=
                    !shape(stress.rowForClass(0, cls, activity), attrs)
                            .equals(shape(stress.rowForClass(1, cls, activity), attrs));
        }
        check(changedByActivity, "activity-specific templates");
        check(stressVaries, "historical per-row stress mode retained");
        check(
                !Generator.inputFingerprint(c).equals(Generator.inputFingerprint(fixed)),
                "new input contract");
        for (String invalid : List.of("unknown", "template")) {
            try {
                c.with("dataset.ocsf.fieldPresenceMode", invalid).validateWorkload();
                throw new AssertionError("accepted mode");
            } catch (IllegalArgumentException expected) {
            }
        }
        // Guaranteed variable groups: rows vary, but members of the same object group share a gate.
        Config variable =
                fixed.with("dataset.ocsf.templateVariableGroupFraction", "1")
                        .with("dataset.ocsf.templateGroupPresenceProbability", "0.5")
                        .with("dataset.ocsf.optionalFieldProbability", "1")
                        .with("dataset.ocsf.recommendedFieldProbability", "1");
        OcsfEvents v = new OcsfEvents(variable);
        var file =
                Arrays.stream(OcsfCatalog.INSTANCE.classes)
                        .filter(x -> x.name.equals("file_activity"))
                        .findFirst()
                        .orElseThrow();
        Set<Boolean> gates = new HashSet<>();
        for (int i = 0; i < 32; i++) {
            Row row = v.rowForClass(i, file, 1L);
            Set<String> keys = row.<String, String>getJavaMap(attrs).keySet();
            boolean a = keys.contains("device.location.lat"),
                    b = keys.contains("device.location.long");
            check(a == b, "location coordinates vary together");
            gates.add(a);
        }
        check(gates.size() == 2, "optional group varies between rows");
        Config prototype = Config.load(Path.of("config/deployments/minikube/prototype.properties"));
        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put(
                "description",
                "First 128 generated process sessions; at most 64 events per class/activity."
                    + " Non-null promoted paths and recursive attribute paths; array indices"
                    + " ignored. This is a generator sample, not a scan of the persisted tables or"
                    + " production telemetry.");
        evidence.put("template", calibratedShapes(prototype));
        evidence.put(
                "rowRandom",
                calibratedShapes(prototype.with("dataset.ocsf.fieldPresenceMode", "row-random")));
        Path output = Path.of("build/minikube-prototype/template-shape-evidence.json");
        java.nio.file.Files.createDirectories(output.getParent());
        JSON.writerWithDefaultPrettyPrinter().writeValue(output.toFile(), evidence);
        System.out.println("Template presence checks passed for all 86 classes");
    }
}

package dev.sparkbench.core;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Explicit workstation-side configuration selection shared by both runners. */
public record RunProfiles(Config site, List<Path> engines) {
    public static RunProfiles parse(String[] args) throws IOException {
        Config site = Config.load(Path.of(args[1]));
        List<Path> engines = new ArrayList<>();
        for (int i = 2; i < args.length; i++) {
            String arg = args[i];
            if (!arg.startsWith("--")) {
                engines.add(Path.of(arg));
                continue;
            }
            if (!Set.of("--resources", "--workload", "--overrides", "--strategy").contains(arg)) {
                throw new IllegalArgumentException("Unknown option: " + arg);
            }
            if (++i == args.length) throw new IllegalArgumentException("Missing value for " + arg);
            String value = args[i];
            switch (arg) {
                case "--resources" -> site = site.withResources(Path.of(value));
                case "--workload" -> site = site.withWorkload(Path.of(value));
                case "--overrides" ->
                        site =
                                site.with(
                                        "config.overrides",
                                        Path.of(value).toAbsolutePath().normalize().toString());
                case "--strategy" -> {
                    if (!Set.of("sort", "binpack").contains(value))
                        throw new IllegalArgumentException("Unsupported strategy: " + value);
                    site = site.with("benchmark.compactionStrategy", value);
                }
            }
        }
        return new RunProfiles(site, List.copyOf(engines));
    }
}

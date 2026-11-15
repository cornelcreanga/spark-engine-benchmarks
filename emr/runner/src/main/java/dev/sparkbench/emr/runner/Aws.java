package dev.sparkbench.emr.runner;

import dev.sparkbench.core.Config;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** AWS CLI invocations; credentials come from the CLI's normal environment/profile chain. */
final class Aws {
    private final List<String> prefix;

    Aws(Config c) {
        prefix = new ArrayList<>(List.of("aws", "--region", c.get("emr.region")));
        if (c.all().containsKey("emr.awsProfile")) {
            prefix.addAll(List.of("--profile", c.get("emr.awsProfile")));
        }
    }

    String run(String... args) throws Exception {
        return run(600, args);
    }

    String run(long seconds, String... args) throws Exception {
        List<String> cmd = new ArrayList<>(prefix);
        cmd.addAll(List.of(args));
        System.out.println("$ " + String.join(" ", cmd));
        Path output = Files.createTempFile("sparkbench-aws-", ".log");
        Path errors = Files.createTempFile("sparkbench-aws-errors-", ".log");
        try {
            Process p =
                    new ProcessBuilder(cmd)
                            .redirectOutput(output.toFile())
                            .redirectError(errors.toFile())
                            .start();
            if (!p.waitFor(seconds, TimeUnit.SECONDS)) {
                p.destroyForcibly();
                p.waitFor();
                throw new IOException("Command timed out: " + cmd);
            }
            String text = Files.readString(output);
            if (p.exitValue() != 0) {
                throw new IOException(
                        "Command exited "
                                + p.exitValue()
                                + ": "
                                + cmd
                                + "\n"
                                + text
                                + Files.readString(errors));
            }
            return text;
        } finally {
            Files.deleteIfExists(output);
            Files.deleteIfExists(errors);
        }
    }

    String text(String... args) throws Exception {
        return run(args).trim();
    }
}

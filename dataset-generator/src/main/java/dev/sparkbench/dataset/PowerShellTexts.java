package dev.sparkbench.dataset;

import dev.sparkbench.core.Config;

import java.io.Serializable;

/**
 * Opt-in synthetic inline PowerShell workload; its frequencies are not production estimates.
 */
final class PowerShellTexts implements Serializable {
    final double share;
    private final double inlineShare;
    private final double median;
    private final double sigma;

    PowerShellTexts(Config config) {
        share = probability(config, "dataset.powershell.sessionShare", "0");
        inlineShare = probability(config, "dataset.powershell.inlineShare", "0.7");
        median = Double.parseDouble(config.get("dataset.powershell.inlineMedianBytes", "2048"));
        double p99 = Double.parseDouble(config.get("dataset.powershell.inlineP99Bytes", "16384"));
        if (!Double.isFinite(median)
                || !Double.isFinite(p99)
                || median < 256
                || p99 < median
                || p99 > 24576) {
            throw new IllegalArgumentException(
                    "PowerShell inline sizes require 256 <= median <= p99 <= 24576");
        }
        sigma = Math.log(p99 / median) / 2.3263;
    }

    private static double probability(Config c, String key, String fallback) {
        double value = Double.parseDouble(c.get(key, fallback));
        if (!Double.isFinite(value) || value < 0 || value > 1)
            throw new IllegalArgumentException("Invalid " + key);
        return value;
    }

    boolean select(long seed, boolean windows) {
        return windows && CalibratedEvents.unit(seed ^ 0x505348415245L) < share;
    }

    String command(String path, long seed) {
        if (CalibratedEvents.unit(seed ^ 0x494e4c494e45L) >= inlineShare)
            return path
                    + " -NoProfile -File C:\\Scripts\\Inventory-"
                    + Long.toUnsignedString(seed, 36)
                    + ".ps1";
        int target =
                (int)
                        Math.max(
                                256,
                                Math.min(
                                        24576,
                                        Math.round(
                                                Math.exp(
                                                        Math.log(median)
                                                                + sigma
                                                                * CalibratedEvents.normal(
                                                                CalibratedEvents
                                                                        .unit(
                                                                                seed
                                                                                        ^ 0x4c454e475448L))))));
        return inline(path, seed, target);
    }

    static String inline(String path, long seed, int target) {
        StringBuilder text = new StringBuilder(target);
        text.append(path).append(" -NoProfile -Command \"& {\n");
        long x = seed;
        while (true) {
            x = OcsfCatalog.mix(x + 0x9e3779b97f4a7c15L);
            String statement =
                    "$item = [pscustomobject]@{Name='asset-"
                            + Long.toUnsignedString(x, 36)
                            + "';Status='Healthy';Group='inventory'}; Write-Output $item;\n";
            if (text.length() + statement.length() + 2 > target) break;
            text.append(statement);
        }
        while (text.length() < target - 2) text.append(' ');
        return text.append("}\"").toString();
    }
}

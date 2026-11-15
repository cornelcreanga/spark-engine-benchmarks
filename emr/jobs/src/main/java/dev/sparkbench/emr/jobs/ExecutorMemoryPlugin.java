package dev.sparkbench.emr.jobs;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.spark.api.plugin.DriverPlugin;
import org.apache.spark.api.plugin.ExecutorPlugin;
import org.apache.spark.api.plugin.PluginContext;
import org.apache.spark.api.plugin.SparkPlugin;

import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Reports executor memory to the driver, which prints one EXECUTOR_MEMORY line per sample to
 * stdout (persisted in driver.log): process RSS from /proc, JVM heap and direct buffers, and
 * Comet's native memory log lines, which EMR's WARN root logger would otherwise suppress.
 */
public final class ExecutorMemoryPlugin implements SparkPlugin {
    /** Spark Logging names the logger after the class, without Scala's trailing '$'. */
    static final String COMET_LOGGER = "org.apache.comet.CometExecIterator";

    @Override
    public DriverPlugin driverPlugin() {
        return new DriverPlugin() {
            @Override
            public Object receive(Object message) {
                System.out.println("EXECUTOR_MEMORY " + message);
                return null;
            }
        };
    }

    @Override
    public ExecutorPlugin executorPlugin() {
        return new ExecutorPlugin() {
            private ScheduledExecutorService sampler;
            private AbstractAppender appender;

            @Override
            public void init(PluginContext ctx, Map<String, String> extraConf) {
                String id = ctx.executorID();
                long seconds = ctx.conf().getLong("spark.sparkbench.memorySampleSeconds", 10);
                sampler =
                        Executors.newSingleThreadScheduledExecutor(
                                r -> {
                                    Thread t = new Thread(r, "sparkbench-memory-sampler");
                                    t.setDaemon(true);
                                    return t;
                                });
                sampler.scheduleAtFixedRate(
                        () -> send(ctx, sample(id)), 0, seconds, TimeUnit.SECONDS);
                appender =
                        new AbstractAppender(
                                "sparkbench-comet-memory", null, null, true, Property.EMPTY_ARRAY) {
                            @Override
                            public void append(LogEvent event) {
                                String text = event.getMessage().getFormattedMessage();
                                if (text.startsWith("Comet native memory usage")) {
                                    send(ctx, json(id, "comet", text));
                                }
                            }
                        };
                appender.start();
                LoggerContext context = (LoggerContext) LogManager.getContext(false);
                Configuration config = context.getConfiguration();
                LoggerConfig logger = new LoggerConfig(COMET_LOGGER, Level.INFO, true);
                logger.addAppender(appender, Level.INFO, null);
                config.addLogger(COMET_LOGGER, logger);
                context.updateLoggers();
            }

            @Override
            public void shutdown() {
                if (sampler != null) sampler.shutdownNow();
                if (appender != null) appender.stop();
            }
        };
    }

    private static void send(PluginContext ctx, String message) {
        try {
            ctx.send(message);
        } catch (Exception e) {
            // Sampling must never fail a task; a lost sample only leaves a gap.
        }
    }

    private static String sample(String id) {
        long rss = -1;
        try {
            for (String line : Files.readAllLines(Path.of("/proc/self/status"))) {
                if (line.startsWith("VmRSS:")) {
                    rss = Long.parseLong(line.replaceAll("\\D", "")) * 1024;
                }
            }
        } catch (Exception e) {
            // Not Linux; leave -1.
        }
        long direct = 0;
        for (BufferPoolMXBean pool :
                ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)) {
            if (pool.getName().equals("direct")) direct = pool.getMemoryUsed();
        }
        return "{\"executor\":\""
                + id
                + "\",\"epochMillis\":"
                + System.currentTimeMillis()
                + ",\"rssBytes\":"
                + rss
                + ",\"heapUsedBytes\":"
                + ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed()
                + ",\"nonHeapUsedBytes\":"
                + ManagementFactory.getMemoryMXBean().getNonHeapMemoryUsage().getUsed()
                + ",\"directBytes\":"
                + direct
                + activity()
                + "}";
    }

    /**
     * Cumulative counters for rate analysis: process CPU split by thread name (JVM task threads
     * versus native runtime threads), process I/O, and the node's CPU, disk, network, and
     * pressure-stall counters (shared by the executors on a node; deduplicate by host).
     */
    private static String activity() {
        StringBuilder out = new StringBuilder();
        try {
            out.append(",\"host\":\"")
                    .append(java.net.InetAddress.getLocalHost().getHostName())
                    .append('"');
            Map<String, Long> threads = new java.util.TreeMap<>();
            try (var tasks = Files.list(Path.of("/proc/self/task"))) {
                for (Path task : (Iterable<Path>) tasks::iterator) {
                    try {
                        String stat = Files.readString(task.resolve("stat"));
                        String name =
                                stat.substring(stat.indexOf('(') + 1, stat.lastIndexOf(')'))
                                        .replaceAll("[0-9]+", "#")
                                        .replace("\"", "");
                        String[] f = stat.substring(stat.lastIndexOf(')') + 2).split(" ");
                        // Fields 14 and 15 of stat (utime, stime), offset by the two skipped.
                        threads.merge(
                                name, Long.parseLong(f[11]) + Long.parseLong(f[12]), Long::sum);
                    } catch (Exception e) {
                        // The thread exited while listing.
                    }
                }
            }
            out.append(",\"threadCpuTicks\":{");
            String sep = "";
            for (var e : threads.entrySet()) {
                out.append(sep).append('"').append(e.getKey()).append("\":").append(e.getValue());
                sep = ",";
            }
            out.append('}');
            out.append(",\"processIo\":{");
            sep = "";
            for (String line : Files.readAllLines(Path.of("/proc/self/io"))) {
                String[] kv = line.split(":\\s*");
                out.append(sep).append('"').append(kv[0]).append("\":").append(kv[1]);
                sep = ",";
            }
            out.append('}');
            String[] cpu = Files.readAllLines(Path.of("/proc/stat")).get(0).trim().split("\\s+");
            out.append(",\"nodeCpuTicks\":{");
            String[] names = {"user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal"};
            for (int i = 0; i < names.length; i++) {
                out.append(i == 0 ? "" : ",")
                        .append('"')
                        .append(names[i])
                        .append("\":")
                        .append(cpu[i + 1]);
            }
            out.append('}');
            out.append(",\"nodeDisks\":{");
            sep = "";
            for (String line : Files.readAllLines(Path.of("/proc/diskstats"))) {
                String[] f = line.trim().split("\\s+");
                // Whole NVMe (EBS) devices only: sectors read, sectors written, ms doing I/O.
                if (f[2].matches("nvme[0-9]+n[0-9]+")) {
                    out.append(sep)
                            .append('"')
                            .append(f[2])
                            .append("\":[")
                            .append(f[5])
                            .append(',')
                            .append(f[9])
                            .append(',')
                            .append(f[12])
                            .append(']');
                    sep = ",";
                }
            }
            out.append('}');
            long rx = 0, tx = 0;
            for (String line : Files.readAllLines(Path.of("/proc/net/dev"))) {
                if (!line.contains(":") || line.trim().startsWith("lo:")) continue;
                String[] f = line.substring(line.indexOf(':') + 1).trim().split("\\s+");
                rx += Long.parseLong(f[0]);
                tx += Long.parseLong(f[8]);
            }
            out.append(",\"nodeNet\":[").append(rx).append(',').append(tx).append(']');
            for (String kind : new String[] {"cpu", "io", "memory"}) {
                Path p = Path.of("/proc/pressure/" + kind);
                if (Files.exists(p)) {
                    // "some" line: share of time at least one task stalled, and the total in us.
                    String[] f = Files.readAllLines(p).get(0).split(" ");
                    out.append(",\"pressure_")
                            .append(kind)
                            .append("\":[")
                            .append(f[1].substring(6))
                            .append(',')
                            .append(f[4].substring(6))
                            .append(']');
                }
            }
        } catch (Exception e) {
            // Not Linux or an unexpected /proc format; the memory fields still go out.
        }
        return out.toString();
    }

    private static String json(String id, String kind, String text) {
        return "{\"executor\":\""
                + id
                + "\",\"epochMillis\":"
                + System.currentTimeMillis()
                + ",\""
                + kind
                + "\":\""
                + text.replace("\\", "\\\\").replace("\"", "\\\"")
                + "\"}";
    }
}

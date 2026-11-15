package dev.sparkbench.emr.jobs;

import dev.sparkbench.core.Config;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.spark.sql.SparkSession;

import java.io.*;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

/**
 * EMR step entry point. Loads the job configuration from S3, injects the Polaris credential at
 * runtime (it never appears in step arguments), runs the shared job, and persists driver stdout to
 * S3 so the runner can read BENCH_RESULT/BENCH_VALIDATION lines without waiting for EMR log push.
 */
public final class EmrMain {
    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            throw new IllegalArgumentException(
                    "Usage: prepare|generate|compact|validate|reset CONFIG_URI OUTPUT_URI");
        }
        Configuration hadoop = new Configuration();
        java.nio.file.Path local = Files.createTempFile("spark-bench-", ".properties");
        Files.write(local, read(hadoop, args[1]));
        Config c = Config.load(local);
        PrintStream console = System.out;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        System.setOut(new PrintStream(new Tee(console, captured), true, StandardCharsets.UTF_8));
        try {
            SparkSession spark =
                    SparkSession.builder().appName("spark-bench-" + args[0]).getOrCreate();
            if (!c.get("polaris.credentialUri", "").isBlank()) {
                // Catalogs load lazily from session conf, so this applies to the first use.
                spark.conf()
                        .set(
                                "spark.sql.catalog." + c.get("catalog.name") + ".credential",
                                new String(
                                                read(hadoop, c.get("polaris.credentialUri")),
                                                StandardCharsets.UTF_8)
                                        .trim());
            }
            if (c.all().containsKey("emr.dropHadoopConfPrefix")) {
                // EMR defaults set keys (e.g. parquet.preread.footer.enabled) that make Comet fall
                // back from its native Iceberg writer; drop them before any plan is built.
                String prefix = c.get("emr.dropHadoopConfPrefix");
                java.util.Set<String> keep =
                        java.util.Set.of(c.get("emr.keepHadoopConf", "").split(","));
                Configuration conf = spark.sparkContext().hadoopConfiguration();
                java.util.List<String> dropped = new java.util.ArrayList<>();
                for (var entry : conf) {
                    if (entry.getKey().startsWith(prefix) && !keep.contains(entry.getKey())) {
                        dropped.add(entry.getKey());
                    }
                }
                dropped.forEach(conf::unset);
                System.out.println("EMR_HADOOP_CONF_DROPPED " + dropped);
            }
            dev.sparkbench.jobs.Main.main(new String[] {args[0], local.toString()});
        } catch (Throwable t) {
            t.printStackTrace(System.out);
            throw t;
        } finally {
            System.out.flush();
            System.setOut(console);
            write(hadoop, args[2] + "/driver-stdout.log", captured.toByteArray());
        }
    }

    private static byte[] read(Configuration hadoop, String uri) throws IOException {
        org.apache.hadoop.fs.Path path = new org.apache.hadoop.fs.Path(uri);
        try (InputStream in = FileSystem.get(URI.create(uri), hadoop).open(path)) {
            return in.readAllBytes();
        }
    }

    private static void write(Configuration hadoop, String uri, byte[] data) throws IOException {
        org.apache.hadoop.fs.Path path = new org.apache.hadoop.fs.Path(uri);
        try (FSDataOutputStream out = FileSystem.get(URI.create(uri), hadoop).create(path, true)) {
            out.write(data);
        }
    }

    private static final class Tee extends OutputStream {
        private final OutputStream a;
        private final OutputStream b;

        Tee(OutputStream a, OutputStream b) {
            this.a = a;
            this.b = b;
        }

        @Override
        public synchronized void write(int value) throws IOException {
            a.write(value);
            b.write(value);
        }

        @Override
        public synchronized void write(byte[] bytes, int offset, int length) throws IOException {
            a.write(bytes, offset, length);
            b.write(bytes, offset, length);
        }

        @Override
        public void flush() throws IOException {
            a.flush();
            b.flush();
        }
    }
}

package dev.sparkbench.hardwood;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetWriter;

import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

/** Independent single-caller writers sharing immutable input batches, without a Spark session. */
public final class ParallelMain {
    static final List<Object[]> END = List.of();

    static long gcMillis() {
        return ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(b -> Math.max(0, b.getCollectionTime()))
                .sum();
    }

    static Map<String, Object> write(Path input, Path directory, String engine, int writers)
            throws Exception {
        if (!Set.of("hardwood", "parquet-mr").contains(engine) || writers < 1)
            throw new IllegalArgumentException("Invalid engine/writer count");
        Files.createDirectory(directory);
        var schema = Main.inputSchema(input);
        FileSchema hwSchema;
        try (var ctx = HardwoodContext.create(0);
                var file = dev.hardwood.reader.ParquetFileReader.open(InputFile.of(input), ctx)) {
            hwSchema = file.getFileSchema();
        }
        var failure = new AtomicReference<Throwable>();
        var queues = new ArrayList<BlockingQueue<List<Object[]>>>();
        var results = new ArrayList<Future<Map<String, Object>>>();
        var ready = new CountDownLatch(writers);
        var startGate = new CountDownLatch(1);
        var pool =
                Executors.newFixedThreadPool(
                        writers,
                        r -> {
                            Thread t = new Thread(r, "parquet-writer");
                            t.setDaemon(true);
                            return t;
                        });
        long gcStart = gcMillis();
        long start = System.nanoTime();
        try {
            for (int i = 0; i < writers; i++) {
                var queue = new ArrayBlockingQueue<List<Object[]>>(2);
                queues.add(queue);
                Path output = directory.resolve(String.format("%02d.parquet", i));
                results.add(
                        pool.submit(
                                () -> {
                                    try {
                                        ready.countDown();
                                        startGate.await();
                                        long ns = 0, rows = 0;
                                        long tick = System.nanoTime();
                                        try (var ctx = HardwoodContext.create(0)) {
                                            ParquetWriter<Group> mr =
                                                    engine.equals("parquet-mr")
                                                            ? Main.mr(output, schema)
                                                            : null;
                                            ParquetFileWriter hw =
                                                    engine.equals("hardwood")
                                                            ? ParquetFileWriter.create(
                                                                    OutputFile.of(output),
                                                                    hwSchema,
                                                                    Main.hardwoodConfig(
                                                                            Main.GROUP_ROWS),
                                                                    ctx)
                                                            : null;
                                            ns += System.nanoTime() - tick;
                                            try {
                                                while (true) {
                                                    var batch = queue.poll(120, TimeUnit.SECONDS);
                                                    if (batch == null)
                                                        throw new TimeoutException("Input stalled");
                                                    if (batch == END) break;
                                                    tick = System.nanoTime();
                                                    if (hw != null) {
                                                        var writer = hw.rowWriter();
                                                        for (Object[] row : batch)
                                                            writer.writeRow(
                                                                    b -> Main.fill(b, row, schema));
                                                    } else {
                                                        for (Object[] row : batch)
                                                            mr.write(Main.group(row, schema));
                                                    }
                                                    ns += System.nanoTime() - tick;
                                                    rows += batch.size();
                                                }
                                            } finally {
                                                tick = System.nanoTime();
                                                if (hw != null) hw.close();
                                                if (mr != null) mr.close();
                                                ns += System.nanoTime() - tick;
                                            }
                                        }
                                        Map<String, Object> result = new LinkedHashMap<>();
                                        result.put("output", output.getFileName().toString());
                                        result.put("rows", rows);
                                        result.put("writerSeconds", ns / 1e9);
                                        return result;
                                    } catch (Throwable e) {
                                        failure.compareAndSet(null, e);
                                        throw e;
                                    }
                                }));
            }
            if (!ready.await(60, TimeUnit.SECONDS))
                throw new TimeoutException("Writers failed to start");
            startGate.countDown();
            try (var source = Main.reader(input)) {
                while (true) {
                    List<Object[]> batch = new ArrayList<>(Main.BATCH);
                    for (int i = 0; i < Main.BATCH; i++) {
                        Group group = source.read();
                        if (group == null) break;
                        batch.add(Main.decode(group, schema));
                    }
                    var next = batch.isEmpty() ? END : batch;
                    for (var queue : queues) {
                        while (!queue.offer(next, 1, TimeUnit.SECONDS)) {
                            if (failure.get() != null)
                                throw new IllegalStateException("Writer failed", failure.get());
                        }
                    }
                    if (next == END) break;
                }
            }
            List<Map<String, Object>> files = new ArrayList<>();
            for (var future : results) files.add(future.get(120, TimeUnit.SECONDS));
            double seconds = (System.nanoTime() - start) / 1e9;
            long gc = gcMillis() - gcStart;
            long totalBytes = 0;
            for (var file : files) {
                Path output = directory.resolve((String) file.get("output"));
                long bytes = Files.size(output);
                totalBytes += bytes;
                file.put("outputBytes", bytes);
                try (var footer =
                        org.apache.parquet.hadoop.ParquetFileReader.open(
                                org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
                                        Main.hp(output), Main.conf()))) {
                    var metadata = footer.getFooter();
                    if (!schema.equals(metadata.getFileMetaData().getSchema()))
                        throw new IllegalStateException("Schema mismatch");
                    long count =
                            metadata.getBlocks().stream().mapToLong(b -> b.getRowCount()).sum();
                    if (count != ((Number) file.get("rows")).longValue())
                        throw new IllegalStateException("Footer row count mismatch");
                    file.put("rowGroups", metadata.getBlocks().size());
                    file.put(
                            "rowGroupRows",
                            metadata.getBlocks().stream().map(b -> b.getRowCount()).toList());
                }
            }
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("engine", engine);
            result.put("writers", writers);
            result.put("pipelineSeconds", seconds);
            result.put("outputBytes", totalBytes);
            result.put("aggregateOutputMiBPerSecond", totalBytes / 1048576.0 / seconds);
            result.put("gcMillis", gc);
            result.put("files", files);
            if (Files.exists(Path.of("/proc/self/status")))
                result.put(
                        "processMemory",
                        Files.readAllLines(Path.of("/proc/self/status")).stream()
                                .filter(l -> l.startsWith("VmHWM:") || l.startsWith("VmSwap:"))
                                .toList());
            return result;
        } finally {
            startGate.countDown();
            pool.shutdownNow();
        }
    }

    public static void main(String[] args) throws Exception {
        String action = args[0];
        if (action.equals("write")) {
            var result =
                    write(Path.of(args[1]), Path.of(args[2]), args[3], Integer.parseInt(args[4]));
            Main.JSON
                    .writerWithDefaultPrettyPrinter()
                    .writeValue(Path.of(args[5]).toFile(), result);
        } else if (action.equals("validate")) {
            Path directory = Path.of(args[1]);
            String expected = args[2];
            var pool = Executors.newFixedThreadPool(Integer.parseInt(args[3]));
            try {
                var results = new ArrayList<Future<Map<String, String>>>();
                try (var paths = Files.list(directory)) {
                    for (Path file :
                            paths.filter(p -> p.toString().endsWith(".parquet"))
                                    .sorted()
                                    .toList()) {
                        results.add(
                                pool.submit(
                                        () -> {
                                            var schema = Main.inputSchema(file);
                                            String mr = Main.digest(file, schema, false);
                                            String hw = Main.digest(file, schema, true);
                                            if (!expected.equals(mr) || !expected.equals(hw))
                                                throw new IllegalStateException(
                                                        "Content mismatch: " + file);
                                            return Map.of(
                                                    "file",
                                                    file.getFileName().toString(),
                                                    "parquet-mr",
                                                    mr,
                                                    "hardwood",
                                                    hw);
                                        }));
                    }
                }
                if (results.isEmpty()) throw new IllegalArgumentException("No files to validate");
                var validated = new ArrayList<Map<String, String>>();
                for (var result : results) validated.add(result.get());
                Main.JSON
                        .writerWithDefaultPrettyPrinter()
                        .writeValue(Path.of(args[4]).toFile(), validated);
            } finally {
                pool.shutdownNow();
            }
        } else throw new IllegalArgumentException("Unknown action: " + action);
    }
}

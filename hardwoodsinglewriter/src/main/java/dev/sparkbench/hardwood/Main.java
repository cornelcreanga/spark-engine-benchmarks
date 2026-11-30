package dev.sparkbench.hardwood;

import com.fasterxml.jackson.databind.ObjectMapper;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.*;
import dev.sparkbench.core.Config;
import dev.sparkbench.dataset.CalibratedEvents;
import dev.sparkbench.dataset.EventTable;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.*;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.*;

import java.io.*;
import java.nio.file.*;
import java.security.*;
import java.util.*;
import java.util.stream.LongStream;

/** Standalone, local, bounded-memory Parquet writer comparison. No Spark session or cluster. */
public final class Main {
    static final ObjectMapper JSON = new ObjectMapper();
    static final long MR_GROUP_BYTES = 128L << 20;
    static final long HARDWOOD_GROUP_BYTES = 512L << 20;
    static final int GROUP_ROWS = 10_000_000;
    static final int PAGE_BYTES = 1 << 20;
    static final int BATCH = 256;

    static Configuration conf() {
        Configuration c = new Configuration(false);
        c.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        c.setInt("parquet.compression.codec.zstd.level", 3);
        c.setInt("parquet.compression.codec.zstd.workers", 0);
        return c;
    }

    static org.apache.hadoop.fs.Path hp(Path p) {
        return new org.apache.hadoop.fs.Path(p.toUri());
    }

    static ParquetWriter<Group> mr(Path p, MessageType schema) throws IOException {
        return mr(p, schema, GROUP_ROWS);
    }

    static ParquetWriter<Group> mr(Path p, MessageType schema, int rowLimit) throws IOException {
        return ExampleParquetWriter.builder(hp(p))
                .withConf(conf())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.ZSTD)
                .withDictionaryEncoding(false)
                .withRowGroupSize(MR_GROUP_BYTES)
                .withRowGroupRowCountLimit(rowLimit)
                .withPageSize(PAGE_BYTES)
                .withPageRowCountLimit(20000)
                .withWriterVersion(
                        org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_1_0)
                .build();
    }

    static ParquetReader<Group> reader(Path p) throws IOException {
        return ParquetReader.builder(new GroupReadSupport(), hp(p)).withConf(conf()).build();
    }

    static MessageType schema(StructType spark) {
        StringBuilder s = new StringBuilder("message ocsf {\n");
        for (StructField f : spark.fields()) {
            String t = f.dataType().typeName();
            s.append(f.nullable() ? "optional " : "required ");
            switch (t) {
                case "string" -> s.append("binary ").append(f.name()).append(" (STRING);");
                case "long" -> s.append("int64 ").append(f.name()).append(';');
                case "integer" -> s.append("int32 ").append(f.name()).append(';');
                case "double" -> s.append("double ").append(f.name()).append(';');
                case "boolean" -> s.append("boolean ").append(f.name()).append(';');
                case "timestamp" ->
                        s.append("int64 ").append(f.name()).append(" (TIMESTAMP(MICROS,true));");
                case "map" ->
                        s.append("group ")
                                .append(f.name())
                                .append(
                                        " (MAP) { repeated group key_value { required binary key"
                                                + " (STRING); optional binary value (STRING); } }");
                default -> throw new IllegalArgumentException("Unsupported OCSF type " + t);
            }
            s.append('\n');
        }
        return MessageTypeParser.parseMessageType(s.append('}').toString());
    }

    static Group group(Object[] row, MessageType schema) {
        Group g = new SimpleGroupFactory(schema).newGroup();
        for (int i = 0; i < row.length; i++) {
            Object v = row[i];
            if (v == null) continue;
            Type t = schema.getType(i);
            if (!t.isPrimitive()) {
                Group map = g.addGroup(i);
                ((Map<String, String>) v)
                        .forEach(
                                (k, value) -> {
                                    Group e = map.addGroup("key_value").append("key", k);
                                    if (value != null) e.append("value", value);
                                });
            } else
                switch (t.asPrimitiveType().getPrimitiveTypeName()) {
                    case BINARY -> g.add(i, (String) v);
                    case INT64 -> g.add(i, ((Number) v).longValue());
                    case INT32 -> g.add(i, ((Number) v).intValue());
                    case DOUBLE -> g.add(i, ((Number) v).doubleValue());
                    case BOOLEAN -> g.add(i, (Boolean) v);
                    default -> throw new IllegalArgumentException(t.toString());
                }
        }
        return g;
    }

    static Object[] decode(Group g, MessageType schema) {
        Object[] row = new Object[schema.getFieldCount()];
        for (int i = 0; i < row.length; i++) {
            if (g.getFieldRepetitionCount(i) == 0) continue;
            Type t = schema.getType(i);
            if (!t.isPrimitive()) {
                TreeMap<String, String> map = new TreeMap<>();
                Group m = g.getGroup(i, 0);
                for (int j = 0; j < m.getFieldRepetitionCount(0); j++) {
                    Group e = m.getGroup(0, j);
                    map.put(
                            e.getString(0, 0),
                            e.getFieldRepetitionCount(1) == 0 ? null : e.getString(1, 0));
                }
                row[i] = map;
            } else
                row[i] =
                        switch (t.asPrimitiveType().getPrimitiveTypeName()) {
                            case BINARY -> g.getString(i, 0);
                            case INT64 -> g.getLong(i, 0);
                            case INT32 -> g.getInteger(i, 0);
                            case DOUBLE -> g.getDouble(i, 0);
                            case BOOLEAN -> g.getBoolean(i, 0);
                            default -> throw new IllegalArgumentException(t.toString());
                        };
        }
        return row;
    }

    static void fill(StructBuilder b, Object[] row, MessageType schema) {
        for (int i = 0; i < row.length; i++) {
            Object v = row[i];
            if (v == null) continue;
            Type t = schema.getType(i);
            String name = t.getName();
            if (!t.isPrimitive())
                b.setMap(
                        name,
                        m ->
                                ((Map<String, String>) v)
                                        .forEach(
                                                (k, value) ->
                                                        m.addEntry(
                                                                e -> {
                                                                    e.setString("key", k);
                                                                    if (value != null)
                                                                        e.setString("value", value);
                                                                })));
            else
                switch (t.asPrimitiveType().getPrimitiveTypeName()) {
                    case BINARY -> b.setString(name, (String) v);
                    case INT64 -> b.setLong(name, ((Number) v).longValue());
                    case INT32 -> b.setInt(name, ((Number) v).intValue());
                    case DOUBLE -> b.setDouble(name, ((Number) v).doubleValue());
                    case BOOLEAN -> b.setBoolean(name, (Boolean) v);
                    default -> throw new IllegalArgumentException(t.toString());
                }
        }
    }

    static void generate(Path path, Config config, long rows, MessageType schema) throws Exception {
        Iterator<Row> input =
                new CalibratedEvents(config)
                        .call(LongStream.range(0, Long.MAX_VALUE).boxed().iterator());
        try (var writer = mr(path, schema)) {
            for (long n = 0; n < rows; n++) {
                Row r = input.next();
                Object[] values = new Object[schema.getFieldCount()];
                for (int i = 0; i < values.length; i++)
                    if (!r.isNullAt(i)) {
                        Object v = r.get(i);
                        if (v instanceof java.sql.Timestamp ts)
                            v =
                                    ts.toInstant().getEpochSecond() * 1_000_000
                                            + ts.toInstant().getNano() / 1000;
                        else if (schema.getType(i).getName().equals("attributes"))
                            v = new TreeMap<>(r.<String, String>getJavaMap(i));
                        values[i] = v;
                    }
                writer.write(group(values, schema));
            }
        }
    }

    static MessageType inputSchema(Path input) throws IOException {
        try (var r =
                org.apache.parquet.hadoop.ParquetFileReader.open(
                        org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
                                hp(input), conf()))) {
            return r.getFooter().getFileMetaData().getSchema();
        }
    }

    static String digest(Path input, MessageType schema, boolean hardwood) throws Exception {
        MessageDigest hash = MessageDigest.getInstance("SHA-256");
        long count = 0;
        if (hardwood) {
            try (var ctx = HardwoodContext.create(0);
                    var file =
                            dev.hardwood.reader.ParquetFileReader.open(InputFile.of(input), ctx);
                    var rows = file.rowReader()) {
                while (rows.hasNext()) {
                    rows.next();
                    Object[] values = new Object[schema.getFieldCount()];
                    for (int i = 0; i < values.length; i++)
                        if (!rows.isNull(i)) {
                            if (!schema.getType(i).isPrimitive()) {
                                TreeMap<String, String> m = new TreeMap<>();
                                for (var e : rows.getMap(i).getEntries())
                                    m.put(
                                            e.getStringKey(),
                                            e.getValue() == null ? null : e.getStringValue());
                                values[i] = m;
                            } else
                                values[i] =
                                        switch (schema.getType(i)
                                                .asPrimitiveType()
                                                .getPrimitiveTypeName()) {
                                            case BINARY -> rows.getString(i);
                                            case INT64 -> rows.getLong(i);
                                            case INT32 -> rows.getInt(i);
                                            case BOOLEAN -> rows.getBoolean(i);
                                            case DOUBLE -> rows.getDouble(i);
                                            default -> throw new IllegalArgumentException();
                                        };
                        }
                    hash.update(JSON.writeValueAsBytes(values));
                    hash.update((byte) '\n');
                    count++;
                }
            }
        } else
            try (var r = reader(input)) {
                Group g;
                while ((g = r.read()) != null) {
                    hash.update(JSON.writeValueAsBytes(decode(g, schema)));
                    hash.update((byte) '\n');
                    count++;
                }
            }
        return count + ":" + HexFormat.of().formatHex(hash.digest());
    }

    static WriterConfig hardwoodConfig(int rowLimit) {
        return WriterConfig.builder()
                .compression(Compression.zstd().level(3))
                .encoding(ColumnEncoding.PLAIN)
                .pageTargetBytes(PAGE_BYTES)
                .pageTargetRows(20000)
                .rowGroupBufferTargetBytes(HARDWOOD_GROUP_BYTES)
                .rowGroupTargetRows(rowLimit)
                .build();
    }

    static Map<String, Object> write(Path input, Path output, String engine) throws Exception {
        MessageType schema = inputSchema(input);
        FileSchema hwSchema;
        try (var ctx = HardwoodContext.create(0);
                var file = dev.hardwood.reader.ParquetFileReader.open(InputFile.of(input), ctx)) {
            hwSchema = file.getFileSchema();
        }
        WriterConfig config = hardwoodConfig(GROUP_ROWS);
        long totalStart = System.nanoTime(), writerNs = 0, rows = 0;
        long start = System.nanoTime();
        try (var ctx = HardwoodContext.create(0)) {
            ParquetWriter<Group> mr = engine.equals("parquet-mr") ? mr(output, schema) : null;
            ParquetFileWriter hw =
                    engine.equals("hardwood")
                            ? ParquetFileWriter.create(OutputFile.of(output), hwSchema, config, ctx)
                            : null;
            writerNs += System.nanoTime() - start;
            try (var source = reader(input)) {
                while (true) {
                    List<Object[]> batch = new ArrayList<>(BATCH);
                    for (int i = 0; i < BATCH; i++) {
                        Group g = source.read();
                        if (g == null) break;
                        batch.add(decode(g, schema));
                    }
                    if (batch.isEmpty()) break;
                    start = System.nanoTime();
                    if (hw != null) {
                        RowWriter w = hw.rowWriter();
                        for (Object[] row : batch) w.writeRow(b -> fill(b, row, schema));
                    } else for (Object[] row : batch) mr.write(group(row, schema));
                    writerNs += System.nanoTime() - start;
                    rows += batch.size();
                }
            } finally {
                start = System.nanoTime();
                if (hw != null) hw.close();
                if (mr != null) mr.close();
                writerNs += System.nanoTime() - start;
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("engine", engine);
        result.put("rows", rows);
        result.put("writerSeconds", writerNs / 1e9);
        result.put("pipelineSeconds", (System.nanoTime() - totalStart) / 1e9);
        result.put("outputBytes", Files.size(output));
        try (var footer =
                org.apache.parquet.hadoop.ParquetFileReader.open(
                        org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
                                hp(output), conf()))) {
            if (!schema.equals(footer.getFooter().getFileMetaData().getSchema()))
                throw new IllegalStateException("Output schema changed");
            long footerRows =
                    footer.getFooter().getBlocks().stream().mapToLong(b -> b.getRowCount()).sum();
            if (footerRows != rows) throw new IllegalStateException("Footer row count mismatch");
            result.put("rowGroups", footer.getFooter().getBlocks().size());
            result.put(
                    "rowGroupRows",
                    footer.getFooter().getBlocks().stream().map(b -> b.getRowCount()).toList());
            result.put("createdBy", footer.getFooter().getFileMetaData().getCreatedBy());
            result.put(
                    "codecs",
                    footer.getFooter().getBlocks().stream()
                            .flatMap(b -> b.getColumns().stream())
                            .map(col -> col.getCodec().name())
                            .distinct()
                            .toList());
        }
        return result;
    }

    public static void main(String[] args) throws Exception {
        String action = args[0];
        Path file = Path.of(args[1]);
        if (action.equals("generate")) {
            long target = Long.parseLong(args[2]);
            Config c =
                    Config.load(Path.of("config/workloads/ocsf-10g-select.properties"))
                            .with("dataset.targetBytes", Long.toString(target));
            MessageType schema = schema(EventTable.schema(c));
            if (Files.exists(file) || Files.exists(Path.of(file + ".json")))
                throw new IllegalStateException("Input already exists; never overwrite");
            Files.createDirectories(file.toAbsolutePath().getParent());
            List<Path> trials = new ArrayList<>();
            long rows = 2048;
            for (int attempt = 0; attempt < 5; attempt++) {
                Path trial = file.resolveSibling(file.getFileName() + ".calibration-" + attempt);
                if (Files.exists(trial))
                    throw new IllegalStateException(
                            "Calibration artifact already exists: " + trial);
                trials.add(trial);
                generate(trial, c, rows, schema);
                long bytes = Files.size(trial);
                System.out.println("CALIBRATION rows=" + rows + " bytes=" + bytes);
                if (Math.abs(bytes / (double) target - 1) <= .05) {
                    Files.move(trial, file);
                    c.store(Path.of(file + ".properties"));
                    JSON.writeValue(
                            Path.of(file + ".json").toFile(),
                            Map.of(
                                    "rows",
                                    rows,
                                    "bytes",
                                    bytes,
                                    "targetBytes",
                                    target,
                                    "config",
                                    c.get(Config.CALIBRATION_JSON),
                                    "schema",
                                    schema.toString()));
                    for (Path calibration : trials) {
                        Files.deleteIfExists(calibration);
                        Files.deleteIfExists(
                                calibration.resolveSibling(
                                        "." + calibration.getFileName() + ".crc"));
                    }
                    return;
                }
                rows = Math.max(1, Math.round(rows * (double) target / bytes));
            }
            throw new IllegalStateException("Size calibration did not converge");
        }
        MessageType schema = inputSchema(file);
        if (action.equals("digest"))
            System.out.println("DIGEST " + digest(file, schema, args[2].equals("hardwood")));
        else if (action.equals("write"))
            System.out.println(
                    "RESULT " + JSON.writeValueAsString(write(file, Path.of(args[2]), args[3])));
        else throw new IllegalArgumentException("Unknown action " + action);
    }
}

package dev.sparkbench.hardwood;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.writer.ParquetFileWriter;

import org.apache.parquet.schema.MessageTypeParser;

import java.nio.file.Files;
import java.util.*;

/** Exercise real row-count boundaries with tiny groups, without a benchmark run. */
public final class WriterSettingsSelfTest {
    public static void main(String[] args) throws Exception {
        if (Main.MR_GROUP_BYTES != (128L << 20)
                || Main.hardwoodConfig(Main.GROUP_ROWS).rowGroupBufferTargetBytes() != (512L << 20)
                || Main.GROUP_ROWS != 10_000_000
                || Main.hardwoodConfig(Main.GROUP_ROWS).rowGroupTargetRows() != 10_000_000
                || Main.conf().getInt("parquet.compression.codec.zstd.level", -1) != 3)
            throw new AssertionError("Writer configuration");
        var dir = Files.createTempDirectory("writer-settings-");
        var schema =
                MessageTypeParser.parseMessageType(
                        "message ocsf { required binary id (STRING); optional group attributes"
                            + " (MAP) { repeated group key_value { required binary key (STRING);"
                            + " optional binary value (STRING); } } }");
        var input = dir.resolve("mr.parquet");
        var output = dir.resolve("hardwood.parquet");
        try {
            try (var writer = Main.mr(input, schema, 2)) {
                for (int i = 0; i < 5; i++) {
                    Map<String, String> map = new TreeMap<>();
                    if (i > 1) map.put("process.cmd_line", i == 2 ? null : "é\nquoted 'text'");
                    writer.write(Main.group(new Object[] {"id-" + i, i == 0 ? null : map}, schema));
                }
            }
            try (var ctx = HardwoodContext.create(0);
                    var reader =
                            dev.hardwood.reader.ParquetFileReader.open(InputFile.of(input), ctx);
                    var writer =
                            ParquetFileWriter.create(
                                    OutputFile.of(output),
                                    reader.getFileSchema(),
                                    Main.hardwoodConfig(2),
                                    ctx);
                    var source = Main.reader(input)) {
                org.apache.parquet.example.data.Group g;
                while ((g = source.read()) != null) {
                    var row = Main.decode(g, schema);
                    writer.rowWriter().writeRow(b -> Main.fill(b, row, schema));
                }
            }
            String expected = Main.digest(input, schema, false);
            for (var file : List.of(input, output)) {
                if (!Main.inputSchema(file).equals(schema)) throw new AssertionError("Schema");
                if (!Main.digest(file, schema, false).equals(expected)
                        || !Main.digest(file, schema, true).equals(expected))
                    throw new AssertionError("Contents");
                try (var reader =
                        org.apache.parquet.hadoop.ParquetFileReader.open(
                                org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
                                        Main.hp(file), Main.conf()))) {
                    var counts =
                            reader.getFooter().getBlocks().stream()
                                    .map(b -> b.getRowCount())
                                    .toList();
                    if (!counts.equals(List.of(2L, 2L, 1L)))
                        throw new AssertionError("Row limit: " + counts);
                    if (reader.getFooter().getBlocks().stream()
                            .flatMap(b -> b.getColumns().stream())
                            .anyMatch(c -> !c.getCodec().name().equals("ZSTD")))
                        throw new AssertionError("Compression");
                }
            }
        } finally {
            try (var paths = Files.walk(dir)) {
                for (var path : paths.sorted(Comparator.reverseOrder()).toList())
                    Files.delete(path);
            }
        }
        System.out.println(
                "Writer row limits and cross-reader null/empty/Unicode MAP checks passed");
    }
}

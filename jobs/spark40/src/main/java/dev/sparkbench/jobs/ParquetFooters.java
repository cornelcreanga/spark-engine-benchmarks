package dev.sparkbench.jobs;

import dev.sparkbench.core.Json;

import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.spark.sql.SparkSession;

import java.util.*;

/** Bulk footer inspection avoids a Python/JVM round trip for every physical column. */
public final class ParquetFooters {
    public static String inspect(SparkSession spark, String file, String kind) throws Exception {
        var footer =
                ParquetFileReader.readFooter(
                        spark.sparkContext().hadoopConfiguration(), new Path(file));
        var schema = footer.getFileMetaData().getSchema();
        var attributes = schema.getType("attributes").asGroupType();
        List<String> keys = new ArrayList<>();
        if (attributes.containsField("typed_value")) {
            var typed = attributes.getType("typed_value");
            if (!typed.isPrimitive())
                for (var field : typed.asGroupType().getFields()) {
                    if (!field.isPrimitive() && field.asGroupType().containsField("typed_value"))
                        keys.add(field.getName());
                }
        }
        Map<String, Long> sizes = new TreeMap<>();
        for (String name :
                List.of(
                        "metadata",
                        "residual",
                        "typed",
                        "mapKeys",
                        "mapValues",
                        "otherColumns",
                        "rowLineage")) sizes.put(name, 0L);
        for (var block : footer.getBlocks())
            for (var column : block.getColumns()) {
                String[] path = column.getPath().toArray();
                String group;
                if (!path[0].equals("attributes"))
                    group = path[0].startsWith("_") ? "rowLineage" : "otherColumns";
                else if (kind.equals("map"))
                    group = path[path.length - 1].equals("key") ? "mapKeys" : "mapValues";
                else
                    group =
                            switch (path[1]) {
                                case "metadata" -> "metadata";
                                case "value" -> "residual";
                                case "typed_value" -> "typed";
                                default ->
                                        throw new IllegalStateException(
                                                "Unexpected attribute column");
                            };
                sizes.merge(group, column.getTotalSize(), Long::sum);
            }
        return Json.encode(
                Map.of(
                        "typedKeys",
                        keys,
                        "compressedBytes",
                        sizes,
                        "physicalColumns",
                        schema.getColumns().size(),
                        "schema",
                        schema.toString()));
    }
}

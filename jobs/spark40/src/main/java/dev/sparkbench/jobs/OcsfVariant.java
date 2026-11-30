package dev.sparkbench.jobs;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import dev.sparkbench.core.Json;
import dev.sparkbench.dataset.OcsfCatalog;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.api.java.UDF2;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.types.variant.Variant;
import org.apache.spark.types.variant.VariantBuilder;
import org.apache.spark.unsafe.types.VariantVal;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

/** Schema-driven conversion of the original flattened OCSF map; Spark 4 only. */
public final class OcsfVariant {
    public static final String VERSION = "ocsf-native-v1";
    private static final ObjectMapper JSON =
            new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private static final Map<String, OcsfCatalog.EventClass> CLASSES = new HashMap<>();

    static {
        for (var cls : OcsfCatalog.INSTANCE.classes) CLASSES.put(cls.name, cls);
    }

    public static void register(SparkSession spark) {
        spark.udf()
                .register(
                        "ocsf_typed_attributes",
                        (UDF2<String, scala.collection.Map<String, String>, VariantVal>)
                                OcsfVariant::convert,
                        DataType.fromDDL("VARIANT"));
        spark.udf()
                .register(
                        "ocsf_typed_record",
                        (UDF2<String, scala.collection.Map<String, String>, Row>)
                                (event, attributes) -> {
                                    Map<String, Object> values = typed(event, attributes);
                                    return RowFactory.create(toVariant(values), digest(values));
                                },
                        DataType.fromDDL("STRUCT<value:VARIANT,digest:STRING>"));
        spark.udf()
                .register(
                        "ocsf_typed_map_digest",
                        (UDF2<String, scala.collection.Map<String, String>, String>)
                                (event, attributes) -> digest(typed(event, attributes)),
                        DataTypes.StringType);
        spark.udf()
                .register(
                        "ocsf_variant_digest",
                        (UDF1<String, String>)
                                value ->
                                        value == null
                                                ? null
                                                : digest(JSON.readValue(value, Object.class)),
                        DataTypes.StringType);
    }

    public static String scalarTypesJson(String event) {
        Map<String, String> types = new TreeMap<>();
        for (var field : cls(event).fields) {
            if (field.array
                    || field.logicalType.equals("object_t")
                    || field.logicalType.equals("json_t")) continue;
            types.put(
                    field.path,
                    switch (field.sparkType) {
                        case "long" -> "bigint";
                        case "double" -> "double";
                        case "boolean" -> "boolean";
                        default -> "string";
                    });
        }
        return Json.encode(types);
    }

    private static OcsfCatalog.EventClass cls(String name) {
        var cls = CLASSES.get(name);
        if (cls == null) throw new IllegalArgumentException("Unknown OCSF event class: " + name);
        return cls;
    }

    private static Map<String, Object> typed(
            String event, scala.collection.Map<String, String> attributes) throws Exception {
        if (attributes == null) throw new IllegalArgumentException("Null attributes map");
        var definitions = cls(event).byPath;
        Map<String, Object> result = new TreeMap<>();
        for (var entry : scala.collection.JavaConverters.mapAsJavaMap(attributes).entrySet()) {
            var field = definitions.get(entry.getKey());
            if (field == null)
                throw new IllegalArgumentException(
                        "Unknown OCSF field: " + event + ":" + entry.getKey());
            String value = entry.getValue();
            if (value == null)
                throw new IllegalArgumentException("Null source value: " + entry.getKey());
            Object parsed =
                    field.array
                                    || field.logicalType.equals("object_t")
                                    || field.logicalType.equals("json_t")
                            ? JSON.readValue(value, Object.class)
                            : value;
            result.put(entry.getKey(), coerce(field, parsed, true));
        }
        return result;
    }

    private static Object coerce(OcsfCatalog.Field field, Object value, boolean allowArray) {
        if (value == null) return null;
        if (allowArray && field.array) {
            if (!(value instanceof List<?> list)) throw bad(field, value);
            List<Object> result = new ArrayList<>(list.size());
            for (Object item : list) result.add(coerce(field, item, false));
            return result;
        }
        if (field.logicalType.equals("object_t")) {
            if (!(value instanceof Map<?, ?> map)) throw bad(field, value);
            var definitions = OcsfCatalog.INSTANCE.objectFields.get(field.objectType);
            if (definitions == null)
                throw new IllegalArgumentException("Unknown OCSF object: " + field.objectType);
            Map<String, Object> result = new TreeMap<>();
            for (var entry : map.entrySet()) {
                String name = entry.getKey().toString();
                var child = definitions.get(name);
                if (child == null)
                    throw new IllegalArgumentException(
                            "Unknown field in OCSF object: " + field.objectType + ":" + name);
                result.put(name, coerce(child, entry.getValue(), true));
            }
            return result;
        }
        if (field.logicalType.equals("json_t")) return value;
        return switch (field.sparkType) {
            case "long" -> {
                try {
                    yield new BigDecimal(value.toString()).longValueExact();
                } catch (ArithmeticException | NumberFormatException invalid) {
                    throw bad(field, value);
                }
            }
            case "double" -> {
                double number = Double.parseDouble(value.toString());
                if (!Double.isFinite(number)) throw bad(field, value);
                yield number;
            }
            case "boolean" -> {
                if (!value.toString().equals("true") && !value.toString().equals("false"))
                    throw bad(field, value);
                yield Boolean.parseBoolean(value.toString());
            }
            default -> {
                if (!(value instanceof String)) throw bad(field, value);
                yield value;
            }
        };
    }

    private static IllegalArgumentException bad(OcsfCatalog.Field field, Object value) {
        return new IllegalArgumentException(
                "Invalid value for OCSF field "
                        + field.path
                        + " ("
                        + field.logicalType
                        + "): "
                        + value);
    }

    public static VariantVal convert(String event, scala.collection.Map<String, String> attributes)
            throws Exception {
        return toVariant(typed(event, attributes));
    }

    private static VariantVal toVariant(Object values) {
        VariantBuilder builder = new VariantBuilder(false);
        append(builder, values);
        Variant value = builder.result();
        return new VariantVal(value.getValue(), value.getMetadata());
    }

    private static void append(VariantBuilder builder, Object value) {
        if (value == null) builder.appendNull();
        else if (value instanceof Map<?, ?> map) {
            int start = builder.getWritePos();
            ArrayList<VariantBuilder.FieldEntry> fields = new ArrayList<>();
            for (var entry : map.entrySet()) {
                String key = entry.getKey().toString();
                fields.add(
                        new VariantBuilder.FieldEntry(
                                key, builder.addKey(key), builder.getWritePos() - start));
                append(builder, entry.getValue());
            }
            builder.finishWritingObject(start, fields);
        } else if (value instanceof List<?> list) {
            int start = builder.getWritePos();
            ArrayList<Integer> offsets = new ArrayList<>();
            for (Object item : list) {
                offsets.add(builder.getWritePos() - start);
                append(builder, item);
            }
            builder.finishWritingArray(start, offsets);
        } else if (value instanceof Boolean bool) builder.appendBoolean(bool);
        else if (value instanceof Double || value instanceof Float)
            builder.appendDouble(((Number) value).doubleValue());
        else if (value instanceof BigDecimal decimal) {
            if (decimal.precision() > 38 || decimal.scale() < 0 || decimal.scale() > 38) {
                throw new IllegalArgumentException(
                        "JSON decimal outside exact Variant decimal range");
            }
            builder.appendDecimal(decimal);
        } else if (value instanceof BigInteger integer) {
            BigDecimal decimal = new BigDecimal(integer);
            if (decimal.precision() > 38)
                throw new IllegalArgumentException(
                        "JSON integer outside exact Variant decimal range");
            builder.appendDecimal(decimal);
        } else if (value instanceof Number number) builder.appendLong(number.longValue());
        else if (value instanceof String text) builder.appendString(text);
        else
            throw new IllegalArgumentException(
                    "Unsupported native Variant value: " + value.getClass());
    }

    // A semantic digest preserves arrays and scalar categories, sorting only object keys.
    // JSON numeric widening (1 vs 1.0) is allowed; strings and numbers remain distinct.
    private static String digest(Object value) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        hash(digest, value);
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void token(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        int n = bytes.length;
        digest.update((byte) (n >>> 24));
        digest.update((byte) (n >>> 16));
        digest.update((byte) (n >>> 8));
        digest.update((byte) n);
        digest.update(bytes);
    }

    private static void hash(MessageDigest digest, Object value) {
        if (value == null) digest.update((byte) 0);
        else if (value instanceof Map<?, ?> map) {
            digest.update((byte) 1);
            Map<String, Object> sorted = new TreeMap<>();
            map.forEach((k, v) -> sorted.put(k.toString(), v));
            token(digest, Integer.toString(sorted.size()));
            sorted.forEach(
                    (k, v) -> {
                        token(digest, k);
                        hash(digest, v);
                    });
        } else if (value instanceof List<?> list) {
            digest.update((byte) 2);
            token(digest, Integer.toString(list.size()));
            list.forEach(item -> hash(digest, item));
        } else if (value instanceof Boolean bool) {
            digest.update((byte) (bool ? 3 : 4));
        } else if (value instanceof Number number) {
            digest.update((byte) 5);
            token(digest, new BigDecimal(number.toString()).stripTrailingZeros().toString());
        } else {
            digest.update((byte) 6);
            token(digest, value.toString());
        }
    }
}

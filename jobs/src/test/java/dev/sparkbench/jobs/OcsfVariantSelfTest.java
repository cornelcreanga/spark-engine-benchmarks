package dev.sparkbench.jobs;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/** Verify native categories, nested values and the exact comparison used for the real input. */
public final class OcsfVariantSelfTest {
    public static void main(String[] args) throws Exception {
        try (SparkSession spark =
                SparkSession.builder()
                        .master("local[2]")
                        .appName("typed-variant-test")
                        .config("spark.ui.enabled", "false")
                        .getOrCreate()) {
            OcsfVariant.register(spark);
            spark.sql(
                    "CREATE OR REPLACE TEMP VIEW typed_fixture AS SELECT 'file_activity' AS"
                        + " eventtype, "
                        + "map('access_mask','42','device.location.lat','12.5','device.is_managed','true',"
                        + "'device.vpc_uid','00123','metadata.profiles','[\"host\",\"security\"]',"
                        + "'metadata.extensions','[{\"name\":\"linux\",\"uid\":\"001\",\"uid_numeric\":1,\"version\":\"1.9.0\"}]','raw_data','{\"looks\":\"json\"}')"
                        + " AS attributes");
            spark.sql(
                    "CREATE OR REPLACE TEMP VIEW variant_fixture AS SELECT eventtype,"
                            + " ocsf_typed_attributes(eventtype,attributes) AS attributes FROM"
                            + " typed_fixture");
            String[][] expectations = {
                {"access_mask", "BIGINT"},
                {"device.location.lat", "DOUBLE"},
                {"device.is_managed", "BOOLEAN"},
                {"device.vpc_uid", "STRING"},
                {"raw_data", "STRING"}
            };
            for (String[] item : expectations) {
                Row row =
                        spark.sql(
                                        "SELECT schema_of_variant(variant_get(attributes, \"$['"
                                                + item[0]
                                                + "']\", 'variant')) FROM variant_fixture")
                                .first();
                if (!item[1].equals(row.getString(0)))
                    throw new AssertionError(item[0] + ": " + row);
            }
            Row nested =
                    spark.sql(
                                    "SELECT schema_of_variant(variant_get(attributes,"
                                            + " \"$['metadata.profiles']\", 'variant')),"
                                            + " variant_get(attributes,"
                                            + " \"$['metadata.extensions'][0].uid\", 'string'),"
                                            + " schema_of_variant(variant_get(attributes,"
                                            + " \"$['metadata.extensions'][0].uid_numeric\","
                                            + " 'variant')) FROM variant_fixture")
                            .first();
            if (!nested.getString(0).equals("ARRAY<STRING>")
                    || !nested.getString(1).equals("001")
                    || !nested.getString(2).equals("BIGINT")) throw new AssertionError(nested);
            Row packed =
                    spark.sql(
                                    "SELECT ocsf_typed_record(eventtype,attributes).digest,"
                                        + " ocsf_typed_map_digest(eventtype,attributes) FROM"
                                        + " typed_fixture")
                            .first();
            if (!packed.getString(0).equals(packed.getString(1)))
                throw new AssertionError("Packed observation digest differs");
            String expected =
                    spark.sql(
                                    "SELECT ocsf_typed_map_digest(eventtype,attributes) FROM"
                                            + " typed_fixture")
                            .first()
                            .getString(0);
            String actual =
                    spark.sql(
                                    "SELECT ocsf_variant_digest(to_json(attributes)) FROM"
                                            + " variant_fixture")
                            .first()
                            .getString(0);
            if (!expected.equals(actual))
                throw new AssertionError("Typed conversion changed values");
            String different =
                    spark.sql("SELECT ocsf_variant_digest('{\"access_mask\":\"42\"}')")
                            .first()
                            .getString(0);
            String numeric =
                    spark.sql("SELECT ocsf_variant_digest('{\"access_mask\":42}')")
                            .first()
                            .getString(0);
            if (different.equals(numeric))
                throw new AssertionError("Numeric strings confused with numbers");
            System.out.println("Native OCSF Variant categories and semantic digest checks passed");
        }
    }
}

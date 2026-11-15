package dev.sparkbench.dataset;

import dev.sparkbench.core.Config;
import dev.sparkbench.events.EventMetadata;

import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.UUID;

/** Customer/system identity, Iceberg bucket compatibility, skew, and the one-hour window. */
public final class IdentitiesSelfTest {
    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    public static void main(String[] args) throws Exception {
        // Enough customers to fill 256 buckets; the base profile's fleet is smaller.
        Config base =
                Config.load(Path.of("config/base.properties")).with("dataset.customers", "4096");
        verifyUuidStorage();
        verifyStableSystemIds(base);
        for (int buckets : new int[] {4, 16, 256}) {
            verifyDistribution(base.with("dataset.buckets", Integer.toString(buckets)), buckets);
        }
        System.out.println(
                "Identity self-test passed: canonical UUIDs, stable systems, 4/16/256 Iceberg"
                        + " buckets, skew, one-hour window");
    }

    private static void verifyUuidStorage() {
        UUID customer = UUID.fromString("00112233-4455-4677-8899-aabbccddeeff");
        UUID system = UUID.fromString("fedcba98-7654-4321-89ab-cdef01234567");
        EventMetadata metadata =
                new EventMetadata(
                        customer,
                        Instant.EPOCH,
                        customer.toString(),
                        system.toString(),
                        "host",
                        "user");
        EventMetadata equal =
                new EventMetadata(
                        customer,
                        Instant.EPOCH,
                        customer.toString().toUpperCase(),
                        system.toString().toUpperCase(),
                        "host",
                        "user");
        check(
                metadata.equals(equal) && metadata.hashCode() == equal.hashCode(),
                "canonical UUID string value equality");
        try {
            new EventMetadata(
                    customer, Instant.EPOCH, "invalid", system.toString(), "host", "user");
            throw new AssertionError("accepted an invalid UUID string");
        } catch (IllegalArgumentException expected) {
        }
    }

    private static void verifyStableSystemIds(Config config) {
        Identities identities = new Identities(config);
        Identities repeated = new Identities(config);
        Map<UUID, Map<String, UUID>> systems = new HashMap<>();
        Map<UUID, UUID> owners = new HashMap<>();
        for (int index = 0; index < 5000; index++) {
            EventMetadata metadata = identities.metadata(index);
            check(metadata.equals(repeated.metadata(index)), "stable UUID generation");
            UUID customer = UUID.fromString(metadata.customerId());
            UUID system = UUID.fromString(metadata.systemId());
            check(customer.version() == 4 && customer.variant() == 2, "customer UUID format");
            check(system.version() == 4 && system.variant() == 2, "system UUID format");
            check(metadata.eventId().version() == 4, "event UUID format");
            UUID previous =
                    systems.computeIfAbsent(customer, ignored -> new HashMap<>())
                            .putIfAbsent(metadata.hostname(), system);
            check(
                    previous == null || previous.equals(system),
                    "same machine retains its system UUID");
            UUID owner = owners.putIfAbsent(system, customer);
            check(owner == null || owner.equals(customer), "system UUIDs are customer-specific");
        }
        for (Map<String, UUID> customerSystems : systems.values()) {
            check(
                    customerSystems.size() <= config.integer("dataset.systemsPerCustomer"),
                    "configured system count");
            check(
                    new HashSet<>(customerSystems.values()).size() == customerSystems.size(),
                    "distinct machine UUIDs");
        }
    }

    private static void verifyDistribution(Config config, int buckets) {
        Identities identities = new Identities(config);
        long[] counts = new long[buckets];
        Instant start = Instant.parse(config.get("dataset.hour"));
        int samples = buckets == 256 ? 60000 : 20000;
        for (int index = 0; index < samples; index++) {
            EventMetadata metadata = identities.metadata(index);
            int bucket = Identities.bucket(metadata.customerId(), buckets);
            int icebergBucket =
                    org.apache.iceberg.transforms.Transforms.<String>bucket(
                                    org.apache.iceberg.types.Types.StringType.get(), buckets)
                            .apply(metadata.customerId());
            check(icebergBucket == bucket, "Iceberg string transform compatibility");
            counts[bucket]++;
            check(
                    !metadata.eventTime().isBefore(start)
                            && metadata.eventTime().isBefore(start.plusSeconds(3600)),
                    "one-hour interval");
        }
        int band = Math.max(1, buckets / 4);
        double low = 0;
        double high = 0;
        for (int index = 0; index < band; index++) {
            low += counts[index];
            high += counts[buckets - 1 - index];
        }
        check(high / low > 1.8 && high / low < 3.6, "bucket skew " + high / low);
    }
}

package dev.sparkbench.dataset;

import dev.sparkbench.core.Config;
import dev.sparkbench.events.EventMetadata;

import org.apache.iceberg.util.BucketUtil;

import java.io.Serializable;
import java.time.Instant;
import java.util.*;

/** Deterministic event identity: customer bucket skew, stable system UUIDs, and event times. */
public final class Identities implements Serializable {
    private final Config config;
    private final String[][] customers;
    private final double[] bucketWeights;
    private final double[][] customerWeights;
    /** Optional cumulative weights over system ordinals; null selects systems uniformly. */
    private final double[] systemCumulative;
    private final long seed, hourStart;
    private final int systemsPerCustomer;

    public Identities(Config c) {
        this(c, 0);
    }

    /**
     * {@code systemSigma > 0} gives systems lognormal activity weights (sigma of log events per
     * machine), so a few machines are much busier than the median, as in real fleets.
     */
    public Identities(Config c, double systemSigma) {
        config = c;
        seed = c.number("dataset.seed");
        hourStart = Instant.parse(c.get("dataset.hour")).toEpochMilli();
        systemsPerCustomer = c.integer("dataset.systemsPerCustomer");
        int buckets = c.integer("dataset.buckets");
        List<List<String>> lists = new ArrayList<>();
        for (int i = 0; i < buckets; i++) {
            lists.add(new ArrayList<>());
        }
        // Match Iceberg's string bucket transform over the actual stored UUID text.
        int count = c.integer("dataset.customers");
        long candidate = 1;
        for (int b = 0; b < buckets; b++) {
            int need = count / buckets + (b < count % buckets ? 1 : 0);
            while (lists.get(b).size() < need) {
                String id = uuid(random(candidate++ ^ 0x243f6a8885a308d3L)).toString();
                if (bucket(id, buckets) == b) {
                    lists.get(b).add(id);
                }
            }
        }
        customers = new String[buckets][];
        double skew = Double.parseDouble(c.get("dataset.customerSkew", "1"));
        if (!Double.isFinite(skew) || skew < 1)
            throw new IllegalArgumentException("Invalid dataset.customerSkew");
        customerWeights = skew == 1 ? null : new double[buckets][];
        for (int b = 0; b < buckets; b++) {
            customers[b] = lists.get(b).toArray(String[]::new);
            if (customerWeights != null) {
                int size = customers[b].length;
                customerWeights[b] = new double[size];
                for (int i = 0; i < size; i++)
                    customerWeights[b][i] = Math.pow(skew, (double) i / Math.max(1, size - 1));
            }
        }
        if (c.all().containsKey("dataset.bucketWeights")) {
            bucketWeights = c.weights("dataset.bucketWeights", buckets);
        } else {
            bucketWeights = new double[buckets];
            for (int b = 0; b < buckets; b++) {
                bucketWeights[b] =
                        1 + (c.decimal("dataset.bucketSkew") - 1) * b / Math.max(1, buckets - 1);
            }
        }
        if (systemSigma > 0) {
            int systems = c.integer("dataset.systemsPerCustomer");
            systemCumulative = new double[systems];
            double total = 0;
            for (int i = 0; i < systems; i++) {
                // Exact lognormal quantiles, scattered over ordinals by a fixed permutation.
                int rank = (int) Long.remainderUnsigned(mix64((long) i * 0x9e3779b97f4a7c15L), systems);
                total += Math.exp(systemSigma * CalibratedEvents.normal((rank + 0.5) / systems));
                systemCumulative[i] = total;
            }
            for (int i = 0; i < systems; i++) systemCumulative[i] /= total;
        } else {
            systemCumulative = null;
        }
    }

    /** Iceberg's bucket transform for a string value. */
    public static int bucket(String value, int buckets) {
        return (BucketUtil.hash(value) & Integer.MAX_VALUE) % buckets;
    }

    private static int choose(SplittableRandom random, double[] weights) {
        double n = random.nextDouble() * Arrays.stream(weights).sum();
        for (int i = 0; i < weights.length; i++) {
            n -= weights[i];
            if (n < 0) {
                return i;
            }
        }
        return weights.length - 1;
    }

    /** The system's share of its customer's events relative to an average system (mean 1). */
    public double activity(long index) {
        if (systemCumulative == null) return 1;
        SplittableRandom random = random(index);
        int bucket = choose(random, bucketWeights);
        int customer = customer(random, bucket);
        int ordinal = system(random);
        double previous = ordinal == 0 ? 0 : systemCumulative[ordinal - 1];
        double weight = (systemCumulative[ordinal] - previous) * systemCumulative.length;
        if (customerWeights == null) return weight;
        double[] weights = customerWeights[bucket];
        return weight * weights[customer] / Arrays.stream(weights).average().orElseThrow();
    }

    private int customer(SplittableRandom random, int bucket) {
        return customerWeights == null
                ? random.nextInt(customers[bucket].length)
                : choose(random, customerWeights[bucket]);
    }

    /** Complete fleet including machines with no observed events. */
    public String fleetJson() {
        List<List<String>> fleet = new ArrayList<>();
        for (String[] bucket : customers)
            for (String cid : bucket)
                for (int i = 0; i < systemsPerCustomer; i++)
                    fleet.add(List.of(cid, systemId(cid, i), "host-" + i));
        return dev.sparkbench.core.Json.encode(fleet);
    }

    private int system(SplittableRandom random) {
        if (systemCumulative == null) {
            return random.nextInt(systemsPerCustomer);
        }
        int found = Arrays.binarySearch(systemCumulative, random.nextDouble());
        return Math.min(systemCumulative.length - 1, found < 0 ? -found - 1 : found);
    }

    public EventMetadata metadata(long index) {
        SplittableRandom random = random(index);
        int bucket = choose(random, bucketWeights);
        String customerId = customers[bucket][customer(random, bucket)];
        int systemOrdinal = system(random);
        UUID eventId = uuid(random);
        Instant eventTime = Instant.ofEpochMilli(hourStart + random.nextInt(3600000));
        return new EventMetadata(
                eventId,
                eventTime,
                customerId,
                systemId(customerId, systemOrdinal),
                "host-" + systemOrdinal,
                "user-" + random.nextInt(100));
    }

    private String systemId(String customerId, int ordinal) {
        UUID customer = UUID.fromString(customerId);
        long seed = this.seed ^ (ordinal * 0x9e3779b97f4a7c15L);
        // Stable for the same customer/system ordinal, independently of event order or tasks.
        return uuid(
                        mix64(customer.getMostSignificantBits() ^ seed ^ 0x13198a2e03707344L),
                        mix64(customer.getLeastSignificantBits() ^ seed ^ 0xa4093822299f31d0L))
                .toString();
    }

    private static UUID uuid(SplittableRandom random) {
        return uuid(random.nextLong(), random.nextLong());
    }

    private static UUID uuid(long mostSignificantBits, long leastSignificantBits) {
        return new UUID(
                (mostSignificantBits & 0xffffffffffff0fffL) | 0x4000L,
                (leastSignificantBits & 0x3fffffffffffffffL) | 0x8000000000000000L);
    }

    private SplittableRandom random(long index) {
        return new SplittableRandom(
                mix64(seed ^ (index * 0x9e3779b97f4a7c15L)));
    }

    private static long mix64(long seed) {
        // Avalanche linear seeds to avoid overlapping PRNG streams.
        seed = (seed ^ (seed >>> 30)) * 0xbf58476d1ce4e5b9L;
        seed = (seed ^ (seed >>> 27)) * 0x94d049bb133111ebL;
        return seed ^ (seed >>> 31);
    }
}

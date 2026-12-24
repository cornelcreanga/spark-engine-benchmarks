package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.spark.sql.catalyst.expressions.SortOrder;
import org.apache.spark.sql.execution.QueryExecution;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec;
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec;
import org.apache.spark.sql.execution.adaptive.QueryStageExec;

import java.util.*;

final class SparkEvidence {
    private final Set<SparkPlan> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Map<String, Integer> counts = new HashMap<>();
    private final ArrayNode scans = JSON.createArrayNode(),
            comet = JSON.createArrayNode(),
            gluten = JSON.createArrayNode();
    private int subqueryScans;
    private int coalescedReads, skewedReads, adaptivePlans, finalPlans;

    // AQE and query stages are leaves in the ordinary SparkPlan tree. Inspect only
    // materialized plans here. Calling finalPhysicalPlan() could start another job.
    static SparkPlan executed(SparkPlan node) {
        while (true) {
            if (node instanceof AdaptiveSparkPlanExec adaptive) node = adaptive.executedPlan();
            else if (node instanceof QueryStageExec stage) node = stage.plan();
            else return node;
        }
    }

    private int count(String... kinds) {
        return Arrays.stream(kinds).mapToInt(k -> counts.getOrDefault(k, 0)).sum();
    }

    private void visit(SparkPlan node, boolean nested) {
        if (!seen.add(node)) return;
        if (node instanceof AdaptiveSparkPlanExec adaptive) {
            adaptivePlans++;
            if (adaptive.isFinalPlan()) finalPlans++;
            visit(adaptive.executedPlan(), nested);
            return;
        }
        if (node instanceof QueryStageExec stage) {
            visit(stage.plan(), nested);
            return;
        }
        if (node instanceof AQEShuffleReadExec read) {
            if (read.hasCoalescedPartition()) coalescedReads++;
            if (read.hasSkewedPartition()) skewedReads++;
        }
        String kind = node.getClass().getSimpleName();
        counts.merge(kind, 1, Integer::sum);
        ObjectNode metrics = object();
        if (kind.startsWith("Comet")) {
            for (String key :
                    List.of("output_rows", "bytes_scanned", "num_splits", "elapsed_compute")) {
                var metric = node.metrics().get(key);
                if (metric.isDefined()) metrics.put(key, metric.get().value());
            }
            comet.add(object("operator", kind, "metrics", metrics));
        }
        boolean glutenNode =
                node.getClass().getName().startsWith("org.apache.gluten.execution.")
                        || node.getClass()
                                .getName()
                                .equals(
                                        "org.apache.spark.sql.execution.ColumnarShuffleExchangeExec");
        if (glutenNode) {
            for (String key :
                    List.of(
                            "rawInputRows",
                            "storageReadBytes",
                            "ramReadBytes",
                            "processedSplits",
                            "numOutputRows",
                            "aggOutputRows",
                            "outputVectors",
                            "wallNanos",
                            "aggWallNanos",
                            "pipelineTime",
                            "shuffleRecordsWritten",
                            "spilledBytes")) {
                var metric = node.metrics().get(key);
                if (metric.isDefined()) metrics.put(key, metric.get().value());
            }
            gluten.add(object("operator", kind, "metrics", metrics));
        }
        boolean glutenScan =
                glutenNode
                        && (kind.equals("IcebergScanTransformer")
                                || kind.equals("BatchScanExecTransformer")
                                || kind.equals("FileSourceScanExecTransformer"));
        boolean nativeScan = kind.equals("CometIcebergNativeScanExec") || glutenScan;
        if (nativeScan || kind.equals("BatchScanExec") || kind.equals("FileSourceScanExec")) {
            ObjectNode scan =
                    object(
                            "operator",
                            kind,
                            "columnar",
                            node.supportsColumnar(),
                            "subquery",
                            nested);
            if (nativeScan) {
                scan.set("metrics", metrics);
                var activity =
                        glutenScan
                                ? List.of(
                                        "rawInputRows",
                                        "storageReadBytes",
                                        "processedSplits",
                                        "numOutputRows")
                                : List.of("output_rows", "bytes_scanned", "num_splits");
                scan.put(
                        "nativeScanExecuted",
                        activity.stream().anyMatch(k -> metrics.path(k).asLong() > 0));
            }
            scans.add(scan);
            if (nested) subqueryScans++;
        }
        var children = node.children().iterator();
        while (children.hasNext()) visit(children.next(), nested);
        var subqueries = node.subqueries().iterator();
        while (subqueries.hasNext()) visit(subqueries.next(), true);
    }

    static void collect(SparkPlan root, ObjectNode result) {
        SparkEvidence stats = new SparkEvidence();
        stats.visit(root, false);
        ObjectNode plan =
                object(
                        "aggregateNodes",
                        stats.count(
                                "HashAggregateExec",
                                "ObjectHashAggregateExec",
                                "SortAggregateExec",
                                "CometHashAggregateExec",
                                "RegularHashAggregateExecTransformer",
                                "FlushableHashAggregateExecTransformer",
                                "SortAggregateExecTransformer",
                                "SortHashAggregateExecTransformer"),
                        "unionNodes",
                        stats.count("UnionExec", "CometUnionExec", "UnionExecTransformer"),
                        "windowNodes",
                        stats.count("WindowExec", "CometWindowExec", "WindowExecTransformer"),
                        "sortNodes",
                        stats.count("SortExec", "CometSortExec", "SortExecTransformer"),
                        "shuffleExchanges",
                        stats.count(
                                "ShuffleExchangeExec",
                                "CometShuffleExchangeExec",
                                "ColumnarShuffleExchangeExec"),
                        "subqueryScans",
                        stats.subqueryScans,
                        "reusedExchanges",
                        stats.count("ReusedExchangeExec"),
                        "reusedSubqueries",
                        stats.count("ReusedSubqueryExec"),
                        "cacheScans",
                        stats.count("InMemoryTableScanExec"));
        plan.put("adaptivePlans", stats.adaptivePlans)
                .put("finalAdaptivePlans", stats.finalPlans)
                .put("coalescedReads", stats.coalescedReads)
                .put("skewedReads", stats.skewedReads)
                .put("sortMergeJoins", stats.count("SortMergeJoinExec"))
                .put("broadcastHashJoins", stats.count("BroadcastHashJoinExec"))
                .put("shuffledHashJoins", stats.count("ShuffledHashJoinExec"));
        if (!stats.comet.isEmpty()) plan.set("cometOperators", stats.comet);
        if (!stats.gluten.isEmpty()) plan.set("glutenOperators", stats.gluten);
        result.set("scans", stats.scans);
        result.set("plan", plan);
        // Distribution and key order also work with vendor-specific names for sort nodes.
        root = executed(root);
        var keys = root.outputOrdering();
        boolean ordered = keys.size() >= 2;
        for (int i = 0; ordered && i < 2; i++) {
            SortOrder key = keys.apply(i);
            ordered =
                    key.isAscending()
                            && key.child().semanticEquals(root.output().apply(i))
                            && root.output()
                                    .apply(i)
                                    .name()
                                    .equals(i == 0 ? "eventtime" : "eventid");
        }
        plan.put(
                "orderedByTimeAndId",
                ordered
                        && (root.outputPartitioning().numPartitions() == 1
                                || root.outputPartitioning()
                                        .satisfies(
                                                new org.apache.spark.sql.catalyst.plans.physical
                                                        .OrderedDistribution(keys))));
    }

    static void phases(QueryExecution execution, ObjectNode result, JsonNode tasks, double wall) {
        long start = tasks.path("firstTaskLaunchMs").asLong(),
                end = tasks.path("lastTaskFinishMs").asLong();
        if (end < start || (start == 0 && tasks.path("taskAttempts").asLong() > 0)) return;
        double span = (end - start) / 1000d;
        if (span > wall) return;
        result.put("taskSpanSeconds", span);
        List<long[]> intervals = new ArrayList<>();
        var phases = execution.tracker().phases().iterator();
        while (phases.hasNext()) {
            var phase = phases.next();
            if (Set.of("parsing", "analysis", "optimization", "planning").contains(phase._1())) {
                intervals.add(new long[] {phase._2().startTimeMs(), phase._2().endTimeMs()});
            }
        }
        if (intervals.isEmpty()) return;
        intervals.sort(Comparator.comparingLong(p -> p[0]));
        long previous = 0, planning = 0;
        for (long[] phase : intervals) {
            if (phase[1] < phase[0]) return;
            long a = Math.max(phase[0], previous), b = phase[1];
            if (b > a) {
                planning += b - a - Math.max(0, Math.min(b, end) - Math.max(a, start));
                previous = b;
            }
        }
        if (planning / 1000d + span > wall + 0.001) return;
        double plan = Math.min(wall - span, planning / 1000d);
        result.put("planningSeconds", plan).put("otherSeconds", wall - span - plan);
    }
}

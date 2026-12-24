package dev.sparkbench.comparison;

import static dev.sparkbench.comparison.FilesJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.LinkedHashSet;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Only the first operator of the executed physical plan describes the final output. The distributed
 * section counts worker tasks separately from exchange producers.
 */
final class LakeserveEvidence {
    private static final Pattern OUTPUT =
            Pattern.compile("\\boutput_rows=(\\d+(?:\\.\\d+)?(?: [KMBT])?)(?=,|\\])");
    private static final Pattern JOB =
            Pattern.compile("(?m)^Stages of query ([a-zA-Z0-9_-]+) on workers:$");
    private static final Pattern TASK =
            Pattern.compile(
                    "(?m)^(Task on|Exchange [0-9]+ written by) worker (worker-([1-9][0-9]*))(,"
                            + " stopped before its end)?:$");
    private static final Pattern GATHER =
            Pattern.compile("(?m)^ *GatherExec: query=([a-zA-Z0-9_-]+),");
    // Join pruning always prints both counters. Only the explicit zero pair is safe.
    private static final Pattern RETRY = Pattern.compile("retried(?! 0, reused 0;)");
    private static final Pattern SORT =
            Pattern.compile("(?m)^ *SortExec: expr=\\[eventtime@\\d+ ASC, eventid@\\d+ ASC\\]");

    static boolean rounded(JsonNode stats) {
        return stats.path("rows").isNull()
                && stats.path("outputRowsDisplay").asText().matches("[0-9]+(?:\\.[0-9]+)? [KMBT]");
    }

    static ObjectNode parse(String plan, int workers, String query) {
        String header = "== Physical Plan ==\n";
        int split = plan.indexOf("\n== Distributed Plan ==\n");
        require(
                plan.startsWith(header) && split > header.length(),
                "Missing executed worker plan, possible coordinator-only placement");
        String root = plan.substring(header.length(), plan.indexOf('\n', header.length()));
        int metrics = root.lastIndexOf(", metrics=[");
        require(metrics >= 0, "Missing root operator metrics");
        var rows = OUTPUT.matcher(root.substring(metrics));
        require(rows.find(), "Missing root output_rows");
        String display = rows.group(1);
        String physical = plan.substring(0, split), distributed = plan.substring(split);
        require(
                !distributed.contains("stage runs sent no metrics")
                        && !distributed.contains("on workers: none ran")
                        && !distributed.contains(", attempt ")
                        && !RETRY.matcher(distributed).find()
                        && !plan.contains("rows_reused="),
                "Missing, retried or reused Lakeserve work");
        Set<String> jobs = new LinkedHashSet<>(), ids = new LinkedHashSet<>();
        var job = JOB.matcher(distributed);
        while (job.find()) require(jobs.add(job.group(1)), "Duplicate stage report");
        var gather = GATHER.matcher(physical);
        require(
                gather.find() && jobs.contains(gather.group(1)),
                "No matching worker report for final gather");
        String id = gather.group(1);
        while (gather.find()) require(jobs.contains(gather.group(1)), "Missing worker report");
        int tasks = 0, exchanges = 0, stopped = 0;
        var task = TASK.matcher(distributed);
        while (task.find()) {
            require(Integer.parseInt(task.group(3)) <= workers, "Unexpected Lakeserve worker");
            ids.add(task.group(2));
            if (task.group(1).startsWith("Task")) tasks++;
            else exchanges++;
            if (task.group(4) != null) stopped++;
        }
        require(tasks > 0 && ids.size() >= 2, "Fewer than two workers executed the query");
        if (query.equals("Q46")) {
            require(
                    physical.contains("SortPreservingMergeExec:")
                            && physical.contains("mode=merge")
                            && physical.contains("as eventtime")
                            && physical.contains("as eventid")
                            && SORT.matcher(distributed).find()
                            && !physical.contains("fetch="),
                    "Missing distributed ordering on eventtime, eventid");
        }
        var result =
                object(
                        "queryId",
                        id,
                        "workerQueryIds",
                        jobs,
                        "participatingWorkers",
                        ids,
                        "taskCount",
                        tasks,
                        "exchangeReports",
                        exchanges,
                        "stoppedStages",
                        stopped,
                        "outputRowsDisplay",
                        display);
        // DataFusion abbreviates large metrics, for example 3.31 K. Never invent an exact count.
        if (display.contains(" ")) result.putNull("rows");
        else result.put("rows", Long.parseLong(display));
        return result;
    }
}

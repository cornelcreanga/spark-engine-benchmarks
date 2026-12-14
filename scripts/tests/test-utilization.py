#!/usr/bin/env python3
"""Offline tests for quantities, pod identity, privacy and missing/stale metrics."""
import copy
import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location("monitor", Path(__file__).resolve().parents[2] / "scripts/monitoring/monitor-utilization.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)


class UtilizationTest(unittest.TestCase):
    def sample(self):
        driver = {"metadata": {"name": "job-driver", "namespace": "spark-bench", "labels": {"sparkoperator.k8s.io/app-name": "child-job", "spark-app-selector": "selector", "spark-role": "driver"}}, "spec": {"nodeName": "worker", "containers": [{"name": "spark", "resources": {"requests": {"cpu": "1"}, "limits": {"cpu": "2", "memory": "4Gi"}}, "env": [{"name": "TOKEN", "value": "do-not-save"}]}]}}
        executor = copy.deepcopy(driver)
        executor["metadata"] = {"name": "exec-1", "namespace": "spark-bench", "labels": {"spark-app-selector": "selector", "spark-role": "executor"}}
        meta = lambda name: {"metadata": {"name": name, "namespace": "spark-bench"}, "timestamp": "2026-11-16T14:00:00Z", "window": "15s"}
        return {"observedAt": "2026-11-16T14:00:05+00:00", "nodes": {"items": [{"metadata": {"name": "worker"}, "status": {"allocatable": {"cpu": "3920m", "memory": "30Gi"}}}]}, "pods": {"items": [driver, executor]}, "nodeMetrics": {"items": [{**meta("worker"), "usage": {"cpu": "1960000000n", "memory": "15Gi"}}]}, "podMetrics": {"items": [{**meta("exec-1"), "containers": [{"name": "spark", "usage": {"cpu": "1500000u", "memory": "2Gi"}}]}]}}

    def test_quantities(self):
        for value, expected in [("500m", .5), ("1500000000n", 1.5), ("250000u", .25), ("2Gi", 2147483648), ("1e3", 1000), ("100Mi", 104857600)]:
            self.assertEqual(m.quantity(value), expected)
        with self.assertRaises(ValueError): m.quantity("5invalid")

    def test_executor_matches_actual_child_through_driver_selector(self):
        rows = m.rows_from_sample(self.sample(), "child-job", 60)
        self.assertEqual(len(rows), 2)
        self.assertAlmostEqual(rows[0]["cpuPercentOfAllocatable"], 50)
        self.assertEqual(rows[0]["memoryPercentOfAllocatable"], 50)
        self.assertEqual(rows[1]["role"], "executor")
        self.assertEqual(rows[1]["cpuPercentOfRequest"], 150)
        self.assertEqual(rows[1]["cpuPercentOfLimit"], 75)
        self.assertEqual(rows[1]["memoryPercentOfLimit"], 50)
        self.assertEqual(len(m.rows_from_sample(self.sample(), "other-job", 60)), 1)

    def test_trino_role_is_reported_without_spark_labels(self):
        sample = self.sample()
        sample['pods']['items'][1]['metadata']['labels'] = {'benchmark-engine':'trino','benchmark-role':'worker'}
        rows = m.rows_from_sample(sample, '', 60)
        self.assertEqual(rows[1]['role'], 'worker')

    def test_stale_and_duplicate_timestamps_not_averaged_as_new_samples(self):
        rows = m.rows_from_sample(self.sample(), "child-job", 60)
        summary = m.summarize(rows + rows, 0)
        self.assertTrue(all(v["uniqueSamples"] == 1 for v in summary["resources"]))
        stale = self.sample()
        stale["observedAt"] = "2026-11-16T14:05:00+00:00"
        self.assertEqual(m.summarize(m.rows_from_sample(stale, "child-job", 60), 0)["status"], "unavailable")
        self.assertEqual(m.summarize(rows, 1)["status"], "partial")

    def test_missing_limits_and_metrics_are_not_zero_utilization(self):
        sample = self.sample()
        sample["pods"]["items"][1]["spec"]["containers"][0]["resources"] = {}
        row = m.rows_from_sample(sample, "child-job", 60)[1]
        self.assertIsNone(row["cpuPercentOfLimit"])
        self.assertIsNone(row["memoryPercentOfLimit"])
        self.assertEqual(m.summarize([], 1)["resources"], [])

    def test_node_only_capture_marks_application_container_metrics_missing(self):
        rows = m.rows_from_sample(self.sample(), "child-job", 60)
        summary = m.summarize(rows[:1], 0, "child-job")
        self.assertEqual(summary["status"], "partial")
        self.assertTrue(summary["applicationContainerMetricsMissing"])
        self.assertEqual(len(summary["resources"]), 1)

    def test_no_pod_environment_values_persisted(self):
        sanitized = m.safe_pods(self.sample()["pods"])
        self.assertNotIn("do-not-save", str(sanitized))
        self.assertNotIn("env", str(sanitized))


if __name__ == "__main__": unittest.main()

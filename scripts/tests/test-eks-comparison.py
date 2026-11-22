#!/usr/bin/env python3
"""Validate the real local engine manifest plans; never runs jobs or builds/pushes images."""
import importlib.util
import json
from pathlib import Path
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("comparison", ROOT / "scripts/benchmarks/plan-eks-comparison.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class ComparisonTest(unittest.TestCase):
    def test_native_and_jvm_budgets_compare_as_container_resources(self):
        base = {"driver": {"cores": 1, "memory": "2g", "memoryOverhead": "4g"}, "executor": {"instances": 2, "cores": 3, "memory": "8g", "memoryOverhead": "4g"}, "sparkConf": {}}
        native = {**base, "executor": {**base["executor"], "memory": "2g"}, "sparkConf": {"spark.memory.offHeap.enabled": "true", "spark.memory.offHeap.size": "6g"}}
        self.assertEqual(module.resources(base), module.resources(native))
        smaller = {**native, "executor": {**native["executor"], "memoryOverhead": "2g"}}
        self.assertNotEqual(module.resources(base), module.resources(smaller))

    def test_prepared_manifests_cover_sort_and_all_three_engines(self):
        matrix = json.loads((ROOT / "build/eks-comparison-plans/matrix.json").read_text())
        self.assertEqual(matrix["mode"], "offline-plan-only")
        infrastructure = json.loads((ROOT / "build/eks-comparison-plans/infrastructure.json").read_text())
        self.assertFalse(any(item["kind"] == "PersistentVolumeClaim" or item.get("metadata", {}).get("name") == "iceberg-rest" for item in infrastructure["items"]))
        self.assertEqual({c["case"] for c in matrix["cases"]}, {f"{e}-{s}" for e in ["oss", "comet", "quanton"] for s in ["sort"]})
        expected_versions = {"oss": "iceberg1.12.0", "comet": "iceberg1.11.0"}
        for case in matrix["cases"]:
            manifest = json.loads(Path(case["manifest"]).read_text())
            self.assertEqual(manifest["kind"], "QuantonSparkApplication" if case["engine"] == "quanton" else "SparkApplication")
            spec = manifest["spec"].get("sparkApplicationSpec", manifest["spec"])
            self.assertEqual(spec["sparkVersion"], "3.5.2" if case["engine"] == "quanton" else "4.0.2")
            if case["engine"] != "quanton":
                self.assertIn(expected_versions[case["engine"]], spec["image"])
            self.assertEqual(module.resources(spec), {"driverCores": 5, "driverContainerGiB": 18, "executorInstances": 14, "executorCores": 5, "executorContainerGiB": 38})
            self.assertEqual(case["totalExecutorCores"], 70)
            self.assertEqual(case["totalExecutorGiB"], 532)
            expected_memory = {"heapGiB": 32 if case["engine"] == "oss" else 4, "offHeapGiB": 0 if case["engine"] == "oss" else 30, "overheadGiB": 6 if case["engine"] == "oss" else 4}
            for key, expected in expected_memory.items():
                self.assertAlmostEqual(case["executorMemory"][key], expected)
            conf = spec["sparkConf"]
            self.assertEqual(conf["spark.sql.catalog.bench.catalog-impl"], "org.apache.iceberg.aws.glue.GlueCatalog")
            self.assertEqual(conf["spark.sql.catalog.bench.warehouse"], "s3://BUCKET/warehouse")
            self.assertEqual(conf["spark.sql.catalog.bench.glue.id"], "123456789012")
            self.assertNotIn("spark.sql.catalog.bench.type", conf)
            if case["engine"] == "comet":
                self.assertEqual(conf["spark.plugins"], "org.apache.spark.CometPlugin")
                self.assertEqual(conf["spark.comet.write.iceberg.enabled"], "true")
            elif case["engine"] == "quanton":
                self.assertEqual(conf["spark.quanton.accelerator"], "native")
                self.assertEqual(conf["spark.quanton.executor.offHeapRatio"], "0.8823529411764706")
                self.assertTrue(case["knownLimitation"])
            else:
                self.assertNotIn("spark.plugins", conf)

    def test_filename_does_not_choose_smoke_allocation(self):
        matrix=json.loads((ROOT / 'build/suffix-independent-plans/matrix.json').read_text())
        for case in matrix['cases']:
            self.assertEqual(case['resources']['executorInstances'],14)
            self.assertEqual(case['resources']['executorContainerGiB'],38)

    def test_smoke_fits_one_worker_and_keeps_driver_and_executor_budgets(self):
        matrix = json.loads((ROOT / "build/eks-smoke-plans/matrix.json").read_text())
        self.assertEqual({c["case"] for c in matrix["cases"]}, {"oss-sort", "comet-sort", "quanton-sort"})
        for case in matrix["cases"]:
            manifest = json.loads(Path(case["manifest"]).read_text())
            spec = manifest["spec"].get("sparkApplicationSpec", manifest["spec"])
            self.assertEqual(module.resources(spec), {"driverCores": 1, "driverContainerGiB": 6, "executorInstances": 1, "executorCores": 1, "executorContainerGiB": 12})
            self.assertEqual(case["totalExecutorCores"], 1)
            self.assertEqual(case["totalExecutorGiB"], 12)


if __name__ == "__main__":
    subprocess.run(["python3", str(ROOT / "scripts/benchmarks/plan-eks-comparison.py")], cwd=ROOT, check=True)
    subprocess.run(["python3", str(ROOT / "scripts/benchmarks/plan-eks-comparison.py"), "config/deployments/kubernetes/eks-comparison-smoke.properties", "--output", "build/eks-smoke-plans"], cwd=ROOT, check=True)
    config=ROOT / 'build/arbitrary-name-smoke.properties'
    config.write_text('config.parent='+str(ROOT/'config/deployments/kubernetes/eks-comparison.properties')+'\n')
    subprocess.run(['python3',str(ROOT/'scripts/benchmarks/plan-eks-comparison.py'),str(config),'--output','build/suffix-independent-plans'],cwd=ROOT,check=True)
    unittest.main()

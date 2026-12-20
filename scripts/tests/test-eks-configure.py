#!/usr/bin/env python3
"""Test account isolation and bootstrap boundaries without contacting AWS or Kubernetes."""
import importlib.util
import json
import os
import subprocess
import shutil
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("eks_configure", Path(__file__).resolve().parents[2] / "scripts/infra/eks-configure.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

CONNECTION = {
    "test_name": "sort-small", "compute": {"instance_types": ["m6i.2xlarge"], "node_count": 2, "disk_gib": 100, "disk_iops": 3000, "disk_throughput_mib": 125},
    "environment": "personal", "account_id": "111122223333", "region": "eu-central-1",
    "cluster_name": "spark-bench-personal", "context": "arn:aws:eks:eu-central-1:111122223333:cluster/spark-bench-personal",
    "namespace": "spark-bench", "registry": "111122223333.dkr.ecr.eu-central-1.amazonaws.com/",
    "warehouse": "s3://test-bucket/warehouse", "pod_role_arn": "arn:aws:iam::111122223333:role/benchmark",
    "image_platform": "linux/amd64", "assume_role_arn": None,
    "benchmark_properties": {"benchmark.repetitions": "2", "validation.enabled": "false", "spark.executor.instances": "3"},
}


class ConfigureTest(unittest.TestCase):
    def invoke(self, root, bootstrap=False, account="111122223333", connection=None):
        responses = [json.dumps(connection or CONNECTION)]
        if bootstrap:
            responses.extend([json.dumps({"Account": account}), b"fake-ecr-token"])
        with patch.object(module, "ROOT", root), patch("sys.argv", ["eks-configure.py", "personal"] + (["--bootstrap"] if bootstrap else [])), patch.object(module.subprocess, "check_output", side_effect=responses) as output, patch.object(module.subprocess, "run") as run:
            module.main()
            return output.call_args_list, run.call_args_list

    def test_render_only_never_calls_aws(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            output, run = self.invoke(root)
            self.assertEqual(len(output), 1)
            self.assertEqual(run, [])
            text = (root / "config/local/personal-eks.properties").read_text()
            self.assertIn("benchmark.repetitions=2\n", text)
            self.assertIn("benchmark.infrastructure.test=sort-small\n", text)
            self.assertIn("benchmark.infrastructure.disk_iops=3000\n", text)
            self.assertIn("spark.executor.instances=3\n", text)
            self.assertIn("catalog.service.storageClass=spark-bench-gp3\n", text)
            self.assertIn("eks.amazonaws.com/role-arn=arn:aws:iam::", text)

    def test_glue_catalog_uses_sdk_and_separate_s3_locations(self):
        connection = dict(CONNECTION, catalog={"backend": "glue", "uri": "https://glue.eu-central-1.amazonaws.com/iceberg", "warehouse": "111122223333", "namespace": "spark_bench_personal"})
        text = module.render(connection)
        for setting in ["catalog.service=none", "catalog.warehouse=s3://test-bucket/warehouse", "catalog.namespace=spark_bench_personal", "catalog.tableLocationRoot=s3://test-bucket/warehouse", "quanton.jobsUri=s3://test-bucket/warehouse/.sparkbench/jobs", "catalog.impl=org.apache.iceberg.aws.glue.GlueCatalog", "catalog.property.glue.id=111122223333"]:
            self.assertIn(setting + "\n", text)
        self.assertNotIn("catalog.service.storageClass", text)
        commands = module.bootstrap_commands(connection, Path("config.properties"))
        self.assertNotIn("deployment/iceberg-rest", str(commands))
        self.assertTrue(any("provision" in command for command in commands))

    def test_wrong_account_blocks_bootstrap(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(SystemExit, "target account"):
                self.invoke(Path(tmp), bootstrap=True, account="444455556666")

    def test_wrong_environment_rejected_before_writing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaisesRegex(SystemExit, "different environment"):
                self.invoke(root, connection=dict(CONNECTION, environment="corporate"))
            self.assertFalse((root / "config/local").exists())

    def test_bootstrap_uses_explicit_context_and_token_stdin(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            output, run = self.invoke(root, bootstrap=True)
            commands = [c.args[0] for c in run]
            self.assertEqual(commands[0][:4], ["aws", "--region", "eu-central-1", "eks"])
            self.assertEqual(commands[1][:3], ["docker", "login", "--username"])
            self.assertEqual(run[1].kwargs["input"], b"fake-ecr-token")
            self.assertEqual(commands[2][1:3], ["--context", CONNECTION["context"]])
            self.assertEqual(commands[3][1], "provision")
            self.assertNotIn("create-cluster", str(commands))
            self.assertNotIn("fake-ecr-token", str(commands))

    def test_quanton_plan_is_local_and_ordered(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            values = Path(tmp) / "onehouse-values.yaml"
            values.write_text("onehouseConfig: {secret: DO-NOT-PRINT-THIS}\n")
            example = module.ROOT / "infrastructure/eks/examples/quanton-connection.json.example"
            connection = json.loads(example.read_text())
            with patch.object(module, "ROOT", root):
                path = module.quanton_values_file(values)
                commands = module.bootstrap_commands(connection, root / "config/local/personal-eks.properties", path)
            provision = next(i for i,c in enumerate(commands) if "provision" in c)
            install = next(i for i,c in enumerate(commands) if c[0] == "helm")
            self.assertLess(provision, install)
            helm = commands[install]
            self.assertEqual(helm[helm.index("--version") + 1], "2.0.9")
            self.assertIn("quantonOperator.jobNamespaces={spark-bench}", commands[install])
            self.assertIn("onehouseConfig.enableAIAgent=false", commands[install])
            self.assertIn(str(values), commands[install])
            self.assertNotIn("DO-NOT-PRINT-THIS", json.dumps(commands))
            self.assertIn("crd/quantonsparkapplications.quantonsparkoperator.onehouse.ai", commands[-2])

    def test_quanton_plan_mode_never_runs_cloud_commands_or_writes_config(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            values = Path(tmp) / "onehouse-values.yaml"
            values.write_text("sensitive: NEVER-LOG-THIS\n")
            connection = dict(CONNECTION, quanton={"enabled": True, "chart_version": "9.8.7", "operator_namespace": "quanton-operator", "ai_agent_enabled": False})
            fixture = Path(tmp) / "connection.json"
            fixture.write_text(json.dumps(connection))
            with patch.object(module, "ROOT", root), patch("sys.argv", ["eks-configure.py", "personal", "--plan-bootstrap", "--connection-file", str(fixture), "--onehouse-values", str(values)]), patch.object(module.subprocess, "run") as run, patch.object(module.subprocess, "check_output") as output, patch("builtins.print") as printed:
                module.main()
            run.assert_not_called()
            output.assert_not_called()
            self.assertIn("9.8.7", str(printed.call_args))
            self.assertNotIn("NEVER-LOG-THIS", str(printed.call_args))
            self.assertFalse((root / "config/local").exists())

    def test_offline_connection_cannot_bootstrap(self):
        with patch("sys.argv", ["eks-configure.py", "personal", "--bootstrap", "--connection-file", "ignored.json"]), patch.object(module.subprocess, "run") as run, patch.object(module.subprocess, "check_output") as output:
            with self.assertRaises(SystemExit):
                module.main()
            run.assert_not_called()
            output.assert_not_called()

    def test_quanton_rejects_secret_file_in_repository(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            values = root / "onehouse-values.yaml"
            values.write_text("do not commit")
            with patch.object(module, "ROOT", root), self.assertRaisesRegex(ValueError, "outside the project"):
                module.quanton_values_file(values)

    def test_comparison_overlay_preserves_site_settings_and_is_local(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixture = root / "connection.json"
            fixture.write_text(json.dumps(CONNECTION))
            with patch.object(module, "ROOT", root), patch("sys.argv", ["eks-configure.py", "personal", "--connection-file", str(fixture), "--comparison"]), patch.object(module.subprocess, "run") as run, patch.object(module.subprocess, "check_output") as output:
                module.main()
            run.assert_not_called()
            output.assert_not_called()
            overlay = (root / "config/local/personal-comparison.properties").read_text()
            self.assertIn("config.parent=personal-eks.properties", overlay)
            self.assertIn("config.workload=../workloads/ocsf-1t-sort.properties", overlay)
            self.assertIn("config.resources=../resources/comparison", overlay)
            site = (root / "config/local/personal-eks.properties").read_text()
            self.assertIn("catalog.warehouse=s3://test-bucket/warehouse", site)

    def test_comparison_smoke_keeps_comparison_resource_overlay(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixture = root / "connection.json"
            fixture.write_text(json.dumps(CONNECTION))
            with patch.object(module, "ROOT", root), patch("sys.argv", ["eks-configure.py", "personal", "--connection-file", str(fixture), "--comparison", "--smoke"]), patch.object(module.subprocess, "run") as run:
                module.main()
            run.assert_not_called()
            text = (root / "config/local/personal-comparison-smoke.properties").read_text()
            self.assertIn("../workloads/ocsf-1g-sort.properties", text)

    def test_comparison_rejects_arm_and_missing_engines(self):
        for connection in (dict(CONNECTION, image_platform="linux/arm64"), dict(CONNECTION, enabled_engines=["oss", "quanton"])):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                fixture = root / "connection.json"
                fixture.write_text(json.dumps(connection))
                with patch.object(module, "ROOT", root), patch("sys.argv", ["eks-configure.py", "personal", "--connection-file", str(fixture), "--comparison"]), self.assertRaises(SystemExit):
                    module.main()
                self.assertFalse((root / "config/local").exists())

    def test_property_injection_rejected(self):
        bad = dict(CONNECTION, benchmark_properties={"spark.executor.instances": "2\nvalidation.enabled=true"})
        with self.assertRaises(ValueError):
            module.render(bad)


class InfrastructureWrapperTest(unittest.TestCase):
    def setup_root(self, directory):
        root = Path(directory)
        (root / "scripts/infra").mkdir(parents=True)
        shutil.copy2(Path(__file__).resolve().parents[2] / "scripts/infra/eks-infra", root / "scripts/infra/eks-infra")
        variables = root / "infrastructure/eks/local"
        (variables / "tests").mkdir(parents=True)
        (variables / "personal.tfvars").write_text('account_id = "111122223333"\n')
        (variables / "tests/sort-small.tfvars").write_text('node_count = 2\n')
        fake = root / "fake-terraform"
        fake.write_text("#!/usr/bin/env python3\nimport json,os,sys\nfrom pathlib import Path\np=Path(os.environ['CALL_LOG'])\nwith p.open('a') as f:f.write(json.dumps({'args':sys.argv[1:],'workspace':os.environ.get('TF_WORKSPACE')})+'\\n')\nif 'list' in sys.argv:print('  default\\n* personal')\nif 'plan' in sys.argv:\n for a in sys.argv:\n  if a.startswith('-out='):Path(a[5:]).write_text('mock plan')\n")
        fake.chmod(0o755)
        return root, dict(os.environ, TERRAFORM_BIN=str(fake), CALL_LOG=str(root / "calls.jsonl"))

    def invoke(self, root, env, *args):
        return subprocess.run([str(root / "scripts/infra/eks-infra"), *args], env=env, text=True, capture_output=True)

    def test_plan_and_apply_pin_account_workspace_and_matching_test(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self.setup_root(tmp)
            result = self.invoke(root, env, "personal", "plan", "sort-small")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            calls = [json.loads(s) for s in (root / "calls.jsonl").read_text().splitlines()]
            plan = calls[-1]
            self.assertEqual(plan["workspace"], "personal")
            self.assertIn("-var=test_name=sort-small", plan["args"])
            self.assertIn("-var=environment=personal", plan["args"])
            self.assertIn("-var-file=" + str(root / "infrastructure/eks/local/tests/sort-small.tfvars"), plan["args"])
            self.assertEqual((root / "build/eks/personal-sort-small.tfplan").stat().st_mode & 0o777, 0o600)
            result = self.invoke(root, env, "personal", "apply", "sort-small")
            self.assertEqual(result.returncode, 0, result.stderr)
            result = self.invoke(root, env, "personal", "apply")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("plan baseline first", result.stderr)

    def test_comparison_smoke_test_label_is_accepted(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self.setup_root(tmp)
            (root / "infrastructure/eks/local/tests/engine-comparison-smoke.tfvars").write_text("node_count = 1\n")
            result = self.invoke(root, env, "personal", "plan", "engine-comparison-smoke")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_missing_workspace_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self.setup_root(tmp)
            result = self.invoke(root, env, "corporate", "output")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("corporate init first", result.stderr)

    def test_invalid_environment_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self.setup_root(tmp)
            self.assertNotEqual(self.invoke(root, env, "../personal", "init").returncode, 0)


if __name__ == "__main__":
    unittest.main()

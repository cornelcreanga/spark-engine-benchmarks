#!/usr/bin/env python3
"""Render runner settings from Terraform outputs; optionally bootstrap declarative K8s resources."""
import argparse
import json
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[2]


def render(connection):
    """No AWS calls: Terraform outputs contain no credentials."""
    settings = {
        "config.parent": "../deployments/kubernetes/eks.properties",
        "k8s.context": connection["context"],
        "k8s.namespace": connection["namespace"],
        "image.registry": connection["registry"],
        "image.platform": connection["image_platform"],
        "s3.region": connection["region"],
        "catalog.warehouse": connection["warehouse"],
        "catalog.service.storageClass": "spark-bench-gp3",
        "k8s.serviceAccount.annotation.eks.amazonaws.com/role-arn": connection["pod_role_arn"],
    }
    settings.update(connection["benchmark_properties"])
    catalog = connection.get("catalog", {})
    if catalog.get("backend") == "glue":
        settings.update({
            "catalog.service": "none",
            "catalog.uri": catalog["uri"],
            "catalog.warehouse": connection["warehouse"],
            "catalog.impl": "org.apache.iceberg.aws.glue.GlueCatalog",
            "catalog.property.glue.id": connection["account_id"],
            "catalog.namespace": catalog["namespace"],
            "catalog.tableLocationRoot": connection["warehouse"],
            "quanton.jobsUri": connection["warehouse"].rstrip("/") + "/.sparkbench/jobs",
        })
        settings.pop("catalog.service.storageClass", None)
    settings["benchmark.infrastructure.test"] = connection["test_name"]
    if connection.get("enabled_engines"):
        settings["benchmark.infrastructure.engines"] = ",".join(connection["enabled_engines"])
    for key, value in connection["compute"].items():
        if value is not None:
            settings["benchmark.infrastructure." + key] = ",".join(value) if isinstance(value, list) else str(value)
    # Java properties interpret backslashes; keep output deterministic and single-line.
    if any("\n" in str(v) or "\r" in str(v) for v in settings.values()):
        raise ValueError("Multiline properties are not supported")
    return "# Generated from Terraform outputs; rerun scripts/infra/eks-configure.py after infrastructure changes.\n" + "".join(
        f"{key}={str(value).replace(chr(92), chr(92) * 2)}\n" for key, value in settings.items()
    )



def quanton_values_file(filename):
    """Validate the path only; never parse/copy vendor credential contents."""
    path = Path(filename).expanduser().resolve(strict=True)
    if not path.is_file() or path.is_relative_to(ROOT.resolve()):
        raise ValueError("Keep onehouse-values.yaml outside the project and pass its external path")
    return path


def bootstrap_commands(connection, config, values_file=None):
    """Pure command plan: building this list cannot contact AWS or Kubernetes."""
    context = connection["context"]
    namespace = connection["namespace"]
    aws = ["aws", "--region", connection["region"]]
    kubectl = ["kubectl", "--context", context]
    commands = [
        aws + ["eks", "update-kubeconfig", "--name", connection["cluster_name"], "--alias", context],
        kubectl + ["apply", "-f", str(ROOT / "infrastructure/eks/storage-class.yaml")],
        [str(ROOT / "scripts/bench"), "provision", str(config)],
    ]
    if connection.get("catalog", {}).get("backend") != "glue":
        commands.append(kubectl + ["-n", namespace, "rollout", "status", "deployment/iceberg-rest", "--timeout=900s"])
    quanton = connection.get("quanton", {})
    if quanton.get("enabled"):
        if values_file is None:
            raise ValueError("Quanton bootstrap needs an external Onehouse values file")
        commands.extend([
            ["helm", "upgrade", "--install", "quanton-operator",
             "oci://registry-1.docker.io/onehouseai/quanton-operator",
             "--version", quanton["chart_version"],
             "--namespace", quanton["operator_namespace"], "--create-namespace",
             "--kube-context", context, "--values", str(values_file),
             "--set", "quantonOperator.jobNamespaces={" + namespace + "}",
             "--set", "onehouseConfig.enableAIAgent=" + str(quanton["ai_agent_enabled"]).lower(),
             "--wait", "--timeout", "10m"],
            kubectl + ["wait", "--for=condition=Established",
                       "crd/quantonsparkapplications.quantonsparkoperator.onehouse.ai", "--timeout=120s"],
            kubectl + ["-n", quanton["operator_namespace"], "rollout", "status",
                       "deployment/quanton-controller", "--timeout=600s"],
        ])
    return commands


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("environment")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--bootstrap", action="store_true", help="Configure kubectl/ECR and deploy storage, operators and catalog")
    mode.add_argument("--plan-bootstrap", action="store_true", help="Print bootstrap commands only; do not contact AWS/Kubernetes or read vendor secrets")
    parser.add_argument("--comparison", action="store_true", help="Also write a common OSS/Comet/Quanton comparison overlay (amd64 only)")
    parser.add_argument("--smoke", action="store_true", help="With --comparison, select 1 GiB input and one executor for a single-worker cluster")
    parser.add_argument("--connection-file", type=Path, help="Optional local JSON connection output for offline review instead of querying Terraform state")
    parser.add_argument("--onehouse-values", default=str(Path.home() / "onehouse-values.yaml"), help="External Onehouse values file; used only for Quanton bootstrap")
    args = parser.parse_args()
    if args.smoke and not args.comparison:
        parser.error("--smoke requires --comparison")
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,19}", args.environment):
        parser.error("Invalid environment name")
    if args.bootstrap and args.connection_file:
        parser.error("--connection-file is for offline review only; bootstrap must use applied Terraform outputs")
    connection = (json.loads(args.connection_file.read_text()) if args.connection_file else
                  json.loads(subprocess.check_output([str(ROOT / "scripts/infra/eks-infra"), args.environment, "output"], text=True)))
    if connection["environment"] != args.environment:
        raise SystemExit("Terraform output belongs to a different environment")
    if args.comparison and connection["image_platform"] != "linux/amd64":
        parser.error("The mixed-engine comparison needs amd64 workers for Quanton")
    if args.comparison and not {"oss", "comet", "quanton"}.issubset(set(connection.get("enabled_engines", ["oss", "comet", "quanton"]))):
        parser.error("Enable oss, comet and quanton in the infrastructure test settings before rendering the comparison")
    config = ROOT / "config/local" / f"{args.environment}-eks.properties"
    values = None
    if (args.bootstrap or args.plan_bootstrap) and connection.get("quanton", {}).get("enabled"):
        # Fail locally before any AWS/Kubernetes call if the secret path is unsafe/missing.
        values = quanton_values_file(args.onehouse_values)
    commands = bootstrap_commands(connection, config, values) if (args.bootstrap or args.plan_bootstrap) else []
    if args.plan_bootstrap:
        print(json.dumps({"commands": commands, "ecr_login": "AWS CLI token piped to Docker stdin during bootstrap; no token is generated in this mode"}, indent=2))
        return
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(render(connection))
    print(f"Wrote {config.relative_to(ROOT)}", flush=True)
    if args.comparison:
        suffix = "-smoke" if args.smoke else ""
        comparison = config.with_name(f"{args.environment}-comparison{suffix}.properties")
        size = "1g" if args.smoke else "1t"
        resources = "smoke" if args.smoke else "comparison"
        comparison.write_text(f"config.parent={config.name}\nconfig.workload=../workloads/ocsf-{size}-sort.properties\nconfig.resources=../resources/{resources}\n")
        print(f"Wrote {comparison.relative_to(ROOT)}", flush=True)
    if not args.bootstrap:
        return
    identity = json.loads(subprocess.check_output(["aws", "sts", "get-caller-identity", "--output", "json"], text=True))
    if identity["Account"] != connection["account_id"]:
        raise SystemExit("AWS_PROFILE must resolve to the target account for bootstrap. Use a target-account role profile; Terraform assume_role_arn does not configure the AWS CLI.")
    aws = ["aws", "--region", connection["region"]]
    subprocess.run(commands[0], check=True)
    registry = connection["registry"].rstrip("/")
    # The login token is passed over stdin and is never printed or written to project files.
    token = subprocess.check_output(aws + ["ecr", "get-login-password"])
    subprocess.run(["docker", "login", "--username", "AWS", "--password-stdin", registry], input=token, check=True)
    for command in commands[1:]:
        subprocess.run(command, cwd=ROOT, check=True)
    print("Bootstrap complete. Build/push engine images, then run a smoke benchmark.")


if __name__ == "__main__":
    main()

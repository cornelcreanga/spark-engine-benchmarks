#!/usr/bin/env python3
"""Render comparable engine test plans locally. Never provisions, uploads images, or runs jobs."""
import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess

ROOT = Path(__file__).resolve().parents[2]


def gib(value):
    match = re.fullmatch(r"([0-9.]+)([gGmMkK])(?:[iI]?[bB])?", value)
    if not match:
        raise ValueError(f"Unsupported memory size: {value}")
    return float(match[1]) * {"g": 1, "m": 1 / 1024, "k": 1 / 1024**2}[match[2].lower()]


def resources(spec):
    driver, executor, conf = spec["driver"], spec["executor"], spec["sparkConf"]
    offheap = gib(conf["spark.memory.offHeap.size"]) if conf.get("spark.memory.offHeap.enabled", "false").lower() == "true" else 0
    return {
        "driverCores": driver["cores"],
        "driverContainerGiB": gib(driver["memory"]) + gib(driver["memoryOverhead"]),
        "executorInstances": executor["instances"],
        "executorCores": executor["cores"],
        "executorContainerGiB": gib(executor["memory"]) + offheap + gib(executor["memoryOverhead"]),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", nargs="?", default="config/deployments/kubernetes/eks-comparison.properties")
    parser.add_argument("--engine", action="append", choices=["oss", "comet", "quanton"], help="Repeat to select engines; default OSS, Comet, Quanton")
    parser.add_argument("--smoke", action="store_true", help="Explicitly select the 1 GiB workload and smoke resource preset")
    parser.add_argument("--strategy", choices=["sort", "binpack", "both"], default="sort")
    parser.add_argument("--output", type=Path, default=Path("build/eks-comparison-plans"))
    args = parser.parse_args()
    config = Path(args.config).resolve()
    if not config.is_file():
        parser.error(f"Missing configuration: {config}")
    engines = list(dict.fromkeys(args.engine or ["oss", "comet", "quanton"]))
    profile_dir = "config/engines"
    strategies = ["sort", "binpack"] if args.strategy == "both" else [args.strategy]
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    subprocess.run([str(ROOT / "gradlew"), ":runner:installDist", ":jobs-spark40:jar", ":jobs-spark35:jar"], cwd=ROOT, check=True)
    runner = ROOT / "runner/build/install/runner/bin/runner"
    cases = []
    baseline_resources = None
    for strategy in strategies:
        profiles = [f"{profile_dir}/{engine}.properties" for engine in engines]
        options = ["--strategy", strategy]
        if args.smoke: options += ["--resources", "config/resources/smoke", "--workload", "config/workloads/ocsf-1g-sort.properties"]
        subprocess.run([str(runner), "plan", str(config), *profiles, *options], cwd=ROOT, check=True)
        for engine, profile in zip(engines, profiles):
            source = ROOT / "build/plan" / f"{engine}.json"
            manifest = json.loads(source.read_text())
            spec = manifest["spec"].get("sparkApplicationSpec", manifest["spec"])
            actual_resources = resources(spec)
            if baseline_resources is None:
                baseline_resources = actual_resources
            if actual_resources != baseline_resources:
                raise SystemExit(f"Unequal container resources for {engine}/{strategy}: {actual_resources}; expected {baseline_resources}. Adjust your shared comparison config.")
            case_name = f"{engine}-{strategy}"
            target = output / f"{case_name}.json"
            shutil.copyfile(source, target)
            cases.append({
                "case": case_name, "engine": engine, "strategy": strategy,
                "engineProfile": profile, "manifest": str(target),
                "sparkVersion": spec["sparkVersion"], "image": spec.get("image", "operator-managed"),
                "resources": actual_resources,
                "executorMemory": {
                    "heapGiB": gib(spec["executor"]["memory"]) * (1 - float(spec["sparkConf"].get("spark.quanton.executor.offHeapRatio", 0))),
                    "offHeapGiB": gib(spec["sparkConf"]["spark.memory.offHeap.size"]) if spec["sparkConf"].get("spark.memory.offHeap.enabled", "false").lower() == "true" else gib(spec["executor"]["memory"]) * float(spec["sparkConf"].get("spark.quanton.executor.offHeapRatio", 0)),
                    "overheadGiB": gib(spec["executor"]["memoryOverhead"]),
                },
                "totalExecutorCores": actual_resources["executorInstances"] * actual_resources["executorCores"],
                "totalExecutorGiB": actual_resources["executorInstances"] * actual_resources["executorContainerGiB"],
                "knownLimitation": "Vendor image and bundled Iceberg are operator-managed; validate native execution on the live smoke run." if engine == "quanton" else None,
            })
    shutil.copyfile(ROOT / "build/infrastructure/cluster.json", output / "infrastructure.json")
    report = {"mode": "offline-plan-only", "config": str(config), "cases": cases}
    (output / "matrix.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"Prepared {len(cases)} engine/strategy cases in {output}; no AWS or Kubernetes calls.")


if __name__ == "__main__":
    main()

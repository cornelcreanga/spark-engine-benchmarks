#!/usr/bin/env python3
"""Record Kubernetes CPU and memory working-set samples locally; no AWS SDK required."""
import argparse
import csv
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import re
import signal
import statistics
import subprocess
import threading
import time
import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))
import importlib.util
_detailed_spec = importlib.util.spec_from_file_location("monitor_detailed", Path(__file__).with_name("monitor-detailed.py"))
_detailed_module = importlib.util.module_from_spec(_detailed_spec)
_detailed_spec.loader.exec_module(_detailed_module)
_sampler_spec = importlib.util.spec_from_file_location("executor_sampling", Path(__file__).with_name("sample-executors.py"))
_sampler_module = importlib.util.module_from_spec(_sampler_spec)
_sampler_spec.loader.exec_module(_sampler_module)

UNITS = {"": 1, "n": 1e-9, "u": 1e-6, "m": .001,
         **{k: 1000**i for i, k in enumerate("kMGTPE", 1)},
         **{k + "i": 1024**i for i, k in enumerate("KMGTPE", 1)}}
FIELDS = ["observedAt", "metricTimestamp", "window", "fresh", "kind", "node", "namespace", "pod", "role", "container", "cpuCores", "cpuPercentOfAllocatable", "cpuPercentOfRequest", "cpuPercentOfLimit", "memoryWorkingSetBytes", "memoryPercentOfAllocatable", "memoryPercentOfLimit"]


def quantity(value):
    match = re.fullmatch(r"([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)([a-zA-Z]*)", str(value))
    if not match or match[2] not in UNITS:
        raise ValueError(f"Unsupported Kubernetes quantity: {value}")
    return float(Decimal(match[1]) * Decimal(str(UNITS[match[2]])))


def percent(value, denominator):
    return value / denominator * 100 if denominator else None


def iso_now():
    return datetime.now(timezone.utc).isoformat()


def identities(pods, application):
    selected = {p["metadata"]["name"] for p in pods if p["metadata"].get("labels", {}).get("sparkoperator.k8s.io/app-name") == application or p["metadata"].get("labels", {}).get("spark-app-name") == application}
    selectors = {p["metadata"].get("labels", {}).get("spark-app-selector") for p in pods if p["metadata"]["name"] in selected} - {None}
    return {p["metadata"]["name"]: p for p in pods if not application or p["metadata"]["name"] in selected or p["metadata"].get("labels", {}).get("spark-app-selector") in selectors}


def rows_from_sample(sample, application, max_age):
    nodes = {n["metadata"]["name"]: n["status"] for n in sample["nodes"]["items"]}
    pods = identities(sample["pods"]["items"], application)
    observed = datetime.fromisoformat(sample["observedAt"])
    rows = []
    for kind, metrics in [("node", sample["nodeMetrics"]), ("container", sample["podMetrics"])]:
        for metric in metrics["items"]:
            name = metric["metadata"]["name"]
            if kind == "container" and name not in pods:
                continue
            timestamp = metric["timestamp"]
            age = (observed - datetime.fromisoformat(timestamp.replace("Z", "+00:00"))).total_seconds()
            base = {"observedAt": sample["observedAt"], "metricTimestamp": timestamp, "window": metric["window"], "fresh": -5 <= age <= max_age, "kind": kind}
            if kind == "node":
                usage, allocatable = metric["usage"], nodes.get(name, {}).get("allocatable", {})
                cpu, memory = quantity(usage["cpu"]), quantity(usage["memory"])
                rows.append({**base, "node": name, "cpuCores": cpu, "cpuPercentOfAllocatable": percent(cpu, quantity(allocatable.get("cpu", "0"))), "memoryWorkingSetBytes": memory, "memoryPercentOfAllocatable": percent(memory, quantity(allocatable.get("memory", "0")))})
            else:
                pod = pods[name]
                containers = {c["name"]: c.get("resources", {}) for c in pod["spec"]["containers"]}
                for container in metric["containers"]:
                    resources = containers.get(container["name"], {})
                    limits, requests = resources.get("limits", {}), resources.get("requests", {})
                    cpu, memory = quantity(container["usage"]["cpu"]), quantity(container["usage"]["memory"])
                    labels = pod["metadata"].get("labels", {})
                    rows.append({**base, "node": pod["spec"].get("nodeName"), "namespace": metric["metadata"]["namespace"], "pod": name, "role": labels.get("spark-role", labels.get("benchmark-role", "other")), "container": container["name"], "cpuCores": cpu, "cpuPercentOfRequest": percent(cpu, quantity(requests.get("cpu", "0"))), "cpuPercentOfLimit": percent(cpu, quantity(limits.get("cpu", "0"))), "memoryWorkingSetBytes": memory, "memoryPercentOfLimit": percent(memory, quantity(limits.get("memory", "0")))})
    return rows


def summarize(rows, errors, application=""):
    groups, seen = {}, set()
    for row in rows:
        key = (row["kind"], row.get("node"), row.get("namespace"), row.get("pod"), row.get("container"))
        unique = (*key, row["metricTimestamp"])
        if not row["fresh"] or unique in seen:
            continue
        seen.add(unique)
        groups.setdefault(key, []).append(row)
    result = []
    for values in groups.values():
        first = values[0]
        result.append({**{k: first[k] for k in ["kind", "node", "namespace", "pod", "role", "container"] if k in first}, "uniqueSamples": len(values), "firstMetricTimestamp": first["metricTimestamp"], "lastMetricTimestamp": values[-1]["metricTimestamp"], "averageCpuCores": statistics.mean(v["cpuCores"] for v in values), "maxCpuCores": max(v["cpuCores"] for v in values), "maxMemoryWorkingSetBytes": max(v["memoryWorkingSetBytes"] for v in values)})
    missing_containers = bool(application) and not any(r["kind"] == "container" for r in result)
    return {"status": "ok" if result and not errors and not missing_containers else "partial" if result else "unavailable", "application": application or None, "applicationContainerMetricsMissing": missing_containers, "errorCount": errors, "resources": result, "notes": "CPU is the metrics API window average; summary averages are means of sampled windows, not integrated CPU seconds. Memory is sampled working set, including native memory. Maxima are sampled, not instantaneous process peaks. Node usage includes other workloads. No disk/network metrics. Duplicate/stale timestamps are excluded from summaries; missing metrics are never reported as zero."}


def safe_pods(document):
    # Persist identity and resource settings only: never save env values, Secret references or volumes.
    return {"items": [{"metadata": {"name": p["metadata"]["name"], "namespace": p["metadata"]["namespace"], "labels": p["metadata"].get("labels", {})}, "spec": {"nodeName": p["spec"].get("nodeName"), "containers": [{"name": c["name"], "resources": c.get("resources", {})} for c in p["spec"]["containers"]]}, "status": {"phase": p.get("status", {}).get("phase")}} for p in document["items"]]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--namespace", default="spark-bench")
    parser.add_argument("--application", default="", help="Actual Spark child application name; omitted means all namespace pods")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--interval", type=float, default=15)
    parser.add_argument("--duration", type=float, help="Optional bounded collection for manual checks")
    parser.add_argument("--stop-file", type=Path, help="Stop after the current sample when this file exists")
    parser.add_argument("--detailed", choices=["true", "false"], default="false")
    parser.add_argument("--executor-sampling", choices=["true", "false"], default="false")
    parser.add_argument("--sampling-wall-seconds", type=int, default=60)
    parser.add_argument("--sampling-wall-period", type=int, default=120)
    parser.add_argument("--sampling-wall-windows", type=int, default=4)
    args = parser.parse_args()
    if args.interval < 1 or (args.duration is not None and args.duration <= 0):
        parser.error("interval must be at least 1 second and duration must be positive")
    args.output.mkdir(parents=True, exist_ok=True)
    stopped = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stopped.set())
    signal.signal(signal.SIGINT, lambda *_: stopped.set())
    started, all_rows, errors = time.monotonic(), [], 0
    command = ["kubectl", "--context", args.context, "--request-timeout=10s"]

    sampler = None
    if args.executor_sampling == "true":
        try:
            sampler = _sampler_module.Sampler(args.output, command, args.namespace, wall_seconds=args.sampling_wall_seconds, wall_period=args.sampling_wall_period, max_windows=args.sampling_wall_windows)
        except Exception as exc:
            sampling_directory = args.output / "executor-sampling"
            sampling_directory.mkdir(parents=True, exist_ok=True)
            (sampling_directory / "summary.json").write_text(json.dumps(dict(status="unavailable", errors=1, startupError=str(exc)), indent=2) + "\n")
    detailed = _detailed_module.Detailed(args.output, command, args.namespace) if args.detailed == "true" else None

    def get(*parts):
        completed = subprocess.run(command + list(parts), capture_output=True, text=True, timeout=15)
        if completed.returncode:
            raise RuntimeError(completed.stderr.strip())
        return json.loads(completed.stdout)

    with (args.output / "samples.jsonl").open("a", buffering=1) as raw, (args.output / "utilization.csv").open("w", newline="", buffering=1) as csvfile, (args.output / "errors.jsonl").open("a", buffering=1) as errorfile:
        writer = csv.DictWriter(csvfile, fieldnames=FIELDS)
        writer.writeheader()
        try:
            while not stopped.is_set() and not (args.stop_file and args.stop_file.exists()):
                tick = time.monotonic()
                sample = {"observedAt": iso_now(), **{key: {"items": []} for key in ["nodes", "pods", "nodeMetrics", "podMetrics"]}}
                # Independent sources: a pod-metrics failure must not discard healthy node samples.
                for key, parts in {
                    "nodeMetrics": ["get", "--raw", "/apis/metrics.k8s.io/v1beta1/nodes"],
                    "podMetrics": ["get", "--raw", f"/apis/metrics.k8s.io/v1beta1/namespaces/{args.namespace}/pods"],
                    "nodes": ["get", "nodes", "-o", "json"],
                    "pods": ["-n", args.namespace, "get", "pods", "-o", "json"],
                }.items():
                    if stopped.is_set():
                        break
                    try:
                        value = get(*parts)
                        sample[key] = safe_pods(value) if key == "pods" else {"items": [{"metadata": {"name": n["metadata"]["name"]}, "status": {"allocatable": n["status"].get("allocatable", {}), "capacity": n["status"].get("capacity", {})}} for n in value["items"]]} if key == "nodes" else value
                    except Exception as exc:
                        errors += 1
                        sample[key] = {"items": []}
                        errorfile.write(json.dumps({"observedAt": iso_now(), "source": key, "error": str(exc)}) + "\n")
                if sampler and not stopped.is_set():
                    sampler.offer(identities(sample["pods"]["items"], args.application))
                if detailed and not stopped.is_set():
                    try:
                        exporters = get("-n", args.namespace, "get", "pods", "-l", "app in (benchmark-node-exporter,benchmark-nvme-metrics)", "-o", "json")["items"]
                        if not stopped.is_set():
                            detailed.collect(sample["nodes"]["items"], identities(sample["pods"]["items"], args.application), exporters)
                    except Exception as exc:
                        errors += 1
                        errorfile.write(json.dumps({"observedAt": iso_now(), "source": "detailed", "error": str(exc)}) + "\n")
                raw.write(json.dumps(sample) + "\n")
                try:
                    rows = rows_from_sample(sample, args.application, max(60, args.interval * 3))
                except Exception as exc:
                    errors += 1
                    errorfile.write(json.dumps({"observedAt": iso_now(), "source": "normalization", "error": str(exc)}) + "\n")
                    rows = []
                writer.writerows(rows)
                all_rows.extend(rows)
                (args.output / "summary.json").write_text(json.dumps(summarize(all_rows, errors, args.application), indent=2) + "\n")
                if args.duration is not None and time.monotonic() - started >= args.duration:
                    break
                delay = args.interval - (time.monotonic() - tick)
                if args.duration is not None:
                    delay = min(delay, args.duration - (time.monotonic() - started))
                stopped.wait(max(0, delay))
        finally:
            if sampler:
                sampler.close()
            (args.output / "summary.json").write_text(json.dumps(summarize(all_rows, errors, args.application), indent=2) + "\n")


if __name__ == "__main__":
    main()

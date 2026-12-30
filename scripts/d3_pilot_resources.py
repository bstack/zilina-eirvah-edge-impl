"""Authenticated resource capture; kubelet fallback when metrics-server is absent."""

from __future__ import annotations

import json
from urllib.parse import quote

from e0_capture import Cluster
from study_resources import Sampler, kube_sample


def kubelet_sample(binding: dict) -> dict:
    cluster = Cluster(**binding)
    pods = json.loads(cluster.run("get", "pods", "-o", "json"))["items"]
    wanted = {p["metadata"]["uid"]: p for p in pods if p.get("spec", {}).get("nodeName")}
    values = []
    for node in sorted({p["spec"]["nodeName"] for p in wanted.values()}):
        summary = json.loads(
            cluster.run(
                "get", "--raw", "/api/v1/nodes/" + quote(node, safe="") + "/proxy/stats/summary"
            )
        )
        for pod in summary.get("pods", []):
            ref = pod.get("podRef", {})
            source = wanted.get(ref.get("uid"))
            if source is None or ref.get("namespace") != binding["namespace"]:
                continue
            for container in pod.get("containers", []):
                cpu, memory = container.get("cpu", {}), container.get("memory", {})
                if "usageNanoCores" not in cpu or "workingSetBytes" not in memory:
                    continue
                values.append(
                    {
                        "pod": ref["name"],
                        "uid": ref["uid"],
                        "node": node,
                        "container": container["name"],
                        "cpu_cores": cpu["usageNanoCores"] / 1e9,
                        "cpu_usage_core_ns": cpu.get("usageCoreNanoSeconds"),
                        "memory_bytes": memory["workingSetBytes"],
                        "server_timestamp": cpu.get("time"),
                        "memory_timestamp": memory.get("time"),
                        "containers": source.get("status", {}).get("containerStatuses", []),
                    }
                )
    expected = {
        (p["metadata"]["uid"], c["name"]) for p in wanted.values() for c in p["spec"]["containers"]
    }
    observed = {(v["uid"], v["container"]) for v in values}
    return {
        "backend": "kubelet-summary",
        "binding": binding,
        "status": "ok" if values else "missing",
        "values": values,
        "missing_pods": sorted({uid for uid, name in expected - observed}),
        "note": "Authenticated Kubernetes node proxy; working-set memory and kubelet CPU interval, not requested resources",
    }


def sample_binding(binding: dict) -> dict:
    try:
        primary = kube_sample(binding)
    except Exception:
        return kubelet_sample(binding)
    if primary.get("status") == "ok" and not primary.get("missing_pods"):
        return primary
    # Metrics-server can lag newly scaled workers even when its API succeeds.
    # Retain both sources and never fill missing usage with invented zeroes.
    try:
        fallback = kubelet_sample(binding)
    except Exception as error:
        return {**primary, "kubelet_fallback_error": type(error).__name__}
    if len(fallback.get("values", [])) > len(primary.get("values", [])):
        return {**fallback, "metrics_server_sample": primary}
    return {**primary, "kubelet_fallback_sample": fallback}


class PilotSampler(Sampler):
    def _capture(self, function, target):
        return super()._capture(sample_binding if function is kube_sample else function, target)

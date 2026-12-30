"""Conservative request-based E1 admission check; the Kubernetes scheduler remains authoritative."""

from __future__ import annotations

from study_resources import quantity

WORKER_RESOURCES = {
    "requests": {"cpu": "1", "memory": "2Gi"},
    "limits": {"cpu": "1", "memory": "2Gi"},
}
HEADROOM = {"cpu": 0.25, "memory": 512 * 1024**2}
MAX_WORKERS = 3


def pod_requests(spec):
    """Kubernetes effective requests, including restartable init sidecars and overhead."""

    def amounts(container):
        requests = container.get("resources", {}).get("requests", {})
        return {key: quantity(requests.get(key, "0"), key) for key in HEADROOM}

    total = {key: sum(amounts(c)[key] for c in spec.get("containers", [])) for key in HEADROOM}
    sidecars = dict.fromkeys(HEADROOM, 0.0)
    peak = dict.fromkeys(HEADROOM, 0.0)
    for init in spec.get("initContainers", []):
        amount = amounts(init)
        for key in HEADROOM:
            if init.get("restartPolicy") == "Always":
                sidecars[key] += amount[key]
                peak[key] = max(peak[key], sidecars[key])
            else:
                peak[key] = max(peak[key], sidecars[key] + amount[key])
    return {
        key: max(total[key] + sidecars[key], peak[key])
        + quantity(spec.get("overhead", {}).get(key, "0"), key)
        for key in HEADROOM
    }


def assess_capacity(nodes, pods, *, namespace, owner):
    """Reserve three workers and the fixture broker on ready, untainted Linux workers.

    This is a conservative capacity gate, not a reservation or performance result.
    Other pending work prevents a positive result because it may claim the same space.
    """
    available = {}
    for node in nodes:
        metadata, status = node["metadata"], node.get("status", {})
        labels = metadata.get("labels", {})
        conditions = {c["type"]: c["status"] for c in status.get("conditions", [])}
        if (
            node.get("spec", {}).get("unschedulable")
            or any(
                t["effect"] in {"NoSchedule", "NoExecute"}
                for t in node.get("spec", {}).get("taints", [])
            )
            or any(
                key in labels
                for key in (
                    "node-role.kubernetes.io/control-plane",
                    "node-role.kubernetes.io/master",
                )
            )
            or labels.get("kubernetes.io/os") != "linux"
            or labels.get("kubernetes.io/arch") != "amd64"
            or conditions.get("Ready") != "True"
            or any(
                conditions.get(key) == "True"
                for key in ("MemoryPressure", "DiskPressure", "PIDPressure")
            )
        ):
            continue
        allocatable = status.get("allocatable", {})
        available[metadata["name"]] = {
            key: quantity(allocatable.get(key, "0"), key) - HEADROOM[key] for key in HEADROOM
        }
        available[metadata["name"]]["pods"] = int(allocatable.get("pods", "0"))
    pending = []
    for pod in pods:
        if pod.get("status", {}).get("phase") in {"Succeeded", "Failed"}:
            continue
        metadata, spec = pod["metadata"], pod["spec"]
        if metadata.get("namespace") == namespace and all(
            metadata.get("labels", {}).get(k) == v for k, v in owner.items()
        ):
            continue
        node = spec.get("nodeName")
        if not node:
            pending.append(metadata["name"])
        elif node in available:
            amounts = pod_requests(spec)
            for key, amount in amounts.items():
                available[node][key] -= amount
            available[node]["pods"] -= 1
    report = {
        "status": "fail",
        "scope": "request_based_capacity_snapshot",
        "headroom_per_node": HEADROOM,
        "available": available,
        "pending_non_fixture_pods": pending,
        "placement": [],
    }
    if pending:
        report["reason"] = "Unscheduled non-fixture pods could consume the same capacity"
        return report
    worker = {key: quantity(WORKER_RESOURCES["requests"][key], key) for key in HEADROOM}
    demands = [("worker-" + str(i + 1), worker) for i in range(MAX_WORKERS)]
    demands.append(("nats", {"cpu": 0.05, "memory": 64 * 1024**2}))

    def place(index, remaining, chosen):
        if index == len(demands):
            return chosen
        name, demand = demands[index]
        for node, capacity in sorted(remaining.items()):
            if capacity["pods"] < 1 or any(capacity[k] < v for k, v in demand.items()):
                continue
            after = {n: dict(v) for n, v in remaining.items()}
            after[node]["pods"] -= 1
            for key, value in demand.items():
                after[node][key] -= value
            result = place(index + 1, after, [*chosen, {"pod": name, "node": node}])
            if result is not None:
                return result
        return None

    placement = place(0, available, [])
    if placement is None:
        report["reason"] = (
            "Three benchmark workers and NATS do not fit with existing requests and headroom"
        )
    else:
        report.update(status="pass", placement=placement)
    return report

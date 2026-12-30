"""Request-based admission checks use the proposed two-worker topology, not host totals."""

import copy

import pytest
from azure_capture_capacity import assess_capacity, pod_requests

OWNER = {"eirvah.uniza/campaign": "owned"}
NAMESPACE = "eirvah-d3-e1"


def node(name, cpu="4", memory="16Gi", *, control=False):
    labels = {"kubernetes.io/os": "linux", "kubernetes.io/arch": "amd64"}
    if control:
        labels["node-role.kubernetes.io/control-plane"] = "true"
    return {
        "metadata": {"name": name, "labels": labels},
        "spec": {},
        "status": {
            "allocatable": {"cpu": cpu, "memory": memory, "pods": "110"},
            "conditions": [{"type": "Ready", "status": "True"}],
        },
    }


def pod(name, host, cpu="300m", memory="1Gi", **metadata):
    return {
        "metadata": {"name": name, "namespace": "baseline", **metadata},
        "spec": {
            "nodeName": host,
            "containers": [{"resources": {"requests": {"cpu": cpu, "memory": memory}}}],
        },
        "status": {"phase": "Running"},
    }


def assess(nodes, pods=()):
    return assess_capacity(nodes, pods, namespace=NAMESPACE, owner=OWNER)


def test_two_larger_workers_fit_three_full_vcpu_workers_without_control_plane():
    nodes = [node("control", control=True), node("worker-1"), node("worker-2")]
    pods = [pod("baseline-1", "worker-1"), pod("baseline-2", "worker-2")]

    report = assess(nodes, pods)

    assert report["status"] == "pass"
    assert len(report["placement"]) == 4
    assert {p["node"] for p in report["placement"]} <= {"worker-1", "worker-2"}
    assert report["scope"] == "request_based_capacity_snapshot"


def test_reduced_workers_cannot_fit_three_full_vcpu_replicas_despite_aggregate_cpu():
    nodes = [node("worker-1", "2", "8Gi"), node("worker-2", "2", "8Gi")]
    pods = [pod("baseline-1", "worker-1"), pod("baseline-2", "worker-2")]

    report = assess(nodes, pods)

    assert report["status"] == "fail"
    assert report["placement"] == []


@pytest.mark.parametrize("constraint", ["memory", "cpu", "pods"])
def test_capacity_refuses_per_node_resource_exhaustion(constraint):
    nodes = [node("worker-1"), node("worker-2")]
    for value in nodes:
        value["status"]["allocatable"][constraint] = {"cpu": "900m", "memory": "2Gi", "pods": "1"}[
            constraint
        ]

    report = assess(nodes)

    assert report["status"] == "fail"


@pytest.mark.parametrize("condition", ["taint", "cordon", "not-ready", "pressure", "control-plane"])
def test_capacity_excludes_unavailable_or_reserved_nodes(condition):
    candidate = node("unavailable", "64", "256Gi")
    if condition == "taint":
        candidate["spec"]["taints"] = [{"key": "reserved", "effect": "NoSchedule"}]
    elif condition == "cordon":
        candidate["spec"]["unschedulable"] = True
    elif condition == "not-ready":
        candidate["status"]["conditions"][0]["status"] = "False"
    elif condition == "pressure":
        candidate["status"]["conditions"].append({"type": "MemoryPressure", "status": "True"})
    else:
        candidate["metadata"]["labels"]["node-role.kubernetes.io/control-plane"] = "true"

    report = assess([candidate])

    assert report["status"] == "fail"
    assert report["available"] == {}


def test_capacity_blocks_other_pending_work_instead_of_claiming_its_space():
    pending = pod("pending-production", None)
    pending["spec"].pop("nodeName")

    report = assess([node("worker-1"), node("worker-2")], [pending])

    assert report["status"] == "fail"
    assert report["pending_non_fixture_pods"] == ["pending-production"]


def test_capacity_replaces_only_the_current_owned_fixture_requests():
    nodes = [node("worker-1"), node("worker-2")]
    existing = pod("owned-worker", "worker-1", "4", "16Gi", namespace=NAMESPACE, labels=OWNER)
    foreign = copy.deepcopy(existing)
    foreign["metadata"]["labels"] = {"eirvah.uniza/campaign": "foreign"}

    own = assess(nodes, [existing])
    other = assess(nodes, [foreign])

    assert own["status"] == "pass"
    assert own["available"]["worker-1"]["cpu"] == 3.75
    assert other["available"]["worker-1"]["cpu"] < 0
    assert all(p["node"] == "worker-2" for p in other["placement"])


def test_effective_requests_include_init_sidecar_and_pod_overhead():
    spec = {
        "containers": [{"resources": {"requests": {"cpu": "1", "memory": "1Gi"}}}],
        "initContainers": [
            {
                "restartPolicy": "Always",
                "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}},
            },
            {"resources": {"requests": {"cpu": "2", "memory": "2Gi"}}},
        ],
        "overhead": {"cpu": "50m", "memory": "32Mi"},
    }

    result = pod_requests(spec)

    assert result["cpu"] == pytest.approx(2.15)
    assert result["memory"] == (2048 + 128 + 32) * 1024**2

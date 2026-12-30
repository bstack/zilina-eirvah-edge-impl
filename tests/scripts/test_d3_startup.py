"""Read-only startup admission before pilot/campaign measurement baselines."""

from __future__ import annotations

import copy
import json

import pytest
from d3_pilot import wait_decision_agent_ready

START = "2026-12-30T15:00:00Z"
READY = {"event": "decision_agent_ready", "timestamp": "2026-12-30T15:00:01Z"}


def pod():
    return {
        "metadata": {"name": "decision-agent-abc", "uid": "pod-uid"},
        "status": {
            "phase": "Running",
            "containerStatuses": [
                {
                    "name": "decision-agent-stub",
                    "ready": True,
                    "restartCount": 0,
                    "containerID": "containerd://current",
                    "state": {"running": {"startedAt": START}},
                }
            ],
        },
    }


@pytest.fixture
def clock(monkeypatch):
    now = [0.0]
    monkeypatch.setattr("d3_pilot.time.monotonic", lambda: now[0])
    monkeypatch.setattr("d3_pilot.time.sleep", lambda seconds: now.__setitem__(0, now[0] + seconds))
    return now


class Cluster:
    def __init__(self, rows):
        self.rows, self.polls, self.calls = rows, 0, []

    def run(self, *args, **kwargs):
        self.calls.append(args)
        assert 0 < kwargs["timeout"] <= 15
        if args[:2] == ("get", "pods"):
            self.current = self.rows[min(self.polls, len(self.rows) - 1)]
            self.polls += 1
            return json.dumps({"items": self.current[0]})
        assert args[:2] == ("logs", "decision-agent-abc"), "No mutating command permitted"
        assert "--previous=false" in args
        assert (
            "--since-time="
            + self.current[0][0]["status"]["containerStatuses"][0]["state"]["running"]["startedAt"]
            in args
        )
        return self.current[1]


def test_pod_available_before_initial_amqp_connection_waits_for_current_ready_event(clock):
    cluster = Cluster(
        [
            ([pod()], "AMQP connection attempt"),
            ([pod()], json.dumps(READY)),
            ([pod()], json.dumps(READY)),
        ]
    )

    receipt = wait_decision_agent_ready(cluster, timeout_s=10)

    assert cluster.polls == 3
    assert clock[0] == 4
    assert receipt["pod_uid"] == "pod-uid"
    assert receipt["container_id"] == "containerd://current"
    assert receipt["ready_event_at"] == READY["timestamp"]
    assert receipt["stable_observations"] == 2
    assert receipt["status"] == "pass"


@pytest.mark.parametrize(
    "damage",
    [
        "missing-event",
        "old-event",
        "unstructured",
        "no-zone",
        "duplicate-pods",
        "terminating",
        "pending",
        "not-ready",
    ],
)
def test_startup_without_current_unambiguous_broker_readiness_times_out(clock, damage):
    pods, event = [pod()], dict(READY)
    if damage == "missing-event":
        event["event"] = "amqp_connecting"
    elif damage == "old-event":
        event["timestamp"] = "2026-12-30T14:59:59Z"
    elif damage == "no-zone":
        event["timestamp"] = "2026-12-30T15:00:01"
    elif damage == "duplicate-pods":
        pods.append(copy.deepcopy(pods[0]))
    elif damage == "terminating":
        pods[0]["metadata"]["deletionTimestamp"] = START
    elif damage == "pending":
        pods[0]["status"]["phase"] = "Pending"
    elif damage == "not-ready":
        pods[0]["status"]["containerStatuses"][0]["ready"] = False
    logs = "decision_agent_ready" if damage == "unstructured" else json.dumps(event)
    cluster = Cluster([(pods, logs)])

    with pytest.raises(TimeoutError, match="broker-ready"):
        wait_decision_agent_ready(cluster, timeout_s=6)

    assert clock[0] == 6
    assert cluster.polls == 3


@pytest.mark.parametrize("changed", ["pod", "container"])
def test_replacement_during_startup_requires_new_stable_identity(clock, changed):
    first, second = pod(), pod()
    if changed == "pod":
        second["metadata"]["uid"] = "replacement-uid"
    else:
        current = second["status"]["containerStatuses"][0]
        current.update(containerID="containerd://replacement", restartCount=1)
    cluster = Cluster(
        [([first], json.dumps(READY)), ([second], json.dumps(READY)), ([second], json.dumps(READY))]
    )

    receipt = wait_decision_agent_ready(cluster, timeout_s=10)

    assert cluster.polls == 3
    assert receipt["pod_uid"] == second["metadata"]["uid"]
    assert receipt["restart_count"] == second["status"]["containerStatuses"][0]["restartCount"]


def test_preflight_retains_startup_proof_after_validating_both_cluster_targets(monkeypatch):
    import d3_pilot

    cfg = d3_pilot.configuration(True)
    validated = []
    receipt = {"status": "pass", "pod_uid": "current", "ready_event_at": READY["timestamp"]}

    class Inventory:
        def __init__(self, context, namespace):
            self.context, self.namespace = context, namespace

        def run(self, *args):
            if args[:2] == ("config", "view"):
                return "https://127.0.0.1:1234"
            if args[:2] == ("get", "nodes"):
                return json.dumps({"items": [{"metadata": {"name": "node", "uid": "node-uid"}}]})
            if args[:2] == ("get", "namespace"):
                return json.dumps({"metadata": {"uid": self.namespace}})
            assert args[:2] == ("get", "deployments")
            return json.dumps(
                {
                    "items": [
                        {
                            "metadata": {"name": "decision-agent-stub"},
                            "spec": {"replicas": 1},
                            "status": {"availableReplicas": 1},
                        }
                    ]
                }
            )

    def ready(cluster):
        assert validated == ["edge", "cloud"]
        assert cluster.context == cfg["bindings"]["edge"]["context"]
        return receipt

    monkeypatch.setattr(d3_pilot, "Cluster", Inventory)
    monkeypatch.setattr(d3_pilot, "validate_target", lambda cfg, zone, *a: validated.append(zone))
    monkeypatch.setattr(d3_pilot, "wait_decision_agent_ready", ready)

    result = d3_pilot.preflight(cfg)

    assert result["edge"]["decision_agent_startup"] is receipt


def test_previous_container_ready_event_cannot_qualify_a_restarted_container(clock):
    replacement = pod()
    replacement["status"]["containerStatuses"][0].update(
        containerID="containerd://new",
        restartCount=1,
        state={"running": {"startedAt": "2026-12-30T15:00:02Z"}},
    )
    fresh = {"event": "decision_agent_ready", "timestamp": "2026-12-30T15:00:03Z"}
    cluster = Cluster(
        [
            ([replacement], json.dumps(READY)),
            ([replacement], json.dumps(fresh)),
            ([replacement], json.dumps(fresh)),
        ]
    )

    receipt = wait_decision_agent_ready(cluster, timeout_s=10)

    assert cluster.polls == 3
    assert receipt["ready_event_at"] == fresh["timestamp"]
    assert receipt["container_id"] == "containerd://new"


def test_transient_log_query_failure_retries_without_qualifying_startup(clock):
    import subprocess

    class InitiallyUnavailable(Cluster):
        def run(self, *args, **kwargs):
            if args[0] == "logs" and self.polls == 1:
                raise subprocess.CalledProcessError(1, "kubectl")
            return super().run(*args, **kwargs)

    cluster = InitiallyUnavailable([([pod()], json.dumps(READY))])

    receipt = wait_decision_agent_ready(cluster, timeout_s=10)

    assert cluster.polls == 3
    assert receipt["stable_observations"] == 2


def test_failed_startup_stops_pilot_before_journals_workload_or_native_io(monkeypatch, tmp_path):
    import asyncio

    import d3_pilot

    class NoMeasurements:
        def __init__(self, **kwargs):
            pass

        def inventory(self, *args):
            pytest.fail("Measurement baseline cannot start after failed startup")

    def not_ready(cfg):
        raise TimeoutError("Decision agent has not connected")

    monkeypatch.setattr(d3_pilot, "Cluster", NoMeasurements)
    monkeypatch.setattr(d3_pilot, "preflight", not_ready)
    cfg = d3_pilot.configuration(True)

    report = asyncio.run(d3_pilot.execute(cfg, d3_pilot.Profile(), tmp_path / "pilot"))

    assert report["error_type"] == "TimeoutError"
    assert report["status"] != "pass"
    assert report["commands"] == []
    assert report["journal_segments"] == []
    assert "inventory_start" not in report
    assert not (tmp_path / "pilot/resources.jsonl").exists()

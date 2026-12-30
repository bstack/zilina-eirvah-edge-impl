"""Independent C11 checks over bounded two-cluster traffic evidence."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

from eirvah_contracts.actuation import ActuationRequest
from eirvah_contracts.authorization import command_digest
from fault_checks import writer_initiations
from two_cluster_deployment import DEFAULT_CONFIG, load

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "config/architecture/two-cluster-traffic.json"
ROLES = {
    "modbus-simulator": "edge",
    "decision-agent-stub": "edge",
    "actuation-signal-publisher": "edge",
    "uns-contextualizer-orchestrator": "edge",
    "uns-auto-contextualizer": "edge",
    "data-converter": "edge",
    "mqtt-uns-publisher": "edge",
    "broker-link": "cloud",
    "rabbitmq": "cloud",
}


def profile() -> dict[str, Any]:
    data: dict[str, Any] = json.loads(PROFILE.read_text())
    return data


def item(name: str, status: str, reason: str) -> dict[str, Any]:
    return dict(
        rule=name.split(".")[0],
        check=name,
        status=status,
        reason=reason,
        scope=profile()["scope"],
        execution="executed",
        evidence=[],
    )


def mixed(data: dict[str, Any]) -> bool:
    p = profile()
    sent = data["data_inputs"]
    commands = data["mixed_commands"]
    ids = [r["correlation_id"] for r in sent]
    if (
        len(ids) != p["data_count"]
        or len(set(ids)) != len(ids)
        or len(commands) != p["command_count"]
    ):
        return False
    for zone in ("edge", "cloud"):
        seen: dict[str, list[dict[str, Any]]] = {}
        for r in data["observations"][zone]:
            cid = r["payload"].get("eirvah:correlationId")
            if cid in ids:
                seen.setdefault(cid, []).append(r)
        if set(seen) != set(ids):
            return False
        for source in sent:
            if any(
                r["topic"] != p["topic"]
                or r["payload"]["sosa:hasSimpleResult"] != source["payload"]["value"]
                or r["payload"]["eirvah:valueType"] != "int64"
                or r["payload"]["eirvah:quality"] != "good"
                or datetime.fromisoformat(r["payload"]["sosa:resultTime"])
                != datetime.fromisoformat(source["payload"]["source_timestamp"])
                for r in seen[source["correlation_id"]]
            ):
                return False
    events = {r["id"]: r["payload"] for r in data["mixed_source"]["events"]}
    delivered = []
    for zone in ("edge", "cloud"):
        identities = set()
        for row in data["observations"][zone]:
            if (
                row["topic"].endswith("/bottle_inspection")
                and data["load_started_ns"] <= row["received_ns"] <= data["load_finished_ns"]
            ):
                event = json.loads(row["payload"]["sosa:hasSimpleResult"])
                if event.get("inspection_id") in events and events[event["inspection_id"]] == event:
                    identities.add(event["inspection_id"])
        delivered.append(identities)
    if not delivered[0] & delivered[1]:
        return False
    for c in commands:
        request = ActuationRequest.model_validate(c["command"])
        if not (
            data["load_started_ns"] <= c["started_ns"] < data["load_finished_ns"]
            and 0 < c["elapsed_s"] <= p["engineering_reply_limit_s"]
            and c["result"]["decision"] == "approve"
            and c["result"]["correlation_id"] == request.correlation_id
            and c["native"]["state"]["block"]["conveyor"]["setpoint"] / 100
            == request.requested_value
            and len(writer_initiations(dict(writer_journals=[data["writer_journal"]]), request))
            == 1
        ):
            return False
        row = next(r for r in data["writer"]["rows"] if r["command_id"] == request.correlation_id)
        if row["state"] != "completed" or row["digest"] != command_digest(request):
            return False
    return True


def outage(data: dict[str, Any]) -> bool:
    p = profile()
    rows = data["expired_commands"]
    held = data["outage"]
    if (
        len(rows) != p["expired_count"]
        or held["replicas"] != 0
        or held["zone"] != "cloud"
        or held["edge_pending"] < p["expired_count"]
        or held["elapsed_after_ready_s"] > p["drain_s"]
        or any(
            r["messages_ready"] + r["messages_unacknowledged"]
            for q in data["queues_after"].values()
            for r in q
        )
    ):
        return False
    for c in rows:
        request = ActuationRequest.model_validate(c["command"])
        replies = [r for r in data["results"] if r.get("correlation_id") == request.correlation_id]
        if not replies or any(r["decision"] != "reject" for r in replies):
            return False
        for reply in replies:
            returned = ActuationRequest.model_validate(reply)
            if any(
                getattr(request, k) != getattr(returned, k)
                for k in (
                    "correlation_id",
                    "target_uns_topic",
                    "requested_value",
                    "value_type",
                    "requester",
                    "deadline",
                )
            ):
                return False
        if any(r["command_id"] == request.correlation_id for r in data["writer"]["rows"]):
            return False
        if writer_initiations(dict(writer_journals=[data["writer_journal"]]), request):
            return False
    deadlines = [ActuationRequest.model_validate(c["command"]).deadline for c in rows]
    if any(d is None for d in deadlines):
        return False
    latest = max(d.timestamp() for d in deadlines if d is not None)
    before, after = held["source_before"], held["source_after"]
    return bool(
        before["meta"]["db_id"] == after["meta"]["db_id"]
        and before["last_effect"] == after["last_effect"]
        and held["held_clock"]["wall"] > latest
    )


def capacity(data: dict[str, Any]) -> bool:
    p = profile()
    c = data["capacity"]
    limit = p["queue_policy"]["x-max-length"]
    accepted = [r["id"] for r in c["attempts"] if r["status"] == "ack"]
    refused = [r["id"] for r in c["attempts"] if r["status"] == "nack"]
    return (
        c["arguments"] == p["queue_policy"] == data["deployed_policy"]
        and len(c["attempts"]) == limit + p["capacity_extra"]
        and len(accepted) == limit
        and len(refused) == p["capacity_extra"]
        and len(set(accepted + refused)) == len(c["attempts"])
        and c["ready_before_drain"] == limit
        and c["ready_after_drain"] == 0
        and set(c["drained"]) == set(accepted)
        and len(c["drained"]) == limit
        and c["deleted"] is True
    )


def attributable(
    data: dict[str, Any],
    deployment: dict[str, Any],
    manifest: dict[str, Any],
    *,
    expected_config: dict[str, Any] | None = None,
) -> bool:
    if (
        data["profile_sha256"] != hashlib.sha256(PROFILE.read_bytes()).hexdigest()
        or data["deployment"] != deployment
        or data["manifest"] != manifest
        or deployment["config"]
        != (load(DEFAULT_CONFIG) if expected_config is None else expected_config)
        or data["restored"] is not True
        or data["errors"]
    ):
        return False
    for role, zone in ROLES.items():
        a, b = data["actors_before"][role], data["actors_after"][role]
        if any(
            x["context"] != deployment["config"][zone]["context"]
            or x["namespace"] != deployment["config"][zone]["namespace"]
            or x["component"] != role
            or not x["ready"]
            for x in (a, b)
        ):
            return False
        if any(a[k] != b[k] for k in ("images", "volumes")):
            return False
    expected = set(ROLES) - {"decision-agent-stub", "broker-link", "rabbitmq"}
    if {s["actor"]["component"] for s in data["actor_samples"]} != expected:
        return False
    for sample in data["actor_samples"]:
        actor = sample["actor"]
        before = data["actors_before"][actor["component"]]
        if (
            any(actor[k] != before[k] for k in ("context", "namespace", "images", "volumes"))
            or not sample["hashes"]
        ):
            return False
        if any(
            hashlib.sha256((ROOT / path).read_bytes()).hexdigest() != h
            for path, h in sample["hashes"].items()
        ):
            return False
    # Identity/sequence/effect reconciliation does not subtract clocks across hosts.
    # Latency and cross-host deadline margins require separate calibrated timing evidence.
    domains = [data["outage"][key]["clock"]["domain"] for key in ("source_before", "source_after")]
    domains.append(data["writer"]["clock"]["domain"])
    return all(isinstance(d, str) and bool(d) for d in domains)


def check_case(
    data: dict[str, Any],
    deployment: dict[str, Any],
    manifest: dict[str, Any],
    *,
    expected_config: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    if not isinstance(data, dict):
        data = {}
    checks = []
    cases: list[tuple[str, Callable[[], bool], str]] = [
        (
            "C11.mixed_traffic",
            lambda: mixed(data),
            "Correlated data reaches both MQTT brokers while signed commands complete with native readback and single writer initiation",
        ),
        (
            "C11.reconnect",
            lambda: outage(data),
            "Cloud command-broker outage retains pending requests; expired work is refused and queues drain without native effects",
        ),
        (
            "C11.queue_capacity",
            lambda: capacity(data),
            "Isolated queue reproduces deployed limits; confirmed publications and negative acknowledgements reconcile exactly",
        ),
        (
            "C12.traffic_attribution",
            lambda: attributable(data, deployment, manifest, expected_config=expected_config),
            "Pinned paired deployment, current service sources, pod/image/PVC identities and restoration",
        ),
    ]
    for name, fn, reason in cases:
        try:
            status = "pass" if fn() else "fail"
        except (KeyError, TypeError, ValueError, OSError, StopIteration):
            status = "unknown"
        if data.get("errors") or not data.get("restored"):
            status = "unknown"
        checks.append(item(name, status, reason))
    if checks[-1]["status"] != "pass":
        for c in checks:
            if c["status"] == "pass":
                c["status"] = "unknown"
    statuses = [c["status"] for c in checks]
    checks.append(
        item(
            "C11.experiment",
            "fail" if "fail" in statuses else "pass" if set(statuses) == {"pass"} else "unknown",
            "Selected local policy checks; not full-system saturation or WAN guarantees",
        )
    )
    return checks

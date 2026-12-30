"""Capture selected contract compatibility using deployed parsers and real receivers."""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aio_pika
import aiomqtt
import nats
from assurance_components import contract_capture, model_samples
from control import build_command
from e0_capture import Cluster
from eirvah_contracts.authorization import (
    ApprovedWriteRequest,
    AuthenticatedRequest,
    sign_approval,
    sign_ingress,
)
from eirvah_contracts.envelope import NATSEnvelope
from eirvah_contracts.ulid import generate_correlation_id
from two_cluster_deployment import deb64, kube

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "config/architecture/two-cluster-contracts.json"
CATALOGUE = ROOT / "config/architecture/contract-catalogue.json"
TOPIC = "uniza/zilina/factory1/line_a/conveyor/belt_01/speed_setpoint"
COUNT_TOPIC = "uniza/zilina/factory1/line_a/reject_station/reject_counter_01/reject_count"


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def redacted(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: "[redacted]" if k == "signature" else redacted(v) for k, v in value.items()}
    if isinstance(value, list):
        return [redacted(v) for v in value]
    return value


def actor(config: dict[str, Any], zone: str, component: str) -> dict[str, Any]:
    pods = json.loads(
        kube(config[zone], "get", "pods", "-l", "app.kubernetes.io/name=" + component, "-o", "json")
    )["items"]
    selected = [p for p in pods if not p["metadata"].get("deletionTimestamp")]
    if len(selected) != 1:
        raise ValueError("one selected receiver pod required")
    pod = selected[0]
    return {
        "component": component,
        "context": config[zone]["context"],
        "namespace": config[zone]["namespace"],
        "pod": pod["metadata"]["name"],
        "uid": pod["metadata"]["uid"],
        "image_id": pod["status"]["containerStatuses"][0]["imageID"],
    }


def parser_samples() -> dict[str, Any]:
    samples = {name: row[1] for name, row in model_samples().items()}
    samples["evidence"] = copy.deepcopy(samples["authenticated"]["identity"])
    for outcome in ("approve", "reject", "pending", "unknown"):
        fields = {"decision": outcome}
        if outcome == "reject":
            fields["rejection_reason"] = "compatibility fixture"
        elif outcome in ("pending", "unknown"):
            fields["outcome_reason"] = "compatibility fixture"
        samples["outcome_" + outcome] = {**samples["command"], **fields}
    return samples


def parsers(
    config: dict[str, Any], zone: str, component: str, *, semantics: bool = False
) -> dict[str, Any]:
    samples = parser_samples()
    plan = {
        "models": samples,
        "public": zone == "edge",
        "public_cases": contract_capture()["public_cases"],
    }
    if semantics and zone == "edge":
        plan["observations"] = contract_capture()["observations"]
    before = actor(config, zone, component)
    source = (ROOT / "scripts/contract_parser_probe.py").read_text()
    observed = json.loads(
        kube(config[zone], "exec", "-i", before["pod"], "--", "python", "-c", source, payload=plan)
    )
    return {
        "identity_before": before,
        "identity_after": actor(config, zone, component),
        "result": observed,
    }


def log_rows(config: dict[str, Any], zone: str, pod: str, since: str) -> list[dict[str, Any]]:
    text = kube(config[zone], "logs", pod, "--since-time=" + since)
    rows = []
    for line in text.splitlines():
        try:
            row = json.loads(line)
            if isinstance(row, dict):
                rows.append(row)
        except ValueError:
            pass
    return rows


def native_writes(config: dict[str, Any]) -> float:
    source = "import urllib.request,json; text=urllib.request.urlopen('http://127.0.0.1:8080/metrics',timeout=5).read().decode(); values=[float(x.split()[-1]) for x in text.splitlines() if x.startswith('eirvah_simulator_setpoint_writes_total')]; assert values, 'native write counter unavailable'; print(json.dumps(sum(values)))"
    return float(
        json.loads(
            kube(config["edge"], "exec", "deployment/opcua-simulator", "--", "python", "-c", source)
        )
    )


async def mqtt_packet(port: int, credentials: dict[str, Any]) -> dict[str, Any]:
    async with aiomqtt.Client(
        "127.0.0.1", port=port, username=credentials["username"], password=credentials["password"]
    ) as client:
        await client.subscribe(TOPIC, qos=1)
        async with asyncio.timeout(10):
            async for message in client.messages:
                return dict(json.loads(message.payload))
    raise RuntimeError("reference observation unavailable")


async def mqtt_publish(
    port: int, credentials: dict[str, Any], topic: str, packet: dict[str, Any]
) -> None:
    async with aiomqtt.Client(
        "127.0.0.1", port=port, username=credentials["username"], password=credentials["password"]
    ) as client:
        await client.publish(topic, json.dumps(packet).encode(), qos=1, retain=False)


async def nats_probe(port: int, subject: str, frame: dict[str, Any]) -> dict[str, Any]:
    client = await nats.connect(f"nats://127.0.0.1:{port}")
    try:
        response = await client.request(subject, json.dumps(frame).encode(), timeout=6)
        result = json.loads(response.data)
        # Never retain operative signatures or validation exception input dumps.
        return {
            "correlation_id": result.get("correlation_id"),
            "status": result.get("status"),
            "error_kind": (result.get("error") or {}).get("kind"),
            "outcome": (result.get("payload") or {}).get("outcome"),
        }
    finally:
        await client.drain()


async def amqp_negative(url: str, frame: dict[str, Any]) -> None:
    connection = await aio_pika.connect_robust(url)
    async with connection:
        channel = await connection.channel()
        exchange = await channel.get_exchange("eirvah.actuation.commands")
        await exchange.publish(
            aio_pika.Message(
                json.dumps(frame).encode(),
                user_id="experiment-driver",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            ),
            routing_key="eirvah.actuation.requests",
        )


def change_public(base: dict[str, Any], mode: str) -> tuple[str, dict[str, Any]]:
    packet = copy.deepcopy(base)
    packet["eirvah:correlationId"] = generate_correlation_id()
    topic = TOPIC
    if mode == "unsupported_version":
        packet["eirvah:schemaVersion"] = "2.0"
    elif mode == "missing_version":
        packet.pop("eirvah:schemaVersion", None)
    elif mode == "wrong_unit":
        packet["eirvah:unit"] = "rpm"
    elif mode in {"wrong_sensor", "wrong_feature", "wrong_property"}:
        key = {
            "wrong_sensor": "sosa:madeBySensor",
            "wrong_feature": "sosa:hasFeatureOfInterest",
            "wrong_property": "sosa:observedProperty",
        }[mode]
        packet[key] = {"@id": "urn:contract-probe:wrong"}
    elif mode == "wrong_type":
        packet["sosa:hasSimpleResult"] = True
    elif mode == "wrong_topic":
        topic = COUNT_TOPIC
    elif mode == "naive_time":
        packet["sosa:resultTime"] = "2026-01-01T00:00:00"
    return topic, packet


def wire_frame(
    name: str, value: float, secret: dict[str, Any]
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    command = build_command("temperature", "set", value)
    command_json = command.model_dump(mode="json")
    if name == "edge_command_version":
        frame = copy.deepcopy(command_json)
        frame["schema_version"] = "2.0"
        return "amqp", command_json, frame
    if name.startswith("validator_") or name.startswith("coordinator_"):
        auth = AuthenticatedRequest(
            command=command, identity=sign_ingress(command, deb64(secret["data"]["ingress-key"]))
        )
        frame = NATSEnvelope(
            correlation_id=command.correlation_id, payload=auth.model_dump(mode="json")
        ).model_dump(mode="json")
    else:
        approved = ApprovedWriteRequest(
            command=command,
            approval=sign_approval(
                command, deb64(secret["data"]["approval-key"]), "actuation-signal-publisher"
            ),
        )
        frame = NATSEnvelope(
            correlation_id=command.correlation_id, payload=approved.model_dump(mode="json")
        ).model_dump(mode="json")
    base = copy.deepcopy(frame)
    if "envelope_version" in name:
        frame["schema_version"] = "2.0"
    elif "authenticated_version" in name or "approved_version" in name:
        frame["payload"]["schema_version"] = "2.0"
    elif "command_version" in name:
        frame["payload"]["command"]["schema_version"] = "2.0"
    elif "identity_version" in name:
        frame["payload"]["identity"]["schema_version"] = "2.0"
    elif "evidence_version" in name:
        frame["payload"]["approval"]["schema_version"] = "2.0"
    else:
        raise ValueError("unknown wire probe")
    return "nats", base, frame


def capture_contracts(
    config: dict[str, Any],
    edge: Cluster,
    ports: dict[str, int],
    cloud_nats: int,
    amqp: str,
    cloud_secret: dict[str, Any],
    data: dict[str, Any],
    scale: Callable[..., None],
    positive: Callable[..., Any],
    *,
    semantics: bool = False,
) -> None:
    plan = json.loads(PROFILE.read_text())
    data.update(
        schema_version="1.0",
        profile_sha256=digest(PROFILE),
        profile_id=plan["id"],
        profile=plan,
        catalogue_sha256=digest(CATALOGUE),
        component_probes={},
        public_cases=[],
        wire_cases=[],
        ledger_ids=[],
        errors=[],
        restored=False,
    )
    decision = actor(config, "edge", "decision-agent-stub")
    gateway = actor(config, "edge", "broker-link")
    credentials = json.loads(
        kube(
            config["edge"],
            "exec",
            decision["pod"],
            "--",
            "python",
            "-c",
            "import json;from decision_agent_stub.config import DecisionAgentSettings;s=DecisionAgentSettings();print(json.dumps(dict(username=s.mqtt_username,password=s.mqtt_password)))",
        )
    )
    # The consumer can observe, but lab inputs must use the existing publisher.
    from two_cluster_state import publisher_credentials

    publisher = publisher_credentials(config)
    reference = asyncio.run(mqtt_packet(ports["mosquitto"], credentials))
    counts = {}
    try:
        for name in ("opcua-data-subscriber", "modbus-data-subscriber", "s7-data-subscriber"):
            counts[name] = json.loads(
                kube(config["edge"], "get", "deployment", name, "-o", "json")
            )["spec"]["replicas"]
            scale(config, "edge", name, 0)
        time.sleep(2)
        for zone, component in (
            ("edge", "decision-agent-stub"),
            ("cloud", "actuation-event-validator"),
        ):
            data["component_probes"][zone] = parsers(config, zone, component, semantics=semantics)
        writer = actor(config, "edge", "actuation-signal-publisher")
        data["writer_source"] = writer
        data["writer_start"] = edge.probe(writer["pod"], "actuation-signal-publisher", 0)
        data["native_before"] = edge.native("temperature")
        data["writes_before"] = native_writes(config)
        since = datetime.now(UTC).isoformat()
        data["since"] = since
        for mode in plan["public_modes"]:
            topic, packet = change_public(reference, mode)
            row = {"mode": mode, "topic": topic, "packet": packet}
            data["public_cases"].append(row)
            asyncio.run(mqtt_publish(ports["mosquitto"], publisher, topic, packet))
            until = time.monotonic() + 15
            while True:
                logs = log_rows(config, "edge", decision["pod"], since)
                hits = [
                    r
                    for r in logs
                    if r.get("correlation_id") == packet["eirvah:correlationId"]
                    and r.get("event")
                    in {"observation_contract_valid", "observation_contract_refused"}
                ]
                row["receiver_logs"] = hits
                if hits:
                    break
                if time.monotonic() > until:
                    raise RuntimeError("public contract receipt absent")
                time.sleep(0.25)
        initial = float(data["native_before"]["setpoint"])
        positive_value = 23.0 if initial != 23.0 else 24.0
        positive_row = positive("temperature", "set", positive_value)
        data["positive_native"] = positive_row["native"]
        data["counter_semantics"] = "observed_setpoint_changes_not_all_native_io"
        until = time.monotonic() + 5
        while native_writes(config) == data["writes_before"] and time.monotonic() < until:
            time.sleep(0.1)
        data["positive_command_id"] = positive_row["command"]["correlation_id"]
        for name in plan["wire_cases"]:
            transport, base, frame = wire_frame(
                name, float(data["native_before"]["setpoint"]), cloud_secret
            )
            row = {
                "name": name,
                "base": redacted(base),
                "frame": redacted(frame),
                "input_sha256": hashlib.sha256(json.dumps(frame).encode()).hexdigest(),
                "correlation_id": frame["correlation_id"],
            }
            data["wire_cases"].append(row)
            data["ledger_ids"].append(frame["correlation_id"])
            if transport == "amqp":
                asyncio.run(amqp_negative(amqp, frame))
                until = time.monotonic() + 15
                while True:
                    hits = [
                        r
                        for r in log_rows(config, "edge", gateway["pod"], since)
                        if r.get("event") == "broker_request_refused"
                        and r.get("correlation_id") == frame["correlation_id"]
                    ]
                    row["receiver_logs"] = hits
                    if hits:
                        break
                    if time.monotonic() > until:
                        raise RuntimeError("broker contract receipt absent")
                    time.sleep(0.25)
            else:
                port = ports["nats"] if name.startswith("writer_") else cloud_nats
                subject = (
                    "act.work.validate"
                    if name.startswith("validator_")
                    else "act.ingress.requested"
                    if name.startswith("coordinator_")
                    else "act.work.write_signal"
                )
                row.update(subject=subject, reply=asyncio.run(nats_probe(port, subject, frame)))
        data["native_after"] = edge.native("temperature")
        data["writes_after"] = native_writes(config)
        data["writer_end"] = edge.probe(
            writer["pod"],
            "actuation-signal-publisher",
            data["writer_start"]["remote"]["record_seq"],
        )
        data["ledger"] = edge.ledger(data["ledger_ids"] + [data["positive_command_id"]])
        data["decision_identity_after"] = actor(config, "edge", "decision-agent-stub")
        data["gateway_source"] = gateway
    finally:
        for name, count in reversed(list(counts.items())):
            try:
                scale(config, "edge", name, count)
            except Exception as exc:
                data["errors"].append(name + ": " + type(exc).__name__)
        data["restored"] = not data["errors"]

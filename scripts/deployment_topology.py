"""Pure D1-D3 placements and explicit overlay flows; no I/O or cloud clients."""

from __future__ import annotations

import copy
import json
import re
from pathlib import Path

EDGE_COMPONENTS = [
    "nats",
    "mosquitto",
    "rabbitmq",
    "opcua-simulator",
    "opcua-data-subscriber",
    "modbus-simulator",
    "modbus-data-subscriber",
    "s7-simulator",
    "s7-data-subscriber",
    "data-converter",
    "uns-auto-contextualizer",
    "mqtt-uns-publisher",
    "uns-contextualizer-orchestrator",
    "actuation-signal-publisher",
    "decision-agent-stub",
    "broker-link",
    "prometheus",
    "kube-state-metrics",
]
AUTHORITY_COMPONENTS = [
    "nats",
    "mosquitto",
    "rabbitmq",
    "amqp-actuation-event-subscriber",
    "actuation-control-orchestrator",
    "actuation-event-validator",
    "broker-link",
    "prometheus",
    "kube-state-metrics",
]
PREFIX = "uniza/zilina/factory1/line_a/"
OVERLAY = {"driver": "10.200.0.1", "openstack": "10.200.0.40"}
for zone, base in (("edge", 10), ("cloud", 20), ("private", 30)):
    for suffix, index in (("control", 0), ("worker-1", 1), ("worker-2", 2)):
        OVERLAY[f"{zone}-{suffix}"] = f"10.200.0.{base + index}"


def authority(config: dict) -> str:
    return "cloud" if config["scenario"] == "D3" else "private"


def validate(config: dict) -> None:
    scenario = config.get("scenario")
    if config.get("schema_version") != "1.0" or scenario not in ("D1", "D2", "D3"):
        raise ValueError("Unsupported deployment scenario")
    if not isinstance(config.get("id"), str) or not re.fullmatch(
        r"[a-z][a-z0-9-]{2,62}", config["id"]
    ):
        raise ValueError("Use a bounded deployment ID without configuration control characters")
    zones = (
        {"edge"}
        | ({"private"} if scenario != "D3" else set())
        | ({"cloud"} if scenario != "D1" else set())
    )
    if set(config.get("bindings", {})) != zones:
        raise ValueError("Scenario bindings must exactly match D1-D3")
    for zone, binding in config["bindings"].items():
        expected = f"eirvah-{scenario.lower()}-{zone}"
        if binding != {"context": expected, "namespace": expected}:
            raise ValueError("Use dedicated scenario-specific contexts and namespaces")
    if config.get("authority") != authority(config) or config.get("monitoring") != (
        "private" if scenario == "D1" else "cloud"
    ):
        raise ValueError(
            "Command authority and central monitoring must retain the agreed placements"
        )
    for key in ("mqtt_topics", "public_mqtt_topics"):
        topics = config.get(key)
        if not isinstance(topics, list) or (key == "mqtt_topics" and not topics):
            raise ValueError("Explicit MQTT topic filters are required")
        for topic in topics:
            if (
                not isinstance(topic, str)
                or not topic.startswith(PREFIX)
                or re.search(r"[\s\x00]", topic)
                or "+" in topic
                or ("#" in topic and topic != PREFIX + "#")
            ):
                raise ValueError("Invalid MQTT export filter")
            if key == "public_mqtt_topics" and ("#" in topic or not topic[len(PREFIX) :]):
                raise ValueError("Hybrid public export must list individual synthetic signals")
    if scenario == "D2" and not config["public_mqtt_topics"]:
        raise ValueError("D2 requires an explicit public signal subset")
    if config.get("fixture") != {"start_parked": True}:
        raise ValueError("Initial research fixture must start parked")


def load_config(path: Path) -> dict:
    config = json.loads(path.read_text(encoding="utf-8-sig"))
    validate(config)
    return config


def build_plan(config: dict) -> dict:
    validate(config)
    auth = authority(config)
    monitor = config["monitoring"]
    zones = {"edge": list(EDGE_COMPONENTS), auth: list(AUTHORITY_COMPONENTS)}
    if config["scenario"] == "D2":
        zones["cloud"] = ["mosquitto", "prometheus", "kube-state-metrics"]
    zones[monitor].append("grafana")
    links = [{"source": "edge", "destination": auth, "topics": config["mqtt_topics"]}]
    if config["scenario"] == "D2":
        links.append(
            {"source": "private", "destination": "cloud", "topics": config["public_mqtt_topics"]}
        )
    flows = []

    def add(source, destination, port, purpose):
        flows.append(
            {"source": source, "destination": destination, "port": port, "purpose": purpose}
        )

    for suffix in ("control", "worker-1", "worker-2"):
        add(OVERLAY[f"edge-{suffix}"], OVERLAY[f"{auth}-control"], 30671, "command-link")
    for link in links:
        for suffix in ("control", "worker-1", "worker-2"):
            add(
                OVERLAY[f"{link['source']}-{suffix}"],
                OVERLAY[f"{link['destination']}-control"],
                30883,
                "mqtt-export",
            )
    for zone in zones:
        for suffix in ("control", "worker-1", "worker-2"):
            if zone != monitor:
                add(
                    OVERLAY[f"{zone}-{suffix}"],
                    OVERLAY[f"{monitor}-control"],
                    30909,
                    "metrics-export",
                )
        add(OVERLAY["driver"], OVERLAY[f"{zone}-control"], 6443, "kubernetes-api")
        add(OVERLAY["driver"], OVERLAY[f"{zone}-control"], 30883, "mqtt-verification")
        if zone in ("edge", auth):
            add(OVERLAY["driver"], OVERLAY[f"{zone}-control"], 30671, "command-verification")
    for port in (30909, 30300):
        add(OVERLAY["driver"], OVERLAY[f"{monitor}-control"], port, "monitoring-admin")
    for host, ip in OVERLAY.items():
        if host == "driver":
            continue
        zone = host.split("-")[0]
        if zone in zones or (host == "openstack" and config["scenario"] != "D3"):
            add(OVERLAY["driver"], ip, 22, "ssh-admin")
    if config["scenario"] != "D3":
        for port in (5000, 9292, 9696, 8774, 8778):
            add(OVERLAY["driver"], "10.89.0.3", port, "openstack-api")
    return {
        "id": config["id"],
        "scenario": config["scenario"],
        "zones": zones,
        "authority": auth,
        "monitoring": monitor,
        "mqtt_links": copy.deepcopy(links),
        "flows": flows,
        "security": "WireGuard authenticated peers and pre-DNAT flow allowlist; cross-cluster brokers additionally use verified TLS and scoped accounts",
        "status": "planned_not_deployed",
    }

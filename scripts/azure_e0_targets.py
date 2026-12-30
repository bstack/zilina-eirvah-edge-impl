"""Explicit D3 collector bindings. No implicit retargeting and no deployment operations."""

from __future__ import annotations

import copy
import json
import platform
import sys
from pathlib import Path

from azure_campaign import BINDINGS, read
from deployment_topology import load_config
from two_cluster_deployment import b64, kube, owned_secret


def arguments(parser):
    parser.add_argument("--azure-session", type=Path, help="Private D3 E0 collector session")
    parser.add_argument("--capture-output", type=Path, help="Fresh raw capture directory")
    parser.add_argument(
        "--execute", action="store_true", help="Explicitly run Azure collector probes"
    )


def validate_arguments(args):
    if args.azure_session and not args.execute:
        raise ValueError("Azure collectors require --execute; use azure_e0_collect.py plan first")
    if args.azure_session and not args.deployment:
        raise ValueError("Azure collectors require their prepared deployment directory")


def private_json(path):
    path = Path(path)
    if path.is_symlink() or any(parent.is_symlink() for parent in path.parents):
        raise ValueError("Private collector inputs must not be links")
    if sys.platform != "linux" or path.stat().st_mode & 0o077:
        raise ValueError("Azure collector inputs require private Linux driver files (0600)")
    return read(path)


def session(path):
    from driver_setup import validate_host, verify
    from scenario_deployment import validate_trust

    record = private_json(path)
    if record.get("scope") != "azure_d3_e0" or record.get("schema_version") != "1.0":
        raise ValueError("Unsupported Azure collector session")
    config = load_config(Path(record["config"]))
    if config["scenario"] != "D3" or config["bindings"] != BINDINGS:
        raise ValueError("Collectors support only the reviewed D3 bindings")
    validate_host(
        read(Path("/etc/eirvah-infrastructure.json")),
        platform.freedesktop_os_release(),
        platform.machine(),
    )
    verify(Path(record["driver_prefix"]))
    trust = private_json(Path(record["state_dir"]) / "trust.json")
    validate_trust(config, trust)
    return config, trust


def paired_config(config):
    return {
        "schema_version": "1.0",
        "id": config["id"],
        "scope": "azure_d3_e0",
        "edge": copy.deepcopy(config["bindings"]["edge"]),
        "cloud": copy.deepcopy(config["bindings"]["cloud"]),
        "mqtt_topics": copy.deepcopy(config["mqtt_topics"]),
        "fixture": copy.deepcopy(config["fixture"]),
    }


def security(binding, azure_session=None):
    if azure_session is None:
        return owned_secret(binding)
    config, trust = session(azure_session)
    zones = [z for z, selected in config["bindings"].items() if selected == binding]
    if len(zones) != 1:
        raise ValueError("Security binding differs from the explicit D3 session")
    zone = zones[0]
    value = json.loads(kube(binding, "get", "secret", "actuation-security", "-o", "json"))
    metadata = value.get("metadata", {})
    labels = metadata.get("labels", {})
    if (
        metadata.get("namespace") != binding["namespace"]
        or labels.get("eirvah.uniza/purpose") != "eirvah-azure-study"
        or labels.get("eirvah.uniza/scenario") != "D3"
    ):
        raise ValueError("Existing security Secret is not owned by the D3 deployment")
    expected = trust["zones"][zone]["actuation"]["data"]
    required = ("experiment-amqp-url", "link-amqp-url", "ingress-key", "approval-key")
    if any(value["data"].get(k) != expected.get(k) or not expected.get(k) for k in required):
        raise ValueError("Deployed command credentials differ from the selected trust")
    ca = trust["zones"][zone]["tls"]["ca.crt"]
    if value["data"].get("server-ca.crt") != ca:
        raise ValueError("Deployed TLS trust differs from the selected session")
    # Normalize only in memory for existing probes. Never write these aliases to Kubernetes/reports.
    result = copy.deepcopy(value)
    result["data"]["ca.crt"] = ca
    result["data"]["mqtt-observer-password"] = b64(trust["zones"][zone]["mqtt"]["observer"])
    return result


def prepare(folder, azure_session):
    config, _ = session(azure_session)
    deployment = read(folder / "deployment.json")
    if deployment.get("config") != paired_config(config):
        raise ValueError("Deployment differs from the explicit Azure session")
    if deployment.get("scope") != "azure_d3_e0":
        raise ValueError("Azure collectors require original Azure deployment metadata")
    from d3_pilot import preflight

    preflight({**config, "scope": "azure_d3_e0"})
    for binding in config["bindings"].values():
        security(binding, azure_session)
    return deployment


def output_path(args, default):
    return args.capture_output if args.capture_output is not None else default


def oracle_options(args, config):
    return {"expected_config": config} if args.azure_session else {}


def mqtt_publisher(azure_session: Path | None) -> dict[str, str] | None:
    """Use the existing publisher for lab inputs; never widen consumer ACLs."""
    if azure_session is None:
        return None
    config, trust = session(azure_session)
    binding = config["bindings"]["edge"]
    value = json.loads(kube(binding, "get", "secret", "mqtt-clients", "-o", "json"))
    metadata = value.get("metadata", {})
    labels = metadata.get("labels", {})
    expected = trust["zones"]["edge"]["mqtt"]["publisher"]
    if (
        metadata.get("namespace") != binding["namespace"]
        or labels.get("eirvah.uniza/purpose") != "eirvah-azure-study"
        or labels.get("eirvah.uniza/scenario") != "D3"
        or value.get("data", {}).get("publisher-password") != b64(expected)
    ):
        raise ValueError("Lab publisher credentials differ from the selected D3 deployment")
    return {"username": "publisher", "password": expected}

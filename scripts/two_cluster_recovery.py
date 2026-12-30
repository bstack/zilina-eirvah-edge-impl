"""Bind the existing live recovery oracle to the owned two-cluster realization."""

from __future__ import annotations

import hashlib
import json
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

from recovery_checks import check_recovery
from two_cluster_deployment import DEFAULT_CONFIG, load, owned_secret

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "config/architecture/two-cluster-recovery.json"
EDGE = (
    "modbus-simulator",
    "modbus-data-subscriber",
    "opcua-data-subscriber",
    "s7-data-subscriber",
    "mqtt-uns-publisher",
    "decision-agent-stub",
    "actuation-signal-publisher",
    "mosquitto",
)
CLOUD = ("broker-link", "actuation-event-validator", "actuation-control-orchestrator")
POLICY = dict(
    require_positions=True,
    inbox_path="/var/lib/eirvah/consumer.sqlite3",
    max_observation_age_s=5.0,
    inspection_max_age_s=2.0,
)
MODES = ("out_of_order", "missing_position", "stale", "future", "bad_quality")


def profile() -> dict[str, Any]:
    return cast(dict[str, Any], json.loads(PROFILE.read_text()))


def state_topics() -> dict[str, str]:
    return cast(dict[str, str], profile()["state_topics"])


def prepare(
    folder: Path, *, azure_session: Path | None = None
) -> tuple[dict[str, Any], dict[str, Any]]:
    deployment = json.loads((folder / "deployment.json").read_text())
    if azure_session is not None:
        from azure_e0_targets import prepare as prepare_azure

        deployment = prepare_azure(folder, azure_session)
        config = deployment["config"]
    else:
        config = load(DEFAULT_CONFIG)
        if deployment.get("config") != config:
            raise ValueError("paired deployment differs from the owned local configuration")
        for zone in ("edge", "cloud"):
            if owned_secret(config[zone]) is None:
                raise ValueError("owned two-cluster security binding missing")
    return deployment, dict(
        default=config["edge"],
        components={r: {k: config["cloud"][k] for k in ("context", "namespace")} for r in CLOUD},
    )


def settings(cluster: Any, credentials: bool = False) -> dict[str, Any]:
    # Import only configuration: service/observability imports can initialize journals.
    fields = list(POLICY) + (["mqtt_username", "mqtt_password"] if credentials else [])
    code = (
        "import json; from decision_agent_stub.config import DecisionAgentSettings; "
        "s=DecisionAgentSettings(); print(json.dumps({k:str(getattr(s,k)) "
        'if k=="inbox_path" else getattr(s,k) for k in ' + repr(fields) + "}))"
    )
    return cast(
        dict[str, Any],
        json.loads(
            cluster.target("decision-agent-stub").run(
                "exec", "deployment/decision-agent-stub", "--", "python", "-c", code
            )
        ),
    )


def setup(cluster: Any, azure_session: Path | None = None) -> dict[str, Any]:
    values = settings(cluster, True)
    if {k: values[k] for k in POLICY} != POLICY:
        raise ValueError("positioned/durable consumer policy differs from the recovery profile")
    result = {k: values[k] for k in ("mqtt_username", "mqtt_password")}
    if azure_session is not None:
        from azure_e0_targets import mqtt_publisher

        publisher = mqtt_publisher(azure_session)
        assert publisher is not None
        result.update(
            mqtt_publish_username=publisher["username"], mqtt_publish_password=publisher["password"]
        )
    return result


def begin(runner: Any, folder: Path, deployment: dict[str, Any]) -> dict[str, Any]:
    # Read adapter epoch storage without importing its running service.
    runner.read("modbus-data-subscriber", "producer")
    return dict(
        profile_sha256=hashlib.sha256(PROFILE.read_bytes()).hexdigest(),
        deployment=deployment,
        manifest=json.loads((folder / "architecture.json").read_text()),
        actors_before={r: runner.deployment(r) for r in (*EDGE, *CLOUD)},
        policy=settings(runner.cluster),
        command_gate=runner.command_gate,
        scope=profile()["scope"],
    )


def finish(runner: Any, cleanup: list[str]) -> dict[str, Any]:
    try:
        actors = {r: runner.deployment(r) for r in (*EDGE, *CLOUD)}
        policy_after = settings(runner.cluster)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        return dict(restored=False, errors=[*cleanup, type(exc).__name__])
    return dict(
        actors_after=actors, policy_after=policy_after, restored=not cleanup, errors=cleanup
    )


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


def state_ok(data: dict[str, Any]) -> bool:
    cases = data["state_cases"]
    expected = {s + "/" + m for s in state_topics() for m in MODES}
    if set(cases) != expected:
        return False
    for name, row in cases.items():
        stream, mode = name.split("/")
        packet, audit, base = row["input"], row["audit"], row["baseline"]
        if (
            audit["topic"] != state_topics()[stream]
            or audit["payload"] != packet
            or audit["correlation"] != packet["eirvah:correlationId"]
            or audit["decision"]["accepted"] is not False
            or audit["decision"]["reason"] != mode
        ):
            return False
        changes = {k for k in set(packet) | set(base) if packet.get(k) != base.get(k)}
        permitted = {"sosa:resultTime", "sosa:hasSimpleResult", "eirvah:correlationId"}
        permitted |= {"eirvah:position"} if mode == "missing_position" else set()
        permitted |= {"eirvah:quality"} if mode == "bad_quality" else set()
        if not changes <= permitted:
            return False
        if mode == "out_of_order":
            pos = packet["eirvah:position"]
            if not any(
                p["topic"] == audit["topic"]
                and p["producer"] == pos["producer"]
                and p["epoch"] == pos["epoch"]
                and p["sequence"] > pos["sequence"]
                for p in row["before_positions"]
            ):
                return False
        if mode == "missing_position" and "eirvah:position" in packet:
            return False
    return True


def attribution(
    data: dict[str, Any],
    deployment: dict[str, Any],
    manifest: dict[str, Any],
    *,
    expected_config: dict[str, Any] | None = None,
) -> bool:
    bound = data["two_cluster"]
    if (
        bound["profile_sha256"] != hashlib.sha256(PROFILE.read_bytes()).hexdigest()
        or bound["deployment"] != deployment
        or bound["manifest"] != manifest
        or deployment.get("config")
        != (load(DEFAULT_CONFIG) if expected_config is None else expected_config)
        or bound["command_gate"] != "broker-link"
        or not bound["restored"]
        or bound["errors"]
        or data["capture_errors"]
        or bound["policy"] != POLICY
        or bound["policy_after"] != POLICY
    ):
        return False
    hold = data["command_hold"]
    if (
        hold["component"] != "broker-link"
        or hold["replicas"] != 0
        or any(hold[k] != deployment["config"]["cloud"][k] for k in ("context", "namespace"))
    ):
        return False
    before, after = bound["actors_before"], bound["actors_after"]
    for role in (*EDGE, *CLOUD):
        zone = "edge" if role in EDGE else "cloud"
        for actor in (before[role], after[role]):
            if any(actor[k] != deployment["config"][zone][k] for k in ("context", "namespace")):
                return False
            if (
                actor["component"] != role
                or not actor["uid"]
                or not actor["images"]
                or not actor["ready"]
            ):
                return False
        if (
            before[role]["images"] != after[role]["images"]
            or before[role]["volumes"] != after[role]["volumes"]
        ):
            return False
    samples = data["actor_samples"]
    if not samples:
        return False
    for sample in samples:
        actor = sample["actor"]
        role = actor["component"]
        if role not in EDGE or any(
            actor[k] != before[role][k] for k in ("context", "namespace", "images", "volumes")
        ):
            return False
        paths = sample["hashes"]
        if not paths or not any(p.startswith("services/" + role + "/") for p in paths):
            return False
        if any(hashlib.sha256((ROOT / p).read_bytes()).hexdigest() != h for p, h in paths.items()):
            return False
    for role in (
        "modbus-simulator",
        "modbus-data-subscriber",
        "decision-agent-stub",
        "actuation-signal-publisher",
    ):
        if not before[role]["volumes"] or not any(s["actor"]["component"] == role for s in samples):
            return False
    return True


def check_case(
    data: dict[str, Any],
    deployment: dict[str, Any],
    manifest: dict[str, Any],
    *,
    expected_config: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    if not isinstance(data, dict):
        data = {}
    checks = check_recovery(data)
    cases: list[tuple[str, Callable[[], bool], str]] = [
        (
            "C12.recovery_attribution",
            lambda: attribution(data, deployment, manifest, expected_config=expected_config),
            "Paired clusters, pod/image/PVC identities, current source hashes, durable policy and restoration",
        ),
        (
            "C05.positioned_state",
            lambda: state_ok(data),
            "Fifteen deployed negative state cases across speed, rejection count and rejected-bottle streams",
        ),
    ]
    for name, predicate, reason in cases:
        try:
            status = "pass" if predicate() else "fail"
            if data.get("capture_errors") or not data.get("two_cluster", {}).get("restored"):
                status = "unknown"
        except (KeyError, TypeError, ValueError, OSError):
            status = "unknown"
        checks.append(item(name, status, reason))
    binding = next(c["status"] for c in checks if c["check"] == "C12.recovery_attribution")
    if binding != "pass":
        for check in checks:
            if check["status"] == "pass":
                check["status"] = "unknown"
                check["reason"] += "; paired deployment attribution incomplete"
    for family in ("C05", "C06"):
        statuses = [c["status"] for c in checks if c["rule"] == family]
        status = (
            "fail"
            if "fail" in statuses
            else "pass"
            if statuses and set(statuses) == {"pass"}
            else "unknown"
        )
        checks.append(
            item(
                family + ".experiment",
                status,
                "Bounded two-cluster recovery cohort only; not universal conformance",
            )
        )
    return checks

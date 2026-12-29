"""Bind existing C10 fault oracles to the owned two-cluster command route."""

from __future__ import annotations

import hashlib
import json
import subprocess
from datetime import datetime
from pathlib import Path
from typing import Any

from eirvah_contracts.actuation import ActuationRequest
from fault_checks import check_fault_evidence
from two_cluster_deployment import DEFAULT_CONFIG, load

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "config/architecture/two-cluster-faults.json"
GATEWAY = (
    "services/actuation-control-orchestrator/src/actuation_control_orchestrator/broker_link.py"
)


def actors() -> dict[str, str]:
    profile = json.loads(PROFILE.read_text())
    return {r: zone for zone in ("edge", "cloud") for r in profile[zone]}


def begin(recovery: Any, folder: Path, deployment: dict[str, Any]) -> dict[str, Any]:
    return dict(
        profile_sha256=hashlib.sha256(PROFILE.read_bytes()).hexdigest(),
        deployment=deployment,
        manifest=json.loads((folder / "architecture.json").read_text()),
        actors_before={r: recovery.deployment(r) for r in actors()},
    )


def finish(recovery: Any, cleanup: list[str]) -> dict[str, Any]:
    try:
        after = {r: recovery.deployment(r) for r in actors()}
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        return dict(restored=False, errors=[*cleanup, type(exc).__name__])
    return dict(
        actors_after=after,
        actor_samples=recovery.data.get("actor_samples", []),
        restored=not cleanup,
        errors=cleanup,
    )


def attributable(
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
        or deployment["config"]
        != (load(DEFAULT_CONFIG) if expected_config is None else expected_config)
        or bound["errors"]
    ):
        return False
    before, after = bound["actors_before"], bound["actors_after"]
    for role, zone in actors().items():
        for actor in (before[role], after[role]):
            if (
                actor["component"] != role
                or not actor["ready"]
                or not actor["images"]
                or not actor["uid"]
                or any(actor[k] != deployment["config"][zone][k] for k in ("context", "namespace"))
            ):
                return False
        if any(before[role][k] != after[role][k] for k in ("images", "volumes")):
            return False
    if not before["actuation-signal-publisher"]["volumes"]:
        return False
    samples = bound["actor_samples"]
    if not samples:
        return False
    if {s["actor"]["component"] for s in samples} != {
        "modbus-simulator",
        "actuation-signal-publisher",
    }:
        return False
    for sample in samples:
        actor = sample["actor"]
        role = actor["component"]
        if role not in ("modbus-simulator", "actuation-signal-publisher"):
            return False
        # The temporary proxy uses the same writer image and no additional ledger volume.
        if (
            any(actor[k] != before[role][k] for k in ("context", "namespace", "volumes"))
            or set(actor["images"]) != set(before[role]["images"])
            or not sample["hashes"]
        ):
            return False
        service = "server.py" if role == "modbus-simulator" else "service.py"
        required = f"services/{role}/src/{role.replace('-', '_')}/{service}"
        if required not in sample["hashes"]:
            return False
        if any(
            hashlib.sha256((ROOT / p).read_bytes()).hexdigest() != h
            for p, h in sample["hashes"].items()
        ):
            return False
    for case in data["cases"]:
        packet = case["cloud_ingress"]
        source = packet["source"]
        journal = packet["probe"]["remote"]
        if (
            source["component"] != "broker-link-cloud"
            or any(source[k] != deployment["config"]["cloud"][k] for k in ("context", "namespace"))
            or journal["overflow"]
            or journal["source_hashes"][GATEWAY]
            != hashlib.sha256((ROOT / GATEWAY).read_bytes()).hexdigest()
            or [r["record_seq"] for r in journal["records"]]
            != list(range(1, journal["record_seq"] + 1))
        ):
            return False
        command = case["command"]
        receipts = [
            r
            for r in journal["records"]
            if r.get("correlation_id") == command["correlation_id"]
            and r["action"] == "request_received"
        ]
        if not receipts or any(
            r["host"] != source["pod"]
            or r["requester"] != command["requester"]
            or r["target"] != command["target_uns_topic"]
            or r["requested_value"] != command["requested_value"]
            for r in receipts
        ):
            return False
        if case["id"] == "delayed_expired_command":
            hold = case["ingress_hold"]
            if (
                hold["component"] != "broker-link"
                or hold["replicas"] != 0
                or any(
                    hold[k] != deployment["config"]["cloud"][k] for k in ("context", "namespace")
                )
            ):
                return False
    return True


def outcomes_ok(data: dict[str, Any]) -> bool:
    """Separate caller timeout evidence from typed application outcomes."""
    for case in data["cases"]:
        command = ActuationRequest.model_validate(case["command"])
        for key in ("first_result", "replay_result"):
            result = case[key]
            if result is None:
                if key != "first_result" or case["id"] not in (
                    "caller_reply_lost",
                    "delayed_expired_command",
                ):
                    return False
                continue
            if result.get("capture_reason") == "caller_result_timeout":
                if (
                    result["decision"] != "unknown"
                    or result["correlation_id"] != command.correlation_id
                ):
                    return False
                continue
            reply = ActuationRequest.model_validate(result)
            if any(
                getattr(reply, k) != getattr(command, k)
                for k in (
                    "correlation_id",
                    "requester",
                    "target_uns_topic",
                    "requested_value",
                    "value_type",
                    "requested_at",
                    "deadline",
                )
            ):
                return False
            if result["decision"] == "approve":
                if datetime.fromisoformat(result["written_at"]).tzinfo is None:
                    return False
            elif result["decision"] == "reject":
                reason = result["rejection_reason"]
                if not reason or reason in (
                    "write_timeout",
                    "write_transport_error",
                    "bad_write_reply",
                    "ledger_unavailable",
                    "ledger_failure",
                ):
                    return False
            elif result["decision"] == "unknown":
                if not result["outcome_reason"]:
                    return False
            else:
                return False
    return bool(data["cases"])


def check_case(
    data: dict[str, Any],
    deployment: dict[str, Any],
    manifest: dict[str, Any],
    *,
    expected_config: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    if not isinstance(data, dict):
        data = {}
    checks = check_fault_evidence(data)
    try:
        status = (
            "pass"
            if attributable(data, deployment, manifest, expected_config=expected_config)
            else "fail"
        )
    except (KeyError, TypeError, ValueError, OSError):
        status = "unknown"
    if (
        data.get("capture_errors")
        or not data.get("restored")
        or not data.get("two_cluster", {}).get("restored")
    ):
        status = "unknown"
    checks.append(
        dict(
            rule="C12",
            check="C12.fault_attribution",
            status=status,
            reason="Paired placement, cloud ingress receipts, current source/image/PVC identities and restoration",
            scope="selected_two_cluster_command_faults",
            execution="executed",
            evidence=[],
        )
    )
    if status != "pass":
        for check in checks:
            if check["status"] == "pass":
                check.update(
                    status="unknown",
                    reason=check["reason"] + "; paired fault attribution incomplete",
                )
    try:
        outcome_status = "pass" if outcomes_ok(data) else "fail"
    except (KeyError, TypeError, ValueError):
        outcome_status = "unknown"
    if outcome_status == "pass" and status != "pass":
        outcome_status = "unknown"
    checks.append(
        dict(
            rule="C10",
            check="C10.outcome_meaning",
            status=outcome_status,
            reason="Captured application replies distinguish completion, refusal and uncertainty; caller timeouts remain observer evidence",
            scope="selected_two_cluster_command_faults",
            execution="executed",
            evidence=[],
        )
    )
    statuses = [c["status"] for c in checks if c["rule"] == "C10"]
    overall = "fail" if "fail" in statuses else "pass" if set(statuses) == {"pass"} else "unknown"
    checks.append(
        dict(
            rule="C10",
            check="C10.experiment",
            status=overall,
            reason="Selected six-case local fault cohort only",
            scope="selected_two_cluster_command_faults",
            execution="executed",
            evidence=[],
        )
    )
    return checks

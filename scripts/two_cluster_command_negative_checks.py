"""Independent checks of the bounded command-negative capture; summaries are not proof."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path
from typing import Any

from contract_checks import EvidenceGap
from deployment_timing import calibrate
from e0_capture import validate_fence
from eirvah_contracts.actuation import ActuationRequest
from eirvah_contracts.authorization import command_digest
from two_cluster_deployment import DEFAULT_CONFIG, load

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "config/architecture/two-cluster-command-negatives.json"


def profile() -> dict[str, Any]:
    value: dict[str, Any] = json.loads(PROFILE.read_text())
    return value


def rows(data: dict[str, Any], component: str) -> list[dict[str, Any]]:
    return list(data["journal_ends"][component]["remote"]["records"])


def writer_rows(case: dict[str, Any]) -> list[dict[str, Any]]:
    if validate_fence(case["writer_start"], case["writer_end"]):
        raise ValueError("incomplete case writer fence")
    return list(case["writer_end"]["remote"]["records"])


def changed(a: dict[str, Any], b: dict[str, Any]) -> set[str]:
    return {k for k in set(a) | set(b) if a.get(k) != b.get(k)}


def no_effect(case: dict[str, Any]) -> bool:
    ids = {case[k]["correlation_id"] for k in ("original", "attempt")}
    return bool(
        case["native_before"] == case["native_after"]
        and case["writes_before"] == case["writes_after"]
        and not case["ledger"]
        and not [
            r
            for r in writer_rows(case)
            if r.get("correlation_id") in ids
            and r["action"] in ("executor_admitted", "write_initiated", "device_acknowledged")
        ]
    )


def approved(case: dict[str, Any], data: dict[str, Any]) -> bool:
    admission = case["admission"]
    approval = admission["reply"]["payload"]["approval"]
    req = ActuationRequest.model_validate(case["original"])
    receipts = [
        r
        for r in rows(data, "actuation-event-validator")
        if r.get("correlation_id") == req.correlation_id and r["action"] == "validation_decided"
    ]
    return bool(
        admission["command"] == case["original"]
        and admission["reply"]["correlation_id"] == req.correlation_id
        and admission["reply"]["payload"]["decision"] == "approve"
        and approval["purpose"] == "approval"
        and approval["writer"] == "actuation-signal-publisher"
        and approval["command_digest"] == command_digest(req)
        and req.deadline is not None
        and datetime.fromisoformat(approval["issued_at"]) <= req.deadline
        and approval["signature"] == "[redacted]"
        and any(
            r.get("approval_fingerprint") == admission["fingerprint"]
            and r.get("ingress_verified") is True
            and r["decision"] == "approve"
            and r["command_digest"] == command_digest(req)
            and r["requested_value"] == req.requested_value
            and r["target"] == req.target_uns_topic
            for r in receipts
        )
    )


def approval_negative(case: dict[str, Any], data: dict[str, Any]) -> bool:
    name = case["id"]
    fields = {
        "tampered_id": "correlation_id",
        "tampered_target": "target_uns_topic",
        "tampered_payload": "requested_value",
        "tampered_deadline": "deadline",
        "tampered_requester": "requester",
    }
    if changed(case["original"], case["attempt"]) != ({fields[name]} if name in fields else set()):
        return False
    if not approved(case, data) or not no_effect(case):
        return False
    frame, reply = case["frame"], case["reply"]
    if (
        frame["correlation_id"] != case["attempt"]["correlation_id"]
        or frame["payload"]["command"] != case["attempt"]
    ):
        return False
    if reply["correlation_id"] != case["attempt"]["correlation_id"] or reply["status"] != "error":
        return False
    if name.startswith("missing_approval"):
        return "approval" not in frame["payload"] and (
            (
                name == "missing_approval_cloud"
                and case["route"] == "cloud-nats"
                and reply["error"]["kind"] == "ValidationError"
            )
            or (
                name == "missing_approval_edge"
                and case["route"] == "edge-nats"
                and reply["payload"]["outcome"] == "not_executed"
            )
        )
    if case["route"] != "cloud-nats" or reply["payload"]["outcome"] != "not_executed":
        return False
    sent = frame["payload"]["approval"]
    original = case["admission"]["reply"]["payload"]["approval"]
    delta = changed(original, sent)
    if name == "wrong_writer":
        if delta != {"writer"} or sent["writer"] == original["writer"]:
            return False
    elif name == "wrong_key":
        # Signatures are redacted; the actual writer refusal is the live authentication evidence.
        if not delta <= {"issued_at"}:
            return False
    elif sent != original:
        return False
    results = [
        r
        for r in writer_rows(case)
        if r.get("correlation_id") == case["attempt"]["correlation_id"]
        and r["action"] == "writer_result"
        and r["outcome"] == "not_executed"
    ]
    return bool(results)


def timing(data: dict[str, Any]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    writer = next(
        p
        for p in data["inventory_before"]["pods"].values()
        if p["component"] == "actuation-signal-publisher"
    )
    segment = dict(
        source=writer,
        start=data["journal_starts"]["actuation-signal-publisher"],
        end=data["journal_ends"]["actuation-signal-publisher"],
    )
    return calibrate(
        dict(
            records=[{**r, "source": writer} for r in rows(data, "actuation-signal-publisher")],
            segments=[segment],
            run={"timing": data["timing"]},
        )
    )


def expired(case: dict[str, Any], data: dict[str, Any]) -> bool:
    calibrated, summary = timing(data)
    if summary["status"] != "pass":
        raise EvidenceGap("Post-approval expiry lacks complete measured clock bounds")
    if not approval_negative(case, data):
        return False
    deadline = datetime.fromisoformat(case["original"]["deadline"]).timestamp()
    refusals = [
        r
        for r in calibrated
        if r.get("correlation_id") == case["original"]["correlation_id"]
        and r["action"] == "writer_result"
    ]
    return bool(
        refusals
        and all(
            datetime.fromisoformat(r["recorded_at"]).timestamp() - r["clock_uncertainty_s"]
            > deadline
            for r in refusals
        )
    )


def ingress_negative(case: dict[str, Any]) -> bool:
    expected = {"requester"} if case["id"] == "altered_requester" else set()
    return bool(
        changed(case["original"], case["attempt"]) == expected
        and case["route"] == "cloud-validator"
        and case["frame"]["payload"]["command"] == case["attempt"]
        and case["frame"]["correlation_id"] == case["attempt"]["correlation_id"]
        and case["reply"]["correlation_id"] == case["attempt"]["correlation_id"]
        and case["reply"]["status"] == "error"
        and case["reply"]["error"]["kind"] == "ValueError"
        and not (case["reply"].get("payload") or {}).get("approval")
        and no_effect(case)
    )


def identity_conflict(case: dict[str, Any], data: dict[str, Any]) -> bool:
    req = ActuationRequest.model_validate(case["original"])
    changed_req = ActuationRequest.model_validate(case["attempt"])
    if (
        changed(case["original"], case["attempt"]) != {"requested_value"}
        or case["route"] != "edge-amqp"
    ):
        return False
    for key, command in (("first_result", req), ("original_replay", req), ("reply", changed_req)):
        if any(
            case[key].get(k) != command.model_dump(mode="json")[k]
            for k in ActuationRequest.model_fields
        ):
            return False
    if not (
        case["first_result"]["decision"] == "approve"
        and case["original_replay"]["decision"] == "approve"
        and case["original_replay"]["written_at"] == case["first_result"]["written_at"]
        and case["reply"]["decision"] in ("reject", "unknown")
        and case["first_native"] == case["native_after"] == {"setpoint": req.requested_value}
        and case["writes_after"] == case["first_writes"] == case["writes_before"] + 1
        and case["ledger"] == case["first_ledger"]
        and len(case["ledger"]) == 1
        and case["ledger"][0]["state"] == "completed"
        and case["ledger"][0]["digest"] == command_digest(req)
    ):
        return False
    initiations = [
        r
        for r in writer_rows(case)
        if r.get("correlation_id") == req.correlation_id and r["action"] == "write_initiated"
    ]
    if len(initiations) != 1 or initiations[0]["command_digest"] != command_digest(req):
        return False
    receipts = [
        r
        for r in rows(data, "actuation-event-validator")
        if r.get("correlation_id") == req.correlation_id
        and r["action"] == "validation_decided"
        and r["decision"] == "approve"
    ]
    if not {command_digest(req), command_digest(changed_req)} <= {
        r["command_digest"] for r in receipts
    }:
        return False
    # Both attempts must actually traverse the declared ingress, not a local ledger call.
    links = data["cloud_link"]["probe"]["remote"]["records"]
    return all(
        any(
            r.get("correlation_id") == req.correlation_id
            and r["action"] == "request_received"
            and r["requested_value"] == value
            for r in links
        )
        for value in (req.requested_value, changed_req.requested_value)
    )


def attribution(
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
        or data["errors"]
        or not data["restored"]
        or not data["consumer_restored"]
        or not data["setpoint_restoration"]["confirmed"]
    ):
        return False
    before, after = data["inventory_before"], data["inventory_after"]
    if before != after or not before["ledger_volume"]["uid"]:
        return False
    if {r["component"] for r in before["pods"].values()} != set(profile()["actors"]):
        return False
    for source in before["pods"].values():
        zone = (
            "cloud"
            if source["component"]
            in ("broker-link", "actuation-event-validator", "actuation-control-orchestrator")
            else "edge"
        )
        if any(source[k] != deployment["config"][zone][k] for k in ("context", "namespace")):
            return False
    probes = data["code_probes"]
    if {p["source"]["uid"] for p in probes} != {p["uid"] for p in before["pods"].values()}:
        return False
    for p in probes:
        if p["host"] != p["source"]["pod"] or not p["hashes"]:
            return False
        if any(
            hashlib.sha256((ROOT / path).read_bytes()).hexdigest() != h
            for path, h in p["hashes"].items()
        ):
            return False
    for path, h in data["source_hashes"].items():
        if hashlib.sha256((ROOT / path).read_bytes()).hexdigest() != h:
            return False
    if set(data["source_hashes"]) != {
        "scripts/two_cluster_command_negatives.py",
        "scripts/two_cluster_command_negative_checks.py",
        PROFILE.relative_to(ROOT).as_posix(),
    }:
        return False
    for component in ("actuation-signal-publisher", "actuation-event-validator"):
        if validate_fence(data["journal_starts"][component], data["journal_ends"][component]):
            return False
    writer_start = data["journal_starts"]["actuation-signal-publisher"]["remote"]
    writer_end = data["journal_ends"]["actuation-signal-publisher"]["remote"]
    for case in data["cases"]:
        for key in ("writer_start", "writer_end"):
            remote = case[key]["remote"]
            if remote["process_instance"] != writer_start["process_instance"] or not (
                writer_start["record_seq"] <= remote["record_seq"] <= writer_end["record_seq"]
            ):
                return False
    for component in ("actuation-signal-publisher", "actuation-event-validator"):
        source = next(p for p in before["pods"].values() if p["component"] == component)
        for key in ("journal_starts", "journal_ends"):
            remote = data[key][component]["remote"]
            if any(r["host"] != source["pod"] for r in remote["records"]):
                return False
    gateway_path = (
        "services/actuation-control-orchestrator/src/actuation_control_orchestrator/broker_link.py"
    )
    for key, zone in (("edge_link", "edge"), ("cloud_link", "cloud")):
        packet = data[key]
        source, remote = packet["source"], packet["probe"]["remote"]
        if (
            any(source[k] != deployment["config"][zone][k] for k in ("context", "namespace"))
            or remote["overflow"]
        ):
            return False
        if (
            remote["source_hashes"][gateway_path]
            != hashlib.sha256((ROOT / gateway_path).read_bytes()).hexdigest()
        ):
            return False
        if [r["record_seq"] for r in remote["records"]] != list(range(1, remote["record_seq"] + 1)):
            return False
        if any(r["host"] != source["pod"] for r in remote["records"]):
            return False
    for case in data["cases"]:
        if (
            case["id"] in profile()["approval_cases"]
            and case["route"] == "cloud-nats"
            and case["id"] != "missing_approval_cloud"
        ):
            attempt = case["attempt"]
            if not any(
                r.get("correlation_id") == attempt["correlation_id"]
                and r["action"] == "approved_write_received"
                and r["target"] == attempt["target_uns_topic"]
                and r["requested_value"] == attempt["requested_value"]
                for r in data["edge_link"]["probe"]["remote"]["records"]
            ):
                return False
    ids = [r["id"] for r in data["cases"]]
    return len(ids) == len(set(ids)) and set(ids) == set(
        profile()["approval_cases"] + profile()["ingress_cases"] + ["changed_payload_same_id"]
    )


def check_case(
    data: dict[str, Any],
    deployment: dict[str, Any],
    manifest: dict[str, Any],
    *,
    expected_config: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    checks = []

    def add(name: str, fn: Any, reason: str) -> None:
        try:
            status = "pass" if fn() else "fail"
        except EvidenceGap:
            status = "unknown"
        except (KeyError, TypeError, ValueError, OSError, AttributeError, IndexError):
            status = "unknown"
        checks.append(
            dict(
                rule=name.split(".")[0],
                check=name,
                status=status,
                reason=reason,
                scope=profile()["scope"],
                execution="executed",
                evidence=[],
            )
        )

    add(
        "C12.command_negative_attribution",
        lambda: attribution(data, deployment, manifest, expected_config=expected_config),
        "Pinned paired realization, current deployed sources, complete journal fences and restoration",
    )
    by_id = {r["id"]: r for r in data.get("cases", [])}
    for name in profile()["approval_cases"]:
        rule = "C08" if name == "expired_after_approval" else "C07"
        add(
            rule + "." + name,
            lambda name=name: (
                expired(by_id[name], data)
                if name == "expired_after_approval"
                else approval_negative(by_id[name], data)
            ),
            "Genuine approval deliberately changed or delayed; no admitted initiation, retained ledger entry or native effect",
        )
    for name in profile()["ingress_cases"]:
        add(
            "C07." + name,
            lambda name=name: ingress_negative(by_id[name]),
            "Deployed validator refuses the forged identity or changed requester",
        )
    add(
        "C09.changed_payload_same_id",
        lambda: identity_conflict(by_id["changed_payload_same_id"], data),
        "Both payloads validated through the real AMQP path; immutable ledger and one native initiation/effect remain",
    )
    if checks[0]["status"] != "pass":
        for row in checks[1:]:
            if row["status"] == "pass":
                row["status"] = "unknown"
                row["reason"] += "; realization attribution incomplete"
    return checks

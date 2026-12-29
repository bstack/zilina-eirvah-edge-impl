"""Independent staged C04/E2 evaluation; native acquisition and deployed replay stay distinct."""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

from e2_command_response import evaluate as evaluate_commands
from e2_native import evaluate as evaluate_native
from e2_semantics import evaluate_quality
from eirvah_contracts.observation import load_bindings, validate_observation
from eirvah_contracts.signals import RawSignalEnvelope
from interoperability import PROFILE as GOLDEN
from interoperability import ROOT, load_profile
from interoperability import evaluate as evaluate_replay
from two_cluster_deployment import DEFAULT_CONFIG, load

PROFILE = ROOT / "config/architecture/two-cluster-e2.json"


def profile() -> dict[str, Any]:
    result: dict[str, Any] = json.loads(PROFILE.read_text())
    return result


def data_ok(data: dict[str, Any]) -> bool:
    native = data["native"]
    gold = load_profile(GOLDEN)
    originals = {(r["protocol"], r["case"], r["signal"]): r for r in native["rows"]}
    rows = data["replay_rows"]
    keys = [(r["protocol"], r["case"], r["signal"]) for r in rows]
    if len(keys) != len(originals) or set(keys) != set(originals):
        return False
    ids = [r["input"]["correlation_id"] for r in rows]
    if len(set(ids)) != len(ids):
        return False
    bindings = load_bindings(ROOT / "config/eirvah-line-a.jsonld")
    for row in rows:
        original = originals[(row["protocol"], row["case"], row["signal"])]
        if row["source_observation"] != original["raw"]["correlation_id"]:
            return False
        body = row["input"]["payload"]
        before = original["raw"]["payload"]
        if set(body) != set(before) or any(
            body[k] != before[k] for k in body if k not in profile()["replay_rebased_fields"]
        ):
            return False
        for field in profile()["replay_rebased_fields"]:
            if datetime.fromisoformat(body[field]).tzinfo is None:
                return False
        cid = row["input"]["correlation_id"]
        if original["sample"].get("expected_error"):
            errors = [r for r in data["dlq"] if r["correlation_id"] == cid]
            if not errors or any(
                r["payload"] != RawSignalEnvelope.model_validate(body).model_dump(mode="json")
                or r["status"] != "error"
                or "stage=convert reason=ValueError" not in r["error"]["message"]
                for r in errors
            ):
                return False
            if any(
                r["payload"].get("eirvah:correlationId") == cid
                for z in ("edge", "cloud")
                for r in data["observations"][z]
            ):
                return False
            continue
        for zone in ("edge", "cloud"):
            observed = [
                r
                for r in data["observations"][zone]
                if r["payload"].get("eirvah:correlationId") == cid
            ]
            if not observed:
                return False
            for packet in observed:
                if packet["topic"] != gold["signals"][row["signal"]]["topic"]:
                    return False
                parsed = validate_observation(packet["topic"], packet["payload"], bindings)
                if (
                    type(parsed.has_simple_result) is not type(original["sample"]["expected"])
                    or not math.isclose(
                        float(parsed.has_simple_result),
                        float(original["sample"]["expected"]),
                        abs_tol=gold["absolute_tolerance"],
                        rel_tol=0,
                    )
                    or parsed.result_time != datetime.fromisoformat(body["source_timestamp"])
                    or parsed.quality != body["quality"]
                    or packet["payload"]["eirvah:position"] != body["position"]
                ):
                    return False
        if row["signal"] == "speed" and row["command"] != row["baseline_command"]:
            return False
        if row["signal"] == "speed":
            expected = {0: 22.0, 1: 26.0, 2: None}[row["case"]]
            if (row["command"] is None) != (expected is None):
                return False
            if expected is not None and (
                row["command"]["requested_value"] != expected
                or row["command"]["target_uns_topic"] != gold["command_target"]
                or row["command"]["value_type"] != "double"
            ):
                return False
    return True


def commands_ok(data: dict[str, Any], native_input: Path | None = None) -> bool:
    if (
        evaluate_commands(
            data["commands"],
            actor_names=profile()["actors"][:5],
            **({"native_input": native_input} if native_input is not None else {}),
        )["command_case"]
        != "pass"
    ):
        return False
    expected = {
        k: v
        for k, v in data["inventory_before"]["pods"].items()
        if v["component"] in profile()["actors"][:5]
    }
    if data["commands"]["inventory_before"]["pods"] != expected:
        return False
    packet = data["cloud_receipts"]
    source, journal = packet["source"], packet["probe"]["remote"]
    if journal["overflow"] or source["uid"] not in {
        p["uid"]
        for p in data["inventory_before"]["pods"].values()
        if p["component"] == "broker-link"
    }:
        return False
    replays = {(r["protocol"], r["case"]): r for r in data["replay_rows"] if r["signal"] == "speed"}
    for row in data["commands"]["rows"]:
        receipts = [
            r
            for r in journal["records"]
            if r["action"] == "request_received"
            and r["correlation_id"] == row["command"]["correlation_id"]
        ]
        if not receipts or any(
            r["host"] != source["pod"]
            or r["target"] != row["command"]["target_uns_topic"]
            or r["requested_value"] != row["command"]["requested_value"]
            for r in receipts
        ):
            return False
        replay = replays[(row["protocol"], row["case"])]
        if row["source_observation"] != replay["source_observation"]:
            return False
        if any(
            row["derived_command"][k] != replay["command"][k]
            for k in ("target_uns_topic", "requested_value", "value_type")
        ):
            return False
    return True


def attribution(
    data: dict[str, Any],
    deployment: dict[str, Any],
    manifest: dict[str, Any],
    *,
    expected_config: dict[str, Any] | None = None,
    native_input: Path | None = None,
) -> bool:
    if (
        data["profile_sha256"] != hashlib.sha256(PROFILE.read_bytes()).hexdigest()
        or data["deployment"] != deployment
        or data["manifest"] != manifest
        or deployment["config"]
        != (load(DEFAULT_CONFIG) if expected_config is None else expected_config)
        or data["errors"]
        or not data["restored"]
    ):
        return False
    before, after = data["inventory_before"], data["inventory_after"]
    if before != after or {r["component"] for r in before["pods"].values()} != set(
        profile()["actors"]
    ):
        return False
    if not before["ledger_volume"]["uid"]:
        return False
    cloud = {"broker-link", "actuation-control-orchestrator", "actuation-event-validator"}
    for row in before["pods"].values():
        zone = "cloud" if row["component"] in cloud else "edge"
        if any(row[k] != deployment["config"][zone][k] for k in ("context", "namespace")):
            return False
    probes = data["code_probes"]
    if {r["source"]["uid"] for r in probes} != {r["uid"] for r in before["pods"].values()}:
        return False
    for probe in probes:
        if probe["host"] != probe["source"]["pod"] or not probe["hashes"]:
            return False
        if any(
            hashlib.sha256((ROOT / p).read_bytes()).hexdigest() != h
            for p, h in probe["hashes"].items()
        ):
            return False
    return native_input_matches(data, native_input)


def native_input_matches(data, native_input=None):
    path = native_input if native_input is not None else Path(data["commands"]["native_input"])
    return (
        json.loads(path.read_text()) == data["native"]
        and hashlib.sha256(path.read_bytes()).hexdigest() == data["commands"]["native_sha256"]
        and hashlib.sha256(json.dumps(data["native"], sort_keys=True).encode()).hexdigest()
        == data["native_content_sha256"]
    )


def check_case(
    data: dict[str, Any],
    deployment: dict[str, Any],
    manifest: dict[str, Any],
    *,
    expected_config: dict[str, Any] | None = None,
    native_input: Path | None = None,
) -> list[dict[str, Any]]:
    if not isinstance(data, dict):
        data = {}
    checks = []
    cases: list[tuple[str, Callable[[], bool], str]] = [
        (
            "C04.native_and_addition",
            lambda: (
                evaluate_native(data["native"])["native_case"] == "pass"
                and data["native"]["source_addition_requested"]
            ),
            "Fresh isolated native acquisition and gateway-alias evidence independently passes",
        ),
        (
            "C04.golden_and_quality",
            lambda: (
                evaluate_replay(data["golden"])["preparation"] == "pass"
                and evaluate_quality(data["quality"])["quality_case"] == "pass"
            ),
            "Existing canonical/source-specific golden and quality matrices independently pass",
        ),
        (
            "C04.deployed_meaning",
            lambda: data_ok(data),
            "All native-derived replay IDs preserve meaning through deployed edge pipeline and both MQTT brokers; over-range values reach DLQ",
        ),
        (
            "C04.paired_response",
            lambda: commands_ok(data, native_input),
            "Six source-linked authenticated operator commands and simulated response retain the existing 45-second profile",
        ),
        (
            "C12.e2_attribution",
            lambda: attribution(
                data,
                deployment,
                manifest,
                expected_config=expected_config,
                native_input=native_input,
            ),
            "Paired realization, stable pod/image/config/PVC identity, source hashes and restoration",
        ),
    ]
    for name, fn, reason in cases:
        try:
            status = "pass" if fn() else "fail"
        except (KeyError, TypeError, ValueError, OSError, IndexError, AttributeError):
            status = "unknown"
        if data.get("errors") or not data.get("restored"):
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
    if checks[-1]["status"] != "pass":
        for c in checks:
            if c["status"] == "pass":
                c["status"] = "unknown"
    statuses = [c["status"] for c in checks]
    checks.append(
        dict(
            rule="C04",
            check="C04.experiment",
            status="fail"
            if "fail" in statuses
            else "pass"
            if set(statuses) == {"pass"}
            else "unknown",
            reason="Selected staged interoperability only; continuous automatic lineage and controlled comparisons remain separate",
            scope=profile()["scope"],
            execution="executed",
            evidence=[],
        )
    )
    return checks

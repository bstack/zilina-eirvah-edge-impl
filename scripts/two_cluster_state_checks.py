"""Independent C05 oracle: compare inputs, durable positions and actual snapshots."""

from __future__ import annotations

import hashlib
import json
import math
from datetime import datetime
from pathlib import Path
from typing import Any

from two_cluster_deployment import DEFAULT_CONFIG, load

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "config/architecture/two-cluster-state.json"
SOURCES = [
    "services/decision-agent-stub/src/decision_agent_stub/state.py",
    "services/decision-agent-stub/src/decision_agent_stub/service.py",
    "services/decision-agent-stub/src/decision_agent_stub/config.py",
    "libs/eirvah-controls/src/eirvah_controls/recovery.py",
    "libs/eirvah-contracts/src/eirvah_contracts/signals.py",
]


def profile() -> dict[str, Any]:
    result: dict[str, Any] = json.loads(PROFILE.read_text())
    return result


def instant(value: str) -> float:
    at = datetime.fromisoformat(value)
    if at.tzinfo is None:
        raise ValueError("Aware source time required")
    return at.timestamp()


def position_map(rows: list[dict[str, Any]]) -> dict[str, Any]:
    result = {r["topic"]: r for r in rows}
    if len(result) != len(rows):
        raise ValueError("Duplicate stored topic")
    return result


def position_matches(row: dict[str, Any], payload: dict[str, Any]) -> bool:
    p = payload["eirvah:position"]
    return bool(
        all(row[k] == p[k] for k in ("producer", "epoch", "sequence"))
        and json.loads(row["binding"])
        == [
            payload["sosa:hasSimpleResult"],
            datetime.fromisoformat(payload["sosa:resultTime"]).isoformat(),
            "good",
        ]
    )


def live_case(row: dict[str, Any], cases: dict[tuple[str, str], dict[str, Any]]) -> bool:
    stream, mode = row["stream"], row["mode"]
    topic = profile()["topics"][stream]
    body, audit = row["input"], row["audit"]
    before = position_map(row["before_positions"])
    after = position_map(row["after_positions"])
    if (
        audit["payload"] != body
        or audit["correlation"] != body["eirvah:correlationId"]
        or audit["topic"] != topic
    ):
        return False
    if set(before) != set(after) or any(before[k] != after[k] for k in before if k != topic):
        return False
    expected = (
        "accepted"
        if mode in ("accepted", "recovered")
        else "duplicate"
        if mode == "duplicate"
        else "position_conflict"
        if mode.startswith("conflict_")
        else "bad_quality"
    )
    if audit["decision"] != {"accepted": mode in ("accepted", "recovered"), "reason": expected}:
        return False
    if body["eirvah:quality"] != (
        "bad" if mode in ("initial_unknown", "bad_quality", "aged_out") else "good"
    ):
        return False
    snapshot = audit["snapshot"]
    if mode == "initial_unknown":
        return (
            snapshot == dict(status="unknown", value=None, source_timestamp=None)
            and before == after
        )
    base = body if mode in ("accepted", "recovered") else row["baseline"]
    if mode in ("accepted", "recovered"):
        if body["eirvah:position"]["sequence"] != before[topic]["sequence"] + 1 or any(
            body["eirvah:position"][k] != before[topic][k] for k in ("producer", "epoch")
        ):
            return False
    elif before != after:
        return False
    if mode == "duplicate":
        delta = {k for k in set(body) | set(base) if body.get(k) != base.get(k)}
        if delta != {"eirvah:correlationId"}:
            return False
    if mode.startswith("conflict_"):
        field = "sosa:hasSimpleResult" if mode == "conflict_value" else "sosa:resultTime"
        delta = {k for k in set(body) | set(base) if body.get(k) != base.get(k)}
        if delta != {field, "eirvah:correlationId"}:
            return False
    age = audit["at"] - instant(base["sosa:resultTime"])
    expected_status = (
        "fresh" if 0 <= age <= profile()["max_age_s"] else "stale" if age >= 0 else "unknown"
    )
    if mode == "aged_out" and age <= profile()["max_age_s"]:
        return False
    if (
        mode in ("accepted", "recovered", "duplicate", "conflict_value", "conflict_time")
        and expected_status != "fresh"
    ):
        return False
    return bool(
        snapshot["status"] == expected_status
        and snapshot["value"] == base["sosa:hasSimpleResult"]
        and type(snapshot["value"]) is type(base["sosa:hasSimpleResult"])
        and instant(snapshot["source_timestamp"]) == instant(base["sosa:resultTime"])
        and snapshot["quality"] == "good"
        and snapshot["position"] == base["eirvah:position"]
        and position_matches(after[topic], base)
    )


def component_case(row: dict[str, Any], data: dict[str, Any]) -> bool:
    mode = row["mode"]
    age = instant(row["now"]) - instant(row["at"])
    limit = profile()["max_age_s"]
    eps = profile()["epsilon_s"]
    expected_age = {
        "age_before": limit - eps,
        "age_equal": limit,
        "age_after": limit + eps,
        "age_future": -eps,
        "snapshot_before": limit - eps,
        "snapshot_equal": limit,
        "snapshot_after": limit + eps,
    }
    if mode in expected_age and not math.isclose(age, expected_age[mode], abs_tol=1e-6, rel_tol=0):
        return False
    snapshot, decision = row["snapshot"], row["decision"]
    if mode in (
        "initial_unknown",
        "restart_unknown",
        "restart_duplicate",
        "restart_conflict",
        "age_after",
        "age_future",
    ):
        if snapshot != dict(status="unknown", value=None, source_timestamp=None):
            return False
    else:
        if snapshot["status"] != ("stale" if mode == "snapshot_after" else "fresh"):
            return False
        if (
            snapshot["value"] != row["value"]
            or instant(snapshot["source_timestamp"]) != instant(row["at"])
            or snapshot["position"] != row["position"]
        ):
            return False
    reason = (
        "accepted"
        if mode in ("age_before", "age_equal", "restart_recovered") or mode.startswith("snapshot_")
        else "not_observed"
        if mode in ("initial_unknown", "restart_unknown")
        else "stale"
        if mode == "age_after"
        else "future"
        if mode == "age_future"
        else "duplicate"
        if mode == "restart_duplicate"
        else "position_conflict"
    )
    if decision != {"accepted": reason == "accepted", "reason": reason}:
        return False
    if mode.startswith("restart_"):
        reopened = data["reopens"][row["stream"]]
        if not reopened["before"] or reopened["before"] != reopened["after"]:
            return False
    positions = row["positions"]
    if mode in ("initial_unknown", "age_after", "age_future"):
        return bool(positions == [])
    if len(positions) != 1:
        return False
    stored = positions[0]
    if stored["topic"] != profile()["topics"][row["stream"]]:
        return False
    if mode.startswith("restart_") and mode != "restart_recovered":
        reference = next(
            r for r in data["cases"] if r["stream"] == row["stream"] and r["mode"] == "age_equal"
        )
        return bool(stored == reference["positions"][0])
    body = {
        "eirvah:position": row["position"],
        "sosa:hasSimpleResult": row["value"],
        "sosa:resultTime": row["at"],
    }
    return position_matches(stored, body)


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
    ):
        return False
    expected_sources = {
        "scripts/two_cluster_state.py",
        "scripts/two_cluster_state_checks.py",
        "scripts/c05_state_probe.py",
        PROFILE.relative_to(ROOT).as_posix(),
    }
    if set(data["source_hashes"]) != expected_sources or any(
        hashlib.sha256((ROOT / p).read_bytes()).hexdigest() != h
        for p, h in data["source_hashes"].items()
    ):
        return False
    for role in ("decision-agent-stub", "modbus-data-subscriber"):
        a, b = data["actors_before"][role], data["actors_after"][role]
        if not a["ready"] or not b["ready"] or not a["volumes"] or a["uid"] == b["uid"]:
            return False
        if any(a[k] != b[k] for k in ("images", "volumes", "context", "namespace")):
            return False
        if any(a[k] != deployment["config"]["edge"][k] for k in ("context", "namespace")):
            return False
    consumer = data["consumer_under_test"]
    if consumer != data["actors_after"]["decision-agent-stub"]:
        return False
    if (
        data["consumer_ready"]["source"] != consumer
        or data["consumer_ready"]["receipt"]["event"] != "decision_agent_ready"
    ):
        return False
    if data["cloud_before"] != data["cloud_after"] or any(
        data["cloud_before"][k] != deployment["config"]["cloud"][k]
        for k in ("context", "namespace")
    ):
        return False
    for name in ("initial", "restarted", "live", "component", "restoration"):
        probe = data[name]
        if probe["errors"]:
            return False
        pod = (
            data["actors_before"]["decision-agent-stub"]["pod"]
            if name == "initial"
            else consumer["pod"]
        )
        for moment in ("before", "after"):
            meta = probe[moment]
            if meta["host"] != pod or meta["policy"] != dict(
                require_positions=True,
                max_age_s=profile()["max_age_s"],
                inbox_path="/var/lib/eirvah/consumer.sqlite3",
            ):
                return False
            if set(meta["source_hashes"]) != set(SOURCES) or any(
                hashlib.sha256((ROOT / p).read_bytes()).hexdigest() != h
                for p, h in meta["source_hashes"].items()
            ):
                return False
        if probe["before"]["clock"]["domain"] != probe["after"]["clock"]["domain"]:
            return False
    initial = data["initial"]["inventory"]
    restarted = data["restarted"]["inventory"]
    if initial["db_id"] != restarted["db_id"] or initial["positions"] != restarted["positions"]:
        return False
    for name, modes in (
        ("live", profile()["live_modes"]),
        ("component", profile()["component_modes"]),
    ):
        ids = [(r["stream"], r["mode"]) for r in data[name]["cases"]]
        if len(set(ids)) != len(ids) or set(ids) != {
            (s, m) for s in profile()["topics"] for m in modes
        }:
            return False
    conditions = {(r["stream"], r["condition_for"]): r for r in data["live"]["preconditions"]}
    if len(conditions) != len(data["live"]["preconditions"]) or set(conditions) != {
        (s, m) for s in profile()["topics"] for m in profile()["fresh_modes"]
    }:
        return False
    for row in data["live"]["cases"]:
        if (
            row["mode"] in profile()["fresh_modes"]
            and row["baseline"] != conditions[(row["stream"], row["mode"])]["input"]
        ):
            return False
        if (
            row["mode"] == "aged_out"
            and row["baseline"] != conditions[(row["stream"], "bad_quality")]["input"]
        ):
            return False
    if any(
        r["db_id"] != initial["db_id"]
        for r in data["live"]["cases"] + data["live"]["preconditions"]
    ):
        return False
    cids = [
        r["input"]["eirvah:correlationId"]
        for r in data["live"]["cases"] + data["live"]["preconditions"]
    ]
    return (
        len(cids) == len(set(cids))
        and data["component"]["database_scope"]
        == "isolated_temporary_databases; live inbox never opened writable"
    )


def relay(data: dict[str, Any]) -> bool:
    observations = data["cloud_observations"]
    for case in data["live"]["cases"] + data["live"].get("preconditions", []):
        cid = case["input"]["eirvah:correlationId"]
        copies = [r for r in observations if r["payload"].get("eirvah:correlationId") == cid]
        if not copies or any(
            r["topic"] != profile()["topics"][case["stream"]] or r["payload"] != case["input"]
            for r in copies
        ):
            return False
    return True


def restored(data: dict[str, Any]) -> bool:
    if not data["restored"] or data["original_replicas"] != {
        "decision-agent-stub": 1,
        "modbus-data-subscriber": 1,
    }:
        return False
    before = data["initial"]["inventory"]
    after = data["restoration"]["inventory"]
    if before["db_id"] != after["db_id"]:
        return False
    a, b = position_map(before["positions"]), position_map(after["positions"])
    wall = data["restoration"]["after"]["clock"]["wall"]
    return all(
        b[t]["producer"] == a[t]["producer"]
        and b[t]["epoch"] > a[t]["epoch"]
        and after["templates"][s]["eirvah:position"]["epoch"] == b[t]["epoch"]
        and 0 <= wall - instant(after["templates"][s]["sosa:resultTime"]) <= profile()["max_age_s"]
        for s, t in profile()["topics"].items()
    )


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

    def add(name: str, fn: Any, scope: str) -> None:
        try:
            status = "pass" if fn() else "fail"
        except (KeyError, TypeError, ValueError, AttributeError, OSError, IndexError):
            status = "unknown"
        checks.append(
            dict(
                rule=name.split(".")[0],
                check=name,
                status=status,
                reason=scope,
                scope=profile()["scope"],
                execution="executed",
                evidence=[],
            )
        )

    add(
        "C12.state_attribution",
        lambda: attribution(data, deployment, manifest, expected_config=expected_config),
        "Pinned source/policy, actual consumer restart, retained positions and isolated component databases",
    )
    live = {(r["stream"], r["mode"]): r for r in data.get("live", {}).get("cases", [])}
    component = {(r["stream"], r["mode"]): r for r in data.get("component", {}).get("cases", [])}
    for stream in profile()["topics"]:
        for mode in profile()["live_modes"]:
            add(
                "C05.live." + stream + "." + mode,
                lambda stream=stream, mode=mode: live_case(live[(stream, mode)], live),
                "Actual MQTT input, consumer audit, unchanged/advanced position and latest-state snapshot",
            )
        for mode in profile()["component_modes"]:
            add(
                "C05.boundary." + stream + "." + mode,
                lambda stream=stream, mode=mode: component_case(
                    component[(stream, mode)], data["component"]
                ),
                "Production state/store code in deployed container, private database and explicit injected time",
            )
    preconditions = {
        (r["stream"], r["condition_for"]): r for r in data.get("live", {}).get("preconditions", [])
    }
    for stream in profile()["topics"]:
        for mode in profile()["fresh_modes"]:
            add(
                "C05.precondition." + stream + "." + mode,
                lambda stream=stream, mode=mode: (
                    preconditions[(stream, mode)]["mode"] == "accepted"
                    and live_case(preconditions[(stream, mode)], live)
                ),
                "Fresh next-position sample actually accepted immediately before the negative input",
            )
    add(
        "C05.cloud_delivery",
        lambda: relay(data),
        "Every selected canonical input also observed unchanged at the cloud MQTT broker",
    )
    add(
        "C05.source_restoration",
        lambda: restored(data),
        "Actual source restarts into a later epoch and restores fresh state without replacing history",
    )
    if checks[0]["status"] != "pass":
        for row in checks[1:]:
            if row["status"] == "pass":
                row["status"] = "unknown"
                row["reason"] += "; realization attribution incomplete"
    return checks

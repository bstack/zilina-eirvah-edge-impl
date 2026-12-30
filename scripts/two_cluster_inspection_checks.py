"""Independent selected C06 checks; incomplete evidence never implies successful delivery."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path
from typing import Any

from c06_inspection_probe import SOURCES
from eirvah_contracts.actuation import ActuationRequest
from eirvah_contracts.authorization import command_digest
from eirvah_contracts.inspection import BottleInspection, inspection_digest
from eirvah_controls.recovery import canonical
from two_cluster_deployment import DEFAULT_CONFIG, load

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "config/architecture/two-cluster-inspection.json"


def profile() -> dict[str, Any]:
    value: dict[str, Any] = json.loads(PROFILE.read_text())
    return value


def body_digest(body: dict[str, Any]) -> str:
    normalized = BottleInspection.model_validate(body).model_dump(mode="json")
    return hashlib.sha256(canonical(normalized).encode()).hexdigest()


def assess_coverage(cohort: dict[str, Any]) -> dict[str, Any]:
    """Reconcile a closed source-serial window; withheld ownership is unknown, not loss."""
    try:
        start = cohort["start"]
        source = cohort["source"]
        inbox = {r["id"]: r for r in cohort["consumer"]["inspections"]}
        writer = {r["command_id"]: r for r in cohort["writer"]["rows"]}
        events = source["events"]
        ids = [r["id"] for r in events]
        count = int(source["meta"]["created"]) - int(start["meta"]["created"])
        serials = list(range(start["last_serial"] + 1, source["last_serial"] + 1))
        if count <= 0:
            return dict(status="unknown", reason="No generated cohort", missing=[])
        if (
            len(set(ids)) != len(ids)
            or len(events) != count
            or [r["serial"] for r in events] != serials
        ):
            return dict(
                status="fail", reason="Source serial/count evidence is inconsistent", missing=[]
            )
        if source["meta"]["db_id"] != start["meta"]["db_id"]:
            return dict(status="unknown", reason="Source database changed", missing=ids)
        if len(source["effects"]) != source["last_effect"] - start["last_effect"]:
            return dict(status="fail", reason="Native effect evidence is incomplete", missing=[])
        missing = [identity for identity in ids if identity not in inbox]
        if missing or source["pending"] or any(not r["received"] for r in events):
            return dict(
                status="unknown", reason="Delivery/ownership is incomplete", missing=missing
            )
        completed = []
        for event in events:
            row = inbox[event["id"]]
            if row["digest"] != body_digest(event["payload"]) or row["payload"] != event["payload"]:
                return dict(status="fail", reason="Owned inspection meaning changed", missing=[])
            if row["disposition"] in ("pending", "unknown"):
                return dict(
                    status="unknown",
                    reason="Inspection outcome remains unresolved",
                    missing=[event["id"]],
                )
            if row["disposition"] == "completed":
                cmd = ActuationRequest.model_validate(row["command"])
                stored = writer.get(cmd.correlation_id)
                if stored is None:
                    return dict(
                        status="unknown",
                        reason="Completed command ledger evidence missing",
                        missing=[cmd.correlation_id],
                    )
                deadline = (
                    datetime.fromisoformat(event["payload"]["inspected_at"]).timestamp()
                    + profile()["max_age_s"]
                )
                if (
                    stored["state"] != "completed"
                    or stored["digest"] != command_digest(cmd)
                    or cmd.requested_value != event["payload"]["bottle_id"]
                    or cmd.target_uns_topic != profile()["reject_topic"]
                    or cmd.requester != "decision-agent-stub"
                    or cmd.deadline is None
                    or cmd.deadline.timestamp() != deadline
                ):
                    return dict(
                        status="fail", reason="Inspection/command binding changed", missing=[]
                    )
                completed.append(row)
            elif (
                row["disposition"] in ("passed", "expired", "future", "bottle_duplicate")
                and row["command_id"] is not None
            ):
                return dict(
                    status="fail", reason="Non-actionable inspection owns a command", missing=[]
                )
        effects = [
            r
            for r in source["effects"]
            if r["payload"]["target"] == 28 and r["payload"]["status"] == 1
        ]
        delta = (
            source["state"]["block"]["reject"]["count"] - start["state"]["block"]["reject"]["count"]
        )
        if len(effects) != len(completed) or delta != len(effects):
            return dict(
                status="fail",
                reason="Rejection effects and completed commands disagree",
                missing=[],
            )
        for row in completed:
            matches = [
                r
                for r in effects
                if r["payload"]["value"] == row["payload"]["bottle_id"]
                and r["payload"]["after_count"] - r["payload"]["before_count"] == 1
            ]
            if len(matches) != 1:
                return dict(status="fail", reason="Bottle effect is not unique", missing=[])
        # Identity/sequence/effect reconciliation does not subtract clocks across hosts.
        # Latency and cross-host deadline margins require separate calibrated timing evidence.
        domains = [cohort[k]["clock"]["domain"] for k in ("source", "consumer", "writer")]
        if not all(isinstance(domain, str) and bool(domain) for domain in domains):
            return dict(
                status="unknown", reason="Actor clock provenance not established", missing=[]
            )
        return dict(
            status="pass",
            reason="All generated IDs owned and terminal; effects reconciled",
            missing=[],
            generated=count,
            completed=len(completed),
        )
    except (KeyError, TypeError, ValueError, AttributeError):
        return dict(status="unknown", reason="Required cohort evidence unavailable", missing=[])


def live_case(row: dict[str, Any], data: dict[str, Any]) -> bool:
    name = row["name"]
    body = BottleInspection.model_validate(row["event"])
    after = row["after"]
    payload = row["payload"]
    if (
        json.loads(payload["sosa:hasSimpleResult"]) != row["event"]
        or datetime.fromisoformat(payload["sosa:resultTime"]) != body.inspected_at
        or payload["eirvah:unit"] != "json"
        or payload["eirvah:quality"] != "good"
    ):
        return False
    if after is None or after["command_id"] is not None or after["command"] is not None:
        return False
    if name.startswith("conflict_"):
        if row["before"] != after or after["digest"] == body_digest(row["event"]):
            return False
        barrier = next(b for b in data["barriers"] if b["name"] == "barrier-" + name)
        if not live_case(barrier, data):
            return False
        receipts = [
            r for r in data["receipts"] if row["receipt_start"] < r["serial"] <= row["receipt_end"]
        ]
        if any(r["receipt"]["event_digest"] == row["digest"] for r in receipts):
            return False
        logs = data["logs"]
        a = next(
            i
            for i, r in enumerate(logs)
            if r.get("event") == "observation_contract_valid"
            and r.get("correlation_id") == row["payload"]["eirvah:correlationId"]
        )
        b = next(
            i
            for i, r in enumerate(logs)
            if i > a
            and r.get("event") == "observation_contract_valid"
            and r.get("correlation_id") == barrier["payload"]["eirvah:correlationId"]
        )
        return any(
            r.get("event") == "message_processing_error" and r.get("error_type") == "ValueError"
            for r in logs[a + 1 : b]
        )
    if after["digest"] != body_digest(row["event"]) or json.loads(
        after["payload"]
    ) != body.model_dump(mode="json"):
        return False
    expected = "future" if name == "future" else "expired" if name == "expired" else "passed"
    if after["disposition"] != expected:
        return False
    if name in ("duplicate", "expired_duplicate") and row["before"] != after:
        return False
    receipts = [
        r
        for r in data["receipts"]
        if row["receipt_start"] < r["serial"] <= row["receipt_end"]
        and r["receipt"]["event_digest"] == inspection_digest(body)
    ]
    return bool(
        receipts
        and all(
            r["verified"]
            and r["receipt"]["signature"] == "[redacted]"
            and r["receipt"]["inspection_id"] == body.inspection_id
            for r in receipts
        )
    )


def component_case(row: dict[str, Any]) -> bool:
    name = row["name"]
    age = profile()["max_age_s"]
    retention = profile()["retention_s"]
    eps = profile()["epsilon_s"]
    if name.startswith("age_"):
        delta = row["now"] - datetime.fromisoformat(row["event"]["inspected_at"]).timestamp()
        expected_delta = {
            "age_zero": 0,
            "age_before": age - eps,
            "age_equal": age,
            "age_after": age + eps,
            "age_future": -eps,
        }[name]
        if abs(delta - expected_delta) > 1e-6:
            return False
        expected = (
            "future"
            if name == "age_future"
            else "expired"
            if name in ("age_equal", "age_after")
            else "pending"
        )
        return row["row"]["disposition"] == expected and (row["row"]["command_id"] is not None) == (
            expected == "pending"
        )
    if name == "duplicate":
        return row["before"] == row["after"] and row["before"]["command_id"] is not None
    if name.startswith("conflict_"):
        return bool(
            row["error"] == "inspection identity conflict"
            and row["before"] == row["after"]
            and body_digest(row["event"]) != body_digest(row["original"])
        )
    if name in ("bottle_duplicate", "new_session", "sequence_gap"):
        return bool(
            row["row"]["disposition"]
            == ("bottle_duplicate" if name == "bottle_duplicate" else "pending")
            and (row["row"]["command_id"] is None) == (name == "bottle_duplicate")
        )
    if name == "consumer_capacity":
        return bool(
            len(row["before"]) == profile()["pending_capacity"]
            and all(r["disposition"] == "pending" for r in row["before"])
            and row["after"] == row["before"]
            and row["error"] == "consumer command outbox capacity reached"
            and row["released"]["disposition"] == "pending"
            and row["pending_final"] == profile()["pending_capacity"]
            and row["final_count"] == profile()["pending_capacity"] + 1
        )
    if name.startswith(("consumer_retention_", "pending_window_", "source_retention_")):
        label = name.rsplit("_", 1)[1]
        at = row["at"] if name.startswith("source_") else row["now"]
        expected = retention + {"before": -eps, "equal": 0, "after": eps}[label]
        if abs(at - row["original_at"] - expected) > 1e-6:
            return False
    if name.startswith("consumer_retention_"):
        present = name != "consumer_retention_after"
        return bool(
            (row["passed"] is not None) == present and row["pending"] == row["original_pending"]
        )
    if name == "expired_replay":
        return row["row"]["disposition"] == "expired" and row["row"]["command_id"] is None
    if name.startswith("pending_window_"):
        expired = name == "pending_window_after"
        return bool(
            row["row"]["disposition"] == ("unknown" if expired else "pending")
            and len(row["ready"]) == (0 if expired else 1)
            and all(
                row["row"][k] == row["original"][k]
                for k in ("id", "digest", "command_id", "command")
            )
        )
    if name == "source_capacity":
        limit = profile()["source_capacity"]
        before = row["before"]
        final = row["final"]
        return bool(
            len(before) == limit
            and len({r["id"] for r in before}) == limit
            and row["after"] == before
            and row["stats_before"] == row["stats_after"]
            and row["stats_after"]["pending"] == limit
            and row["state_after"] == {"marker": "original"}
            and row["error"] == "source outbox capacity reached"
            and row["released"]["pending"] == limit
            and row["released"]["created"] == limit + 1
            and len(final) == limit + 1
            and final[0]["received"] == 1
            and final[-1]["id"] == row["overflow"]["inspection_id"]
        )
    if name == "source_identity":
        return bool(
            row["before"] == row["duplicate"] == row["after"]
            and row["head"] == row["original"]
            and row["state"] == {"marker": "original"}
            and row["error"] == "immutable source event identity conflict"
        )
    if name.startswith("source_retention_"):
        return bool(
            row["unreceived"] in row["ids"]
            and (row["acked"] in row["ids"]) == (name != "source_retention_after")
            and row["head"]["inspection_id"] == row["unreceived"]
        )
    if name == "session_wrap":
        return bool(
            row["before"]["inspection_id"] == "ffffffffffffffff:ffff"
            and row["after"]["inspection_id"] == "0000000000000001:0001"
        )
    return False


def attributable(
    data: dict[str, Any],
    deployment: dict[str, Any],
    manifest: dict[str, Any],
    *,
    expected_config: dict[str, Any] | None = None,
) -> bool:
    if (
        data["deployment"] != deployment
        or data["manifest"] != manifest
        or deployment["config"]
        != (load(DEFAULT_CONFIG) if expected_config is None else expected_config)
        or data["errors"]
        or not data["restored"]
    ):
        return False
    if data["profile_sha256"] != hashlib.sha256(PROFILE.read_bytes()).hexdigest():
        return False
    expected = {
        "scripts/two_cluster_inspection.py",
        "scripts/two_cluster_inspection_checks.py",
        "scripts/c06_inspection_probe.py",
        PROFILE.relative_to(ROOT).as_posix(),
    }
    if set(data["source_hashes"]) != expected or any(
        hashlib.sha256((ROOT / p).read_bytes()).hexdigest() != h
        for p, h in data["source_hashes"].items()
    ):
        return False
    for role, a in data["actors_before"].items():
        b = data["actors_after"][role]
        zone = (
            "cloud"
            if role
            in ("broker-link", "actuation-event-validator", "actuation-control-orchestrator")
            else "edge"
        )
        if (
            not a["ready"]
            or not b["ready"]
            or any(a[k] != b[k] for k in ("images", "volumes", "context", "namespace"))
        ):
            return False
        if any(a[k] != deployment["config"][zone][k] for k in ("context", "namespace")):
            return False
        if role != "modbus-data-subscriber" and a["uid"] != b["uid"]:
            return False
    if (
        not data["actors_before"]["actuation-signal-publisher"]["volumes"]
        or not data["actors_before"]["decision-agent-stub"]["volumes"]
    ):
        return False
    if any(
        data["restored_controls"][k] != data["original_controls"][k]
        for k in ("running", "faulted", "setpoint")
    ):
        return False
    consumer = data["actors_before"]["decision-agent-stub"]
    for key in ("consumer_metadata", "live", "component"):
        probe = data[key]
        if probe["errors"]:
            return False
        for moment in ("before", "after"):
            meta = probe[moment]
            expected_pod = (
                data["component_pod"]["metadata"]["name"] if key == "component" else consumer["pod"]
            )
            if meta["host"] != expected_pod or meta["policy"] != dict(
                max_age_s=profile()["max_age_s"],
                inbox_path="/var/lib/eirvah/consumer.sqlite3",
                require_positions=True,
            ):
                return False
            if set(meta["source_hashes"]) != set(SOURCES) or any(
                hashlib.sha256((ROOT / p).read_bytes()).hexdigest() != h
                for p, h in meta["source_hashes"].items()
            ):
                return False
    component = data["component_pod"]
    if (
        not data["component_removed"]
        or component["metadata"]["labels"].get("eirvah.uniza/purpose") != "c06-component-probe"
    ):
        return False
    if [c["imageID"] for c in component["status"]["containerStatuses"]] != consumer["images"]:
        return False
    if (
        component["spec"].get("volumes")
        or component["spec"].get("automountServiceAccountToken") is not False
    ):
        return False
    if data["consumer_db"] != data["consumer_db_after"]:
        return False
    for sample in data["actor_samples"]:
        if sample["actor"]["uid"] != data["actors_before"][sample["actor"]["component"]]["uid"]:
            return False
        if not sample["hashes"] or any(
            hashlib.sha256((ROOT / p).read_bytes()).hexdigest() != h
            for p, h in sample["hashes"].items()
        ):
            return False
    link = data["cloud_link"]
    gateway = (
        "services/actuation-control-orchestrator/src/actuation_control_orchestrator/broker_link.py"
    )
    if any(link["source"][k] != deployment["config"]["cloud"][k] for k in ("context", "namespace")):
        return False
    if (
        link["probe"]["remote"]["source_hashes"][gateway]
        != hashlib.sha256((ROOT / gateway).read_bytes()).hexdigest()
    ):
        return False
    source_meta = data["source_metadata"]
    if (
        source_meta["errors"]
        or source_meta["before"]["host"] != data["actors_before"]["modbus-simulator"]["pod"]
        or source_meta["before"]["policy"]
        != dict(
            outbox_capacity=profile()["source_capacity"],
            journal_path="/var/lib/eirvah/source.sqlite3",
        )
    ):
        return False
    for moment in ("before", "after"):
        if set(source_meta[moment]["source_hashes"]) != set(SOURCES) or any(
            hashlib.sha256((ROOT / p).read_bytes()).hexdigest() != h
            for p, h in source_meta[moment]["source_hashes"].items()
        ):
            return False
    for group, names in (
        ("live", profile()["live_cases"]),
        ("component", profile()["component_cases"]),
    ):
        ids = [r["name"] for r in data[group]["cases"]]
        if len(set(ids)) != len(ids) or set(ids) != set(names):
            return False
    if (
        len(data["live"]["barriers"]) != 3
        or data["component"]["database_scope"]
        != "isolated_temporary_databases; no live database opened writable"
    ):
        return False
    before, after = data["negative_before"], data["negative_after"]
    return not (
        before["last_effect"] != after["last_effect"]
        or before["meta"]["db_id"] != after["meta"]["db_id"]
    )


def relay(data: dict[str, Any]) -> bool:
    for row in data["live"]["cases"] + data["live"]["barriers"]:
        cid = row["payload"]["eirvah:correlationId"]
        copies = [
            r for r in data["cloud_observations"] if r["payload"].get("eirvah:correlationId") == cid
        ]
        if not copies or any(
            r["topic"] != profile()["inspection_topic"] or r["payload"] != row["payload"]
            for r in copies
        ):
            return False
    return True


def command_route(data: dict[str, Any]) -> bool:
    inbox = data["complete"]["consumer"]["inspections"]
    events = {r["id"] for r in data["complete"]["source"]["events"]}
    completed = [r for r in inbox if r["id"] in events and r["disposition"] == "completed"]
    if not completed:
        return False
    packet = data["cloud_link"]
    remote = packet["probe"]["remote"]
    source = packet["source"]
    if remote["overflow"] or [r["record_seq"] for r in remote["records"]] != list(
        range(1, remote["record_seq"] + 1)
    ):
        return False
    return all(
        any(
            r.get("correlation_id") == row["command_id"]
            and r["action"] == "request_received"
            and r["host"] == source["pod"]
            and r["requested_value"] == row["payload"]["bottle_id"]
            and r["requester"] == "decision-agent-stub"
            for r in remote["records"]
        )
        for row in completed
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

    def add(name: str, fn: Any, reason: str) -> None:
        try:
            status = "pass" if fn() else "fail"
        except (
            KeyError,
            TypeError,
            ValueError,
            AttributeError,
            OSError,
            IndexError,
            StopIteration,
        ):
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
        "C12.inspection_attribution",
        lambda: attributable(data, deployment, manifest, expected_config=expected_config),
        "Pinned current sources, policy, fixture identities and restoration",
    )
    live = {r["name"]: r for r in data.get("live", {}).get("cases", [])}
    components = {r["name"]: r for r in data.get("component", {}).get("cases", [])}
    for name in profile()["live_cases"]:
        add(
            "C06.live." + name,
            lambda name=name: live_case(live[name], data["live"]),
            "Actual consumer ownership, verified receipts and ordered refusal barriers",
        )
    for name in profile()["component_cases"]:
        add(
            "C06.component." + name,
            lambda name=name: component_case(components[name]),
            "Isolated production stores with explicit injected times and declared capacities",
        )
    add(
        "C06.withheld_delivery",
        lambda: (
            assess_coverage(data["held"])["status"] == "unknown"
            and bool(assess_coverage(data["held"])["missing"])
        ),
        "Actual withheld source IDs are named as missing, not reported complete",
    )
    add(
        "C06.recovered_coverage",
        lambda: (
            assess_coverage(data["complete"])["status"] == "pass"
            and assess_coverage(data["complete"])["completed"] > 0
        ),
        "All source IDs reconcile with terminal ownership and simulated effects",
    )
    add(
        "C06.cloud_delivery",
        lambda: relay(data),
        "Every injected canonical input and barrier reaches cloud MQTT unchanged",
    )
    add(
        "C06.command_route",
        lambda: command_route(data),
        "Completed native rejection commands have real cloud ingress receipts",
    )
    for name, expected in profile()["coverage_controls"].items():
        add(
            "C06.evidence_control." + name,
            lambda name=name, expected=expected: (
                assess_coverage(data["counterexamples"][name])["status"] == expected
            ),
            "Independent evaluator detects a deliberately omitted evidence record",
        )
    if checks[0]["status"] != "pass":
        for row in checks[1:]:
            if row["status"] == "pass":
                row["status"] = "unknown"
                row["reason"] += "; realization attribution incomplete"
    return checks

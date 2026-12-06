"""Synthetic checker regressions; these fixtures are not experimental evidence."""

from __future__ import annotations

import copy
import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from deployment_evidence import check_package, extract, read_package
from eirvah_contracts.actuation import ActuationRequest
from eirvah_contracts.authorization import command_digest
from two_cluster_deployment import DEFAULT_CONFIG, architecture, load

CID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"


def make_package():
    config = load(DEFAULT_CONFIG)
    manifest = architecture(config)
    at = datetime(2026, 1, 1, tzinfo=UTC)
    command = ActuationRequest(
        correlation_id=CID,
        requester="experiment-driver",
        target_uns_topic="uniza/zilina/factory1/line_a/bottler/setpoint_unit/setpoint_temperature",
        requested_value=24.0,
        value_type="double",
        reason="checker fixture",
        requested_at=at,
        deadline=at + timedelta(seconds=10),
    )
    written = (at + timedelta(seconds=1)).isoformat()
    run = {
        "commands": [
            {
                "command": command.model_dump(mode="json"),
                "result": {"decision": "approve", "written_at": written, "replayed": False},
                "native": {"setpoint": 24.0},
            }
        ],
        "ledger": [
            {
                "command_id": CID,
                "state": "completed",
                "digest": command_digest(command),
                "result": json.dumps({"written_at": written}),
            }
        ],
        "ledger_query_ids": [CID],
        "inventory": {"pods": {}},
        "journal_starts": {},
        "journal_ends": {},
        "gateway_segments": [],
        "runtime_inventory": {},
    }
    actors = {
        "actuation-signal-publisher": (
            "edge",
            ["executor_admitted", "write_initiated", "device_acknowledged", "writer_result"],
        ),
        "actuation-event-validator": ("cloud", ["validation_decided"]),
        "actuation-control-orchestrator": ("cloud", ["pipeline_received", "outcome_published"]),
        "broker-link-edge": ("edge", ["approved_write_received"]),
        "broker-link-cloud": ("cloud", ["request_received"]),
    }
    for actor, (zone, actions) in actors.items():
        deployment = "broker-link" if actor.startswith("broker-link-") else actor
        source = {
            "component": actor,
            "pod": deployment + "-" + zone,
            "uid": "uid-" + actor,
            "node": "node-" + zone,
            **{k: config[zone][k] for k in ("context", "namespace")},
        }
        rows = []
        for seq, action in enumerate(actions, 1):
            row = {
                "event": "command_execution",
                "execution_schema": "1.0",
                "record_id": actor + "-" + str(seq),
                "component": actor,
                "host": source["pod"],
                "action": action,
                "correlation_id": CID,
                "process_instance": actor,
                "record_seq": seq,
                "monotonic_ns": seq,
                "recorded_at": written,
                "clock_domain": zone,
                "clock_uncertainty_s": None,
                "target": command.target_uns_topic,
                "requested_value": 24.0,
                "value_type": "double",
                "requester": command.requester,
                "requested_at": command.requested_at.isoformat(),
                "deadline": command.deadline.isoformat(),
                "attempt_id": "attempt",
                "approval_verified": True,
                "ingress_verified": True,
                "approved_writer": "actuation-signal-publisher",
                "approval_issued_at": written,
                "approval_fingerprint": "a" * 64,
                "command_digest": command_digest(command),
            }
            if action == "validation_decided":
                row["decision"] = "approve"
            if action in ("writer_result", "outcome_published"):
                row.update(
                    outcome="completed" if action == "writer_result" else "approve",
                    written_at=written,
                    replayed=False,
                )
            rows.append(row)
        start = {
            "remote": {"process_instance": actor, "record_seq": 0, "overflow": False, "records": []}
        }
        end = {
            "remote": {
                "process_instance": actor,
                "record_seq": len(rows),
                "overflow": False,
                "records": rows,
            }
        }
        if actor.startswith("broker-link-"):
            run["gateway_segments"].append({"source": source, "start": start, "end": end})
        else:
            run["inventory"]["pods"][actor] = source
            run["journal_starts"][actor] = start
            run["journal_ends"][actor] = end
    snapshots = {"edge": {"pods": []}, "cloud": {"pods": []}}
    for component in manifest["components"]:
        if "deployment" not in component:
            continue
        bindings = manifest["placement"]["bindings"]
        selected = bindings["components"].get(component["id"], bindings["default"])
        zone = "edge" if selected["context"] == config["edge"]["context"] else "cloud"
        snapshots[zone]["pods"].append(
            {
                "component": component["deployment"],
                "context": selected["context"],
                "namespace": selected["namespace"],
                "uid": "uid-" + component["id"],
                "pod": component["deployment"] + "-" + zone,
                "node": "node-" + zone,
                "ready": True,
                "containers": [{"imageID": "sha256:" + "1" * 64}],
            }
        )
    run["runtime_inventory"] = {"start": copy.deepcopy(snapshots), "end": copy.deepcopy(snapshots)}
    run["inventory"]["configmap_hashes"] = {}
    for actor, names in {
        "actuation-event-validator": ["actuation-policy.yaml"],
        "actuation-signal-publisher": [
            "opcua-node-to-uns-mapping.yaml",
            "opcua-node-list.yaml",
            "native-actuation-targets.yaml",
        ],
    }.items():
        info = run["inventory"]["pods"][actor]
        info["configmaps"] = [actor + "-config"]
        data = {
            name: (Path("deploy/k3s/base") / actor / name).read_bytes().decode("utf-8")
            for name in names
        }
        run["inventory"]["configmap_hashes"][
            info["context"] + "|" + info["namespace"] + "|" + actor + "-config"
        ] = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
    package = {
        "run": run,
        "deployment": {"config": config},
        "manifest": manifest,
        "errors": [],
        "commands": [],
        "records": [],
    }
    extract(package)
    return package


def refresh(package):
    package.update(commands=[], records=[])
    extract(package)
    return package


def status(package, name):
    checks, _ = check_package(package, package["manifest"])
    return [c["status"] for c in checks if c["check"] == name]


def test_complete_selected_route_and_native_evidence_pass():
    package = make_package()

    checks, _ = check_package(package, package["manifest"])

    assert checks and all(c["status"] == "pass" for c in checks)


def test_passing_summary_cannot_replace_missing_gateway_journals():
    package = make_package()
    package["run"]["outcome"] = "pass"
    package["run"]["gateway_segments"] = []
    refresh(package)

    result = status(package, "C12.route_capture")

    assert result == ["unknown"]


def test_changed_gateway_command_is_detected():
    package = make_package()
    package["run"]["gateway_segments"][0]["end"]["remote"]["records"][0]["requested_value"] = 26.0
    refresh(package)

    result = status(package, "C03.transport_binding")

    assert result == ["fail"]


def test_removed_writer_record_keeps_capture_unknown():
    package = make_package()
    package["run"]["journal_ends"]["actuation-signal-publisher"]["remote"]["records"].pop(0)
    refresh(package)

    result = status(package, "C12.route_capture")

    assert result == ["unknown"]


def test_wrong_gateway_cluster_is_a_counterexample():
    package = make_package()
    package["run"]["gateway_segments"][0]["source"]["context"] = "wrong-cluster"
    refresh(package)

    result = status(package, "C12.route_capture")

    assert result == ["fail"]


def test_missing_runtime_inventory_is_not_declared_runtime_support():
    package = make_package()
    del package["run"]["runtime_inventory"]

    result = status(package, "C13.runtime_placement")

    assert result == ["unknown"]


def test_ledger_digest_conflict_is_detected():
    package = make_package()
    package["run"]["ledger"][0]["digest"] = "0" * 64

    result = status(package, "C09.deployment_ledger")

    assert result == ["fail"]


def test_fresh_acknowledgement_without_matching_native_state_fails():
    package = make_package()
    package["run"]["commands"][0]["native"]["setpoint"] = 23.0

    result = status(package, "C10.deployment_outcomes")

    assert result == ["fail"]


def test_model_cannot_be_substituted_after_capture():
    package = make_package()
    changed = copy.deepcopy(package["manifest"])
    changed["id"] = "other-realization"

    checks, _ = check_package(package, changed)

    assert checks[0]["status"] == "fail"


def test_missing_clock_bounds_stay_unknown_in_main_evaluator():
    from conformance import check_execution

    package = make_package()
    reference = json.loads(Path("config/architecture/conformance-reference.json").read_text())

    checks = check_execution(package["records"], reference, [])

    deadlines = [c for c in checks if c["check"] == "C08.deadline"]
    assert deadlines and all(c["status"] == "unknown" for c in deadlines)


def test_missing_files_produce_unknown_evidence_not_a_pass(tmp_path):
    package, _ = read_package(tmp_path)

    checks, _ = check_package(package, {})

    assert checks and all(c["status"] == "unknown" for c in checks)


def test_multiple_authoritative_writers_are_not_accepted():
    package = make_package()
    writer = next(
        p
        for p in package["run"]["runtime_inventory"]["end"]["edge"]["pods"]
        if p["component"] == "actuation-signal-publisher"
    )
    package["run"]["runtime_inventory"]["end"]["edge"]["pods"].append(copy.deepcopy(writer))

    result = status(package, "C13.runtime_placement")

    assert result == ["fail"]


def test_configuration_hashes_cannot_be_replaced_by_a_reported_pass():
    package = make_package()
    package["run"]["outcome"] = "pass"
    package["run"]["inventory"]["configmap_hashes"] = {}

    result = status(package, "C03.runtime_configuration")

    assert result == ["unknown"]


def test_negative_case_requires_independent_native_observations():
    package = make_package()
    package["run"]["invalid_approval"] = {
        "command": package["run"]["commands"][0]["command"],
        "writer_result": {"outcome": "not_executed"},
    }
    # No complete closed refusal exists for this actually executed identity.
    refresh(package)

    checks, closed = check_package(package, package["manifest"])

    assert next(c for c in checks if c["check"] == "C02.runtime_boundary")["status"] == "fail"
    assert CID not in closed


def test_timed_out_submissions_cannot_disappear_from_route_reconciliation():
    package = make_package()
    command = copy.deepcopy(package["run"]["commands"][0]["command"])
    command["correlation_id"] = "01ARZ3NDEKTSV4RRFFQ69G5FAW"
    package["run"]["unresolved_transport_attempts"] = [{"command": command, "outcome": "unknown"}]
    refresh(package)

    checks, _ = check_package(package, package["manifest"])

    assert any(c["check"] == "C12.broker_route" and c["status"] == "unknown" for c in checks)
    assert status(package, "C12.collection_coverage") == ["unknown"]


def test_malformed_gateway_package_produces_an_explicit_input_gap(tmp_path):
    root = tmp_path / "deployment"
    run = root / "run"
    run.mkdir(parents=True)
    (root / "deployment.json").write_text("{}")
    (root / "architecture.json").write_text("{}")
    (run / "report.json").write_text(json.dumps({"gateway_segments": ["invalid segment"]}))

    package, _ = read_package(run)
    checks, _ = check_package(package, {})

    assert package["errors"]
    assert checks[0]["status"] == "unknown"

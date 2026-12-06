"""Synthetic checker regressions; these fixtures are not experimental evidence."""

from __future__ import annotations

import copy
import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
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


def timing_package():
    from deployment_timing import PROFILE, profile

    package = make_package()
    writer = package["run"]["journal_ends"]["actuation-signal-publisher"]
    base = 1_000_000_000_000
    wall = int(datetime(2026, 1, 1, tzinfo=UTC).timestamp()) * 1_000_000_000

    def snapshot(at, domain="edge", host=False):
        mono = base * (2 if host else 1) + at
        return {
            "wall_time_ns": wall + at,
            "monotonic_before_ns": mono,
            "monotonic_after_ns": mono + 1000,
            "timestamp_resolution_ns": 1000,
            "clock_domain": domain,
        }

    samples = []
    for seq, at in enumerate((900_000_000, 1_100_000_000), 1):
        samples.append(
            {
                "sequence": seq,
                "client_before": snapshot(at - 10_000_000, host=True),
                "client_after": snapshot(at + 10_000_000, host=True),
                "remote": {"clock": snapshot(at)},
            }
        )
    for row in writer["remote"]["records"]:
        row.update(
            monotonic_before_ns=base + 1_000_000_000 + row["record_seq"] * 1_000_000,
            monotonic_after_ns=base + 1_000_001_000 + row["record_seq"] * 1_000_000,
        )
    package["run"]["timing"] = {
        "schema_version": "1.0",
        "profile": profile(),
        "profile_sha256": hashlib.sha256(PROFILE.read_bytes()).hexdigest(),
        "source": copy.deepcopy(package["run"]["inventory"]["pods"]["actuation-signal-publisher"]),
        "samples": samples,
        "errors": [],
    }
    return refresh(package)


def test_timing_calibrates_derived_records_without_modifying_raw_journals():
    package = timing_package()
    raw = copy.deepcopy(package["run"])

    refresh(package)

    assert package["timing_summary"]["status"] == "pass"
    assert package["timing_summary"]["calibrated_records"] == 4
    assert package["run"] == raw
    writer_rows = [r for r in package["records"] if r["component"] == "actuation-signal-publisher"]
    assert all(0 < r["clock_uncertainty_s"] < 0.02 for r in writer_rows)
    assert all(r["raw_clock_uncertainty_s"] is None for r in writer_rows)


@pytest.mark.parametrize("deadline_s,expected", [(10, "pass"), (1.002, "unknown"), (0.5, "fail")])
def test_calibrated_deadline_interval_is_used_by_existing_evaluator(deadline_s, expected):
    from conformance import check_execution

    package = timing_package()
    deadline = (datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=deadline_s)).isoformat()
    for row in package["records"]:
        row["deadline"] = deadline
    reference = json.loads(Path("config/architecture/conformance-reference.json").read_text())

    checks = check_execution(package["records"], reference, [])

    assert [c["status"] for c in checks if c["check"] == "C08.deadline"] == [expected]


@pytest.mark.parametrize(
    "change",
    [
        "wrong_pod",
        "domain_change",
        "sequence_gap",
        "backwards",
        "missing_probe",
        "bad_number",
        "bad_profile",
        "missing_field",
    ],
)
def test_invalid_timing_cannot_supply_a_numeric_bound(change):
    package = timing_package()
    evidence = package["run"]["timing"]
    if change == "wrong_pod":
        evidence["source"]["uid"] = "replacement-pod"
    elif change == "domain_change":
        evidence["samples"][1]["remote"]["clock"]["clock_domain"] = "another-kernel"
    elif change == "sequence_gap":
        evidence["samples"][1]["sequence"] = 3
    elif change == "backwards":
        evidence["samples"][1]["client_before"]["wall_time_ns"] = 0
    elif change == "missing_probe":
        evidence["samples"].pop()
    elif change == "bad_number":
        evidence["samples"][0]["remote"]["clock"]["wall_time_ns"] = float("nan")
    elif change == "bad_profile":
        evidence["profile_sha256"] = "0" * 64
    else:
        del evidence["source"]

    refresh(package)

    assert package["timing_summary"]["status"] == "unknown"
    assert package["timing_summary"]["issues"]
    assert all(
        r["clock_uncertainty_s"] is None
        for r in package["records"]
        if r["component"] == "actuation-signal-publisher"
    )


def test_wide_timing_bracket_stays_unknown():
    package = timing_package()
    probe = package["run"]["timing"]["samples"][1]
    for snapshot in (probe["client_before"], probe["client_after"], probe["remote"]["clock"]):
        for field in ("monotonic_before_ns", "monotonic_after_ns", "wall_time_ns"):
            snapshot[field] += 10_000_000_000

    refresh(package)

    assert package["timing_summary"]["status"] == "unknown"
    assert "clock bracket too wide" in package["timing_summary"]["issues"]


def test_record_outside_probes_is_not_assigned_an_uncertainty():
    package = timing_package()
    row = package["run"]["journal_ends"]["actuation-signal-publisher"]["remote"]["records"][1]
    row["monotonic_before_ns"] = row["monotonic_after_ns"] = 1

    refresh(package)

    assert package["timing_summary"]["uncalibrated_records"] == 1
    assert "no bracketing probes" in package["timing_summary"]["issues"]


def test_incomplete_writer_fence_prevents_timing_calibration():
    package = timing_package()
    package["run"]["journal_ends"]["actuation-signal-publisher"]["remote"]["records"].pop()

    refresh(package)

    assert package["timing_summary"]["status"] == "unknown"
    assert "writer journal is incomplete" in package["timing_summary"]["issues"]


def test_reference_clock_accounts_for_coarse_monotonic_resolution(monkeypatch):
    from types import SimpleNamespace

    import deployment_timing as timing

    monkeypatch.setattr(
        timing,
        "clock_snapshot",
        lambda: {"monotonic_before_ns": 1_000_000_000, "monotonic_after_ns": 1_000_000_100},
    )
    monkeypatch.setattr(
        timing,
        "time",
        SimpleNamespace(get_clock_info=lambda clock: SimpleNamespace(resolution=0.015625)),
    )

    snapshot = timing.reference_clock()

    assert snapshot["monotonic_before_ns"] == 984_375_000
    assert snapshot["monotonic_after_ns"] == 1_015_625_100
    assert snapshot["monotonic_resolution_ns"] == 15_625_000


def test_cli_integrates_clock_evidence_and_retains_derived_records(tmp_path):
    import subprocess
    import sys

    package = timing_package()
    package["run"]["profile"] = "command-timing-only"
    package["run"]["not_run"] = ["automatic warmer response"]
    run = tmp_path / "deployment" / "rehearsal"
    run.mkdir(parents=True)
    (run / "report.json").write_text(json.dumps(package["run"]))
    (run.parent / "deployment.json").write_text(json.dumps(package["deployment"]))
    (run.parent / "architecture.json").write_text(json.dumps(package["manifest"]))
    original = (run / "report.json").read_bytes()
    output = tmp_path / "assessment"

    completed = subprocess.run(
        [
            sys.executable,
            "scripts/conformance.py",
            "--deployment-evidence",
            str(run),
            "--output",
            str(output),
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert completed.returncode == 2, completed.stderr
    report = json.loads((output / "report.json").read_text())
    assert report["deployment_timing"]["status"] == "pass"
    assert report["functional_rehearsal_profile"] == "command-timing-only"
    assert report["functional_checks_not_run"] == ["automatic warmer response"]
    assert (
        next(c["status"] for c in report["deployment_checks"] if c["check"] == "C08.deadline")
        == "pass"
    )
    assert report["overall"] == "unknown"
    assert (run / "report.json").read_bytes() == original
    derived = Path(report["derived_records"]["path"])
    assert hashlib.sha256(derived.read_bytes()).hexdigest() == report["derived_records"]["sha256"]
    assert any(p["path"].endswith("two-cluster-timing.json") for p in report["inputs"])


def test_remote_clock_probe_has_no_application_import_or_journal_side_effect(tmp_path):
    import os
    import subprocess
    import sys

    from deployment_timing import CLOCK_PROBE

    directory = tmp_path / "eirvah-execution-evidence"
    directory.mkdir()
    pointer = directory / "current.json"
    pointer.write_text('{"process_instance":"actual-writer"}')
    original = pointer.read_bytes()
    environment = {
        **os.environ,
        "TMPDIR": str(tmp_path),
        "TEMP": str(tmp_path),
        "TMP": str(tmp_path),
    }

    completed = subprocess.run(
        [sys.executable, "-S", "-c", CLOCK_PROBE],
        input='{"sequence":1}\n',
        text=True,
        capture_output=True,
        env=environment,
        timeout=10,
    )

    assert completed.returncode == 0, completed.stderr
    assert json.loads(completed.stdout)["sequence"] == 1
    assert pointer.read_bytes() == original
    assert list(directory.iterdir()) == [pointer]

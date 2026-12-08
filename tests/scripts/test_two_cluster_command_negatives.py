"""The retained oracle must detect contradictions and incomplete negative evidence."""

import copy
import hashlib
import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import two_cluster_command_negative_checks as checks
from control import build_command
from eirvah_contracts.authorization import command_digest, sign_approval
from two_cluster_command_negatives import changed_frame
from two_cluster_contracts import redacted


def probe(records):
    return {
        "remote": dict(
            process_instance="writer-instance",
            record_seq=len(records),
            records=records,
            overflow=False,
        )
    }


@pytest.fixture
def approved_case():
    req = build_command("temperature", "set", 27.0)
    approval = sign_approval(
        req, "isolated-fixture-key-with-at-least-32-bytes", "actuation-signal-publisher"
    ).model_dump(mode="json")
    original = req.model_dump(mode="json")
    row = dict(
        id="tampered_payload",
        original=original,
        attempt={**original, "requested_value": 26.0},
        route="cloud-nats",
        native_before={"setpoint": 22.0},
        native_after={"setpoint": 22.0},
        writes_before=3,
        writes_after=3,
        ledger=[],
        writer_start=probe([]),
        reply=dict(
            status="error", correlation_id=req.correlation_id, payload={"outcome": "not_executed"}
        ),
        admission=dict(
            command=original,
            fingerprint="validator-receipt-fingerprint",
            reply=dict(
                correlation_id=req.correlation_id,
                payload=dict(decision="approve", approval=redacted(approval)),
            ),
        ),
    )
    row["frame"] = redacted(changed_frame("tampered_payload", original, approval))
    row["attempt"] = row["frame"]["payload"]["command"]
    record = dict(
        record_seq=1,
        process_instance="writer-instance",
        action="writer_result",
        correlation_id=req.correlation_id,
        outcome="not_executed",
    )
    row["writer_end"] = probe([record])
    receipt = dict(
        correlation_id=req.correlation_id,
        action="validation_decided",
        decision="approve",
        approval_fingerprint="validator-receipt-fingerprint",
        ingress_verified=True,
        command_digest=command_digest(req),
        requested_value=req.requested_value,
        target=req.target_uns_topic,
    )
    data = {"journal_ends": {"actuation-event-validator": {"remote": {"records": [receipt]}}}}
    return row, data, approval


def test_genuine_approval_and_zero_effect_support_selected_tamper_case(approved_case):
    # Arrange
    row, data, _ = approved_case
    # Act
    result = checks.approval_negative(row, data)
    # Assert
    assert result is True


@pytest.mark.parametrize(
    "defect",
    [
        "native",
        "counter",
        "ledger",
        "initiation",
        "admission",
        "missing_record",
        "receipt",
        "extra_change",
        "reply_id",
    ],
)
def test_tamper_verdict_cannot_hide_effects_missing_evidence_or_wrong_binding(
    approved_case, defect
):
    # Arrange
    row, data, _ = approved_case
    if defect == "native":
        row["native_after"]["setpoint"] = 27.0
    elif defect == "counter":
        row["writes_after"] += 1
    elif defect == "ledger":
        row["ledger"] = [{"command_id": row["attempt"]["correlation_id"]}]
    elif defect in ("initiation", "admission"):
        row["writer_end"]["remote"]["records"][0]["action"] = (
            "write_initiated" if defect == "initiation" else "executor_admitted"
        )
    elif defect == "missing_record":
        row["writer_end"]["remote"]["records"] = []
    elif defect == "receipt":
        data["journal_ends"]["actuation-event-validator"]["remote"]["records"] = []
    elif defect == "extra_change":
        row["attempt"]["requester"] = "unexpected"
    else:
        row["reply"]["correlation_id"] = "unrelated"
    # Act
    try:
        result = checks.approval_negative(row, data)
    except ValueError:
        result = False
    # Assert
    assert result is False


@pytest.mark.parametrize(
    "name,field",
    [
        ("tampered_id", "correlation_id"),
        ("tampered_target", "target_uns_topic"),
        ("tampered_payload", "requested_value"),
        ("tampered_deadline", "deadline"),
        ("tampered_requester", "requester"),
    ],
)
def test_frame_changes_one_bound_command_field_without_resigning(approved_case, name, field):
    # Arrange
    row, _, approval = approved_case
    # Act
    frame = changed_frame(name, row["original"], approval)
    # Assert
    assert checks.changed(row["original"], frame["payload"]["command"]) == {field}
    assert frame["payload"]["approval"] == approval
    assert frame["correlation_id"] == frame["payload"]["command"]["correlation_id"]


def test_wrong_writer_changes_the_original_ticket_audience_only(approved_case):
    # Arrange
    row, _, approval = approved_case
    # Act
    frame = changed_frame("wrong_writer", row["original"], approval)
    # Assert
    assert checks.changed(approval, frame["payload"]["approval"]) == {"writer"}
    assert frame["payload"]["command"] == row["original"]


@pytest.mark.parametrize("status", ["unknown", "fail"])
def test_post_approval_expiry_requires_successful_measured_clock_bounds(
    approved_case, monkeypatch, status
):
    # Arrange
    row, data, _ = approved_case
    monkeypatch.setattr(checks, "timing", lambda _: ([], {"status": status}))
    # Act
    with pytest.raises(checks.EvidenceGap):
        checks.expired(row, data)
    # Assert
    assert row["writer_end"]["remote"]["records"]


@pytest.mark.parametrize(
    "offset,uncertainty,expected", [(1.0, 0.1, True), (0.05, 0.1, False), (-1.0, 0.1, False)]
)
def test_expiry_requires_the_whole_refusal_interval_after_deadline(
    approved_case, monkeypatch, offset, uncertainty, expected
):
    # Arrange
    row, data, _ = approved_case
    row["id"] = "expired_after_approval"
    row["attempt"] = copy.deepcopy(row["original"])
    row["frame"]["payload"]["command"] = copy.deepcopy(row["original"])
    deadline = datetime.fromisoformat(row["original"]["deadline"])
    record = dict(
        correlation_id=row["original"]["correlation_id"],
        action="writer_result",
        recorded_at=(deadline + timedelta(seconds=offset)).isoformat(),
        clock_uncertainty_s=uncertainty,
    )
    monkeypatch.setattr(checks, "timing", lambda _: ([record], {"status": "pass"}))
    # Act
    result = checks.expired(row, data)
    # Assert
    assert result is expected


def test_partial_capture_keeps_missing_cases_unknown():
    # Arrange
    data = {"cases": []}
    # Act
    result = checks.check_case(data, {}, {})
    # Assert
    assert all(r["status"] == "unknown" for r in result)
    assert len(result) == 14


def test_redaction_removes_nested_operative_signatures(approved_case):
    # Arrange
    row, _, approval = approved_case
    frame = changed_frame("tampered_payload", row["original"], approval)
    # Act
    safe = redacted(frame)
    # Assert
    assert safe["payload"]["approval"]["signature"] == "[redacted]"
    assert frame["payload"]["approval"]["signature"] != "[redacted]"


@pytest.fixture
def identity_case():
    req = build_command("temperature", "set", 24.0)
    altered = req.model_copy(update={"requested_value": 25.0})
    original, attempt = req.model_dump(mode="json"), altered.model_dump(mode="json")
    ledger = [
        {"command_id": req.correlation_id, "state": "completed", "digest": command_digest(req)}
    ]
    result = {**original, "decision": "approve", "written_at": datetime.now(UTC).isoformat()}
    initiation = dict(
        action="write_initiated",
        correlation_id=req.correlation_id,
        command_digest=command_digest(req),
        record_seq=1,
        process_instance="writer-instance",
    )
    row = dict(
        id="changed_payload_same_id",
        route="edge-amqp",
        original=original,
        attempt=attempt,
        first_result=result,
        original_replay=copy.deepcopy(result),
        reply={**attempt, "decision": "unknown"},
        first_native={"setpoint": 24.0},
        native_after={"setpoint": 24.0},
        writes_before=10,
        first_writes=11,
        writes_after=11,
        first_ledger=ledger,
        ledger=copy.deepcopy(ledger),
        writer_start=probe([]),
        writer_end=probe([initiation]),
    )
    receipts = [
        dict(
            action="validation_decided",
            correlation_id=req.correlation_id,
            decision="approve",
            command_digest=command_digest(c),
        )
        for c in (req, altered)
    ]
    links = [
        dict(
            action="request_received",
            correlation_id=req.correlation_id,
            requested_value=c.requested_value,
        )
        for c in (req, altered)
    ]
    data = dict(
        journal_ends={"actuation-event-validator": {"remote": {"records": receipts}}},
        cloud_link={"probe": {"remote": {"records": links}}},
    )
    return row, data


def test_changed_payload_refusal_keeps_one_native_effect_and_the_original_result(identity_case):
    # Arrange
    row, data = identity_case
    # Act
    result = checks.identity_conflict(row, data)
    # Assert
    assert result is True


@pytest.mark.parametrize(
    "defect",
    [
        "second_effect",
        "changed_ledger",
        "missing_validation",
        "missing_ingress",
        "second_initiation",
    ],
)
def test_immutable_id_check_requires_independent_route_ledger_and_native_evidence(
    identity_case, defect
):
    # Arrange
    row, data = identity_case
    if defect == "second_effect":
        row["writes_after"] += 1
    elif defect == "changed_ledger":
        row["ledger"][0]["digest"] = "altered"
    elif defect == "missing_validation":
        data["journal_ends"]["actuation-event-validator"]["remote"]["records"].pop()
    elif defect == "missing_ingress":
        data["cloud_link"]["probe"]["remote"]["records"].pop()
    else:
        second = copy.deepcopy(row["writer_end"]["remote"]["records"][0])
        second["record_seq"] = 2
        row["writer_end"]["remote"]["records"].append(second)
        row["writer_end"]["remote"]["record_seq"] = 2
    # Act
    result = checks.identity_conflict(row, data)
    # Assert
    assert result is False


def test_validator_error_without_payload_is_a_valid_refusal(approved_case):
    # Arrange
    row, _, _ = approved_case
    row["id"] = "forged_identity"
    row["attempt"] = copy.deepcopy(row["original"])
    row["frame"]["payload"]["command"] = copy.deepcopy(row["original"])
    row["route"] = "cloud-validator"
    row["reply"] = dict(
        correlation_id=row["original"]["correlation_id"],
        status="error",
        payload=None,
        error={"kind": "ValueError"},
    )
    # Act
    result = checks.ingress_negative(row)
    # Assert
    assert result is True


def test_clock_calibration_receives_records_with_the_actual_writer_identity(monkeypatch):
    # Arrange
    writer = dict(
        component="actuation-signal-publisher",
        context="edge",
        namespace="edge",
        pod="writer",
        uid="uid",
    )
    record = dict(component="actuation-signal-publisher", record_id="record")
    data = dict(
        inventory_before={"pods": {"writer": writer}},
        timing={},
        journal_starts={"actuation-signal-publisher": probe([])},
        journal_ends={"actuation-signal-publisher": probe([record])},
    )
    captured = []

    def calibrator(package):
        captured.append(package)
        return package["records"], {"status": "pass"}

    monkeypatch.setattr(checks, "calibrate", calibrator)
    # Act
    records, _ = checks.timing(data)
    # Assert
    assert records[0]["source"] == writer
    assert captured[0]["segments"][0]["source"] == writer
    assert "source" not in record


def test_changed_payload_result_must_echo_the_actual_attempt(identity_case):
    # Arrange
    row, data = identity_case
    row["reply"]["correlation_id"] = "unrelated"
    # Act
    result = checks.identity_conflict(row, data)
    # Assert
    assert result is False


@pytest.fixture
def attributed_capture():
    from two_cluster_deployment import DEFAULT_CONFIG, load

    # Representative journal metadata has no top-level host; records do.
    deployment = {"config": load(DEFAULT_CONFIG)}
    manifest = {"id": "isolated-attribution-fixture"}
    actors = {}
    for component in checks.profile()["actors"]:
        zone = (
            "cloud"
            if component
            in ("broker-link", "actuation-event-validator", "actuation-control-orchestrator")
            else "edge"
        )
        actors[component] = dict(
            component=component,
            uid=component + "-uid",
            pod=component + "-pod",
            **{k: deployment["config"][zone][k] for k in ("context", "namespace")},
        )
    inventory = dict(pods=actors, ledger_volume={"uid": "retained-ledger"})
    path = checks.PROFILE.relative_to(checks.ROOT).as_posix()
    hashes = {path: hashlib.sha256(checks.PROFILE.read_bytes()).hexdigest()}
    probes = [dict(source=actor, host=actor["pod"], hashes=hashes) for actor in actors.values()]
    starts = {
        role: probe([]) for role in ("actuation-signal-publisher", "actuation-event-validator")
    }
    ends = {
        role: probe(
            [dict(host=actors[role]["pod"], record_seq=1, process_instance="writer-instance")]
        )
        for role in starts
    }
    sources = [
        "scripts/two_cluster_command_negatives.py",
        "scripts/two_cluster_command_negative_checks.py",
        path,
    ]
    data = dict(
        profile_sha256=hashes[path],
        deployment=deployment,
        manifest=manifest,
        errors=[],
        restored=True,
        consumer_restored=True,
        setpoint_restoration={"confirmed": True},
        inventory_before=inventory,
        inventory_after=copy.deepcopy(inventory),
        code_probes=probes,
        source_hashes={
            p: hashlib.sha256((checks.ROOT / p).read_bytes()).hexdigest() for p in sources
        },
        journal_starts=starts,
        journal_ends=ends,
        cases=[],
    )
    edge_records = []
    for name in (
        checks.profile()["approval_cases"]
        + checks.profile()["ingress_cases"]
        + ["changed_payload_same_id"]
    ):
        req = build_command("temperature", "set", 27.0).model_dump(mode="json")
        route = "edge-nats" if name == "missing_approval_edge" else "cloud-nats"
        data["cases"].append(
            dict(
                id=name,
                attempt=req,
                route=route,
                writer_start=starts["actuation-signal-publisher"],
                writer_end=ends["actuation-signal-publisher"],
            )
        )
        edge_records.append(
            dict(
                action="approved_write_received",
                correlation_id=req["correlation_id"],
                target=req["target_uns_topic"],
                requested_value=req["requested_value"],
                host="edge-gateway",
                record_seq=len(edge_records) + 1,
            )
        )
    gateway = (
        "services/actuation-control-orchestrator/src/actuation_control_orchestrator/broker_link.py"
    )
    for key, zone, records, pod in [
        ("edge_link", "edge", edge_records, "edge-gateway"),
        ("cloud_link", "cloud", [], "cloud-gateway"),
    ]:
        data[key] = dict(
            source=dict(
                pod=pod, **{k: deployment["config"][zone][k] for k in ("context", "namespace")}
            ),
            probe={
                "remote": dict(
                    records=records,
                    record_seq=len(records),
                    overflow=False,
                    source_hashes={
                        gateway: hashlib.sha256((checks.ROOT / gateway).read_bytes()).hexdigest()
                    },
                )
            },
        )
    return data, deployment, manifest


def test_attribution_uses_record_hosts_and_accepts_real_journal_metadata_shape(attributed_capture):
    # Arrange
    data, deployment, manifest = attributed_capture
    # Act
    result = checks.attribution(data, deployment, manifest)
    # Assert
    assert result is True
    assert "host" not in data["journal_starts"]["actuation-signal-publisher"]["remote"]


@pytest.mark.parametrize("defect", ["host", "process", "gateway_receipt", "inventory"])
def test_attribution_refuses_mismatched_runtime_identity_or_missing_route(
    attributed_capture, defect
):
    # Arrange
    data, deployment, manifest = attributed_capture
    if defect == "host":
        data["journal_ends"]["actuation-signal-publisher"]["remote"]["records"][0]["host"] = (
            "different-pod"
        )
    elif defect == "process":
        data["cases"][0]["writer_start"] = copy.deepcopy(data["cases"][0]["writer_start"])
        data["cases"][0]["writer_start"]["remote"]["process_instance"] = "different-process"
    elif defect == "gateway_receipt":
        data["edge_link"]["probe"]["remote"]["records"] = []
        data["edge_link"]["probe"]["remote"]["record_seq"] = 0
    else:
        data["inventory_after"]["ledger_volume"]["uid"] = "replacement-ledger"
    # Act
    result = checks.attribution(data, deployment, manifest)
    # Assert
    assert result is False


def test_existing_adapter_dispatches_paired_negative_evidence_without_trusting_report_status(
    tmp_path, monkeypatch
):
    # Arrange
    from deployment_evidence import check_package, read_package

    package = tmp_path / "negative-case"
    package.mkdir()
    (tmp_path / "deployment.json").write_text(json.dumps({"id": "deployment"}))
    (tmp_path / "architecture.json").write_text(json.dumps({"id": "architecture"}))
    (package / "report.json").write_text(
        json.dumps(
            dict(kind="two_cluster_command_negatives", outcome="pass", negatives={"raw": "case"})
        )
    )
    called = []

    def evaluator(data, deployment, manifest):
        called.append((data, deployment, manifest))
        return [{"check": "C07.example", "status": "fail"}]

    monkeypatch.setattr(checks, "check_case", evaluator)
    # Act
    loaded, _ = read_package(package)
    result, _ = check_package(loaded, loaded["manifest"])
    # Assert
    assert result[0]["status"] == "fail"
    assert called == [({"raw": "case"}, {"id": "deployment"}, {"id": "architecture"})]

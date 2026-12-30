"""Synthetic compatibility regressions, separate from retained live evidence."""

import asyncio
import base64
import copy
import hashlib
import json
from unittest.mock import AsyncMock, MagicMock

import pytest
from assurance_components import contract_capture
from contract_checks import CATALOGUE, PROFILE, ROOT, checks
from contract_parser_probe import probe
from eirvah_contracts.envelope import response_correlation_id
from eirvah_contracts.ulid import is_valid_correlation_id
from two_cluster_contracts import change_public, parser_samples, redacted, wire_frame

from tests.scripts.test_deployment_evidence import CID, make_package


def package_fixture():
    p = make_package()
    plan = json.loads(PROFILE.read_text())
    samples = parser_samples()
    parsed = probe({"models": samples})
    data = dict(
        schema_version="1.0",
        profile_sha256=hashlib.sha256(PROFILE.read_bytes()).hexdigest(),
        profile_id=plan["id"],
        profile=plan,
        catalogue_sha256=hashlib.sha256(CATALOGUE.read_bytes()).hexdigest(),
        component_probes={},
        public_cases=[],
        wire_cases=[],
        errors=[],
        restored=True,
    )
    for zone, component in [
        ("edge", "decision-agent-stub"),
        ("cloud", "actuation-event-validator"),
    ]:
        pod = next(
            r
            for r in p["run"]["runtime_inventory"]["end"][zone]["pods"]
            if r["component"] == component
        )
        identity = {k: pod[k] for k in ("context", "namespace", "uid", "pod")}
        identity.update(component=component, image_id=pod["containers"][0]["imageID"])
        result = copy.deepcopy(parsed)
        if zone == "edge":
            result.update(
                public_cases=contract_capture()["public_cases"],
                ontology_sha256=hashlib.sha256(
                    (ROOT / "config/eirvah-line-a.jsonld").read_bytes()
                ).hexdigest(),
            )
        data["component_probes"][zone] = dict(
            identity_before=identity, identity_after=copy.deepcopy(identity), result=result
        )
    data["decision_identity_after"] = copy.deepcopy(
        data["component_probes"]["edge"]["identity_before"]
    )
    reference = contract_capture()["public_cases"][0]["input"]
    for mode in plan["public_modes"]:
        topic, packet = change_public(reference, mode)
        data["public_cases"].append(
            dict(
                mode=mode,
                topic=topic,
                packet=packet,
                receiver_logs=[
                    dict(
                        event="observation_contract_valid"
                        if mode == "supported"
                        else "observation_contract_refused",
                        correlation_id=packet["eirvah:correlationId"],
                        topic=topic,
                    )
                ],
            )
        )
    key = base64.b64encode(b"test-only-key-with-at-least-32-bytes").decode()
    secret = {"data": {"approval-key": key, "ingress-key": key}}
    for name in plan["wire_cases"]:
        transport, base, frame = wire_frame(name, 24.0, secret)
        row = dict(
            name=name,
            base=redacted(base),
            frame=redacted(frame),
            correlation_id=frame["correlation_id"],
        )
        if transport == "amqp":
            row["receiver_logs"] = [
                dict(
                    event="broker_request_refused",
                    mode="edge",
                    correlation_id=frame["correlation_id"],
                    error_type="ValidationError",
                )
            ]
        else:
            row["subject"] = (
                "act.work.validate"
                if name.startswith("validator_")
                else "act.ingress.requested"
                if name.startswith("coordinator_")
                else "act.work.write_signal"
            )
            row["reply"] = dict(
                status="error", error_kind="ValidationError", correlation_id=frame["correlation_id"]
            )
        data["wire_cases"].append(row)
    data["ledger_ids"] = [r["correlation_id"] for r in data["wire_cases"]]
    writer = "actuation-signal-publisher"
    data.update(
        writer_source=copy.deepcopy(p["run"]["inventory"]["pods"][writer]),
        writer_start=copy.deepcopy(p["run"]["journal_starts"][writer]),
        writer_end=copy.deepcopy(p["run"]["journal_ends"][writer]),
        positive_command_id=CID,
        ledger=copy.deepcopy(p["run"]["ledger"]),
        native_before={"setpoint": 23.0},
        native_after={"setpoint": 24.0},
        positive_native={"setpoint": 24.0},
        counter_semantics="observed_setpoint_changes_not_all_native_io",
        writes_before=0.0,
        writes_after=1.0,
    )
    p["run"]["ledger_query_ids"] += data["ledger_ids"]
    p["run"]["contracts"] = data
    return p


def verdict(p, name):
    return next(r["status"] for r in checks(p) if r["check"] == name)


def test_complete_compatibility_fixture_passes():
    p = package_fixture()
    result = checks(p)
    assert len(result) == 6 and all(r["status"] == "pass" for r in result), result


@pytest.mark.parametrize(
    "mutation, expected",
    [
        ("accepted", "fail"),
        ("missing", "unknown"),
        ("source", "fail"),
        ("cluster", "fail"),
        ("receipt", "unknown"),
        ("auth_error", "fail"),
        ("topic", "fail"),
        ("version_input", "fail"),
        ("native", "fail"),
        ("same_value", "fail"),
        ("counter_same", "fail"),
        ("extra_write", "fail"),
        ("journal", "fail"),
        ("restore", "unknown"),
        ("ledger", "fail"),
        ("subject", "fail"),
        ("profile", "unknown"),
    ],
)
def test_checker_detects_missing_or_contradictory_evidence(mutation, expected):
    p = package_fixture()
    d = p["run"]["contracts"]
    if mutation == "accepted":
        d["component_probes"]["cloud"]["result"]["cases"][1]["accepted"] = True
    elif mutation == "missing":
        d["wire_cases"].pop()
    elif mutation == "source":
        d["component_probes"]["edge"]["result"]["source_hashes"]["envelope.py"] = "wrong"
    elif mutation == "cluster":
        d["component_probes"]["edge"]["identity_before"]["context"] = "wrong"
    elif mutation == "receipt":
        d["public_cases"][1]["receiver_logs"] = []
    elif mutation == "auth_error":
        d["wire_cases"][1]["reply"]["error_kind"] = "ValueError"
    elif mutation == "topic":
        d["public_cases"][1]["topic"] = "unsubscribed/topic"
    elif mutation == "version_input":
        d["wire_cases"][1]["frame"]["schema_version"] = "1.0"
    elif mutation == "native":
        d["writes_after"] = 2
    elif mutation == "same_value":
        d["native_before"] = dict(d["positive_native"])
    elif mutation == "counter_same":
        d["writes_after"] = d["writes_before"]
    elif mutation == "extra_write":
        d["writer_end"]["remote"]["records"][1]["correlation_id"] = d["ledger_ids"][0]
    elif mutation == "journal":
        d["writer_end"]["remote"]["records"][0]["target"] = "wrong"
    elif mutation == "restore":
        d["restored"] = False
    elif mutation == "ledger":
        d["ledger"].append(dict(command_id=d["ledger_ids"][0], state="completed"))
    elif mutation == "subject":
        d["wire_cases"][1]["subject"] = "wrong.receiver"
    elif mutation == "profile":
        d["profile_sha256"] = "wrong"
    assert verdict(p, "C03.version_compatibility") == expected, checks(p)


def test_legacy_package_does_not_inherit_new_compatibility_pass():
    assert checks(make_package()) == []


@pytest.mark.parametrize("packet", [b"[]", b"null", b"{", b'{"correlation_id":"UNKNOWN"}'])
def test_invalid_routing_metadata_still_allows_valid_error_envelope(packet):
    assert is_valid_correlation_id(response_correlation_id(packet))


def test_valid_routing_identity_is_preserved_without_admitting_version():
    assert (
        response_correlation_id(json.dumps(dict(schema_version="2.0", correlation_id=CID)).encode())
        == CID
    )


@pytest.mark.parametrize("component", ["validator", "writer"])
def test_unsupported_outer_version_refuses_before_application_work(monkeypatch, component):
    if component == "validator":
        import actuation_event_validator.service as service
        from actuation_event_validator.config import ValidatorSettings

        cls, settings = service.ValidatorWorker, ValidatorSettings()
    else:
        import actuation_signal_publisher.service as service
        from actuation_signal_publisher.config import SignalPublisherSettings

        cls, settings = service.SignalPublisherWorker, SignalPublisherSettings()
    monkeypatch.setattr(service, "make_counter", lambda *a, **kw: MagicMock())
    recorded = MagicMock()
    monkeypatch.setattr(service, "record_command", recorded)
    worker = cls(settings)
    message = MagicMock(
        data=json.dumps(dict(schema_version="2.0", correlation_id=CID, payload={})).encode(),
        reply="reply",
    )
    message.respond = AsyncMock()
    asyncio.run(worker._handle(message))
    reply = json.loads(message.respond.call_args.args[0])
    assert reply["correlation_id"] == CID and reply["status"] == "error"
    assert reply["error"]["kind"] == "ValidationError"
    recorded.assert_not_called()


@pytest.mark.parametrize(
    "name",
    [
        "validator_envelope_version",
        "validator_authenticated_version",
        "validator_command_version",
        "validator_identity_version",
        "writer_envelope_version",
        "writer_approved_version",
        "writer_command_version",
        "writer_evidence_version",
    ],
)
def test_nested_contract_versions_never_reach_approval_or_native_work(monkeypatch, name):
    key = base64.b64encode(b"test-only-key-with-at-least-32-bytes").decode()
    _, _, frame = wire_frame(name, 24.0, {"data": {"ingress-key": key, "approval-key": key}})
    if name.startswith("validator_"):
        import actuation_event_validator.service as service
        from actuation_event_validator.config import ValidatorSettings

        cls, settings = service.ValidatorWorker, ValidatorSettings()
    else:
        import actuation_signal_publisher.service as service
        from actuation_signal_publisher.config import SignalPublisherSettings

        cls, settings = service.SignalPublisherWorker, SignalPublisherSettings()
    monkeypatch.setattr(service, "make_counter", lambda *a, **kw: MagicMock())
    recorded = MagicMock()
    monkeypatch.setattr(service, "record_command", recorded)
    worker = cls(settings)
    message = MagicMock(data=json.dumps(frame).encode(), reply="reply")
    message.respond = AsyncMock()
    asyncio.run(worker._handle(message))
    reply = json.loads(message.respond.call_args.args[0])
    assert reply["status"] == "error" and reply["error"]["kind"] == "ValidationError"
    assert reply["correlation_id"] == frame["correlation_id"]
    recorded.assert_not_called()


@pytest.mark.parametrize("name", ["cloud_write_envelope_version", "cloud_write_approved_version"])
def test_cloud_gateway_refuses_versions_without_forwarding(name):
    from actuation_control_orchestrator.broker_link import BrokerLink
    from prometheus_client.registry import CollectorRegistry

    key = base64.b64encode(b"test-only-key-with-at-least-32-bytes").decode()
    _, _, frame = wire_frame(name, 24.0, {"data": {"approval-key": key}})
    link = BrokerLink("cloud", "test-only-key-with-at-least-32-bytes", registry=CollectorRegistry())
    message = MagicMock(data=json.dumps(frame).encode(), reply="reply")
    message.respond = AsyncMock()
    exchange = MagicMock(publish=AsyncMock())
    asyncio.run(link.cloud_write(message, exchange))
    reply = json.loads(message.respond.call_args.args[0])
    assert reply["correlation_id"] == frame["correlation_id"]
    assert reply["error"]["kind"] == "ValidationError"
    exchange.publish.assert_not_called()


def test_read_only_probe_does_not_import_execution_logger():
    import subprocess
    import sys

    program = "import contract_parser_probe,sys; assert 'eirvah_observability.execution' not in sys.modules"
    result = subprocess.run(
        [sys.executable, "-c", program],
        env={**__import__("os").environ, "PYTHONPATH": str(ROOT / "scripts")},
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_cli_preserves_wider_unknown_and_exposes_compatibility_verdict(tmp_path):
    import subprocess
    import sys

    p = package_fixture()
    run = tmp_path / "deployment" / "rehearsal"
    run.mkdir(parents=True)
    (run / "report.json").write_text(json.dumps(p["run"]))
    (run.parent / "deployment.json").write_text(json.dumps(p["deployment"]))
    (run.parent / "architecture.json").write_text(json.dumps(p["manifest"]))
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
    report = json.loads((output / "report.json").read_text())
    assert completed.returncode == 2, completed.stderr
    selected = {c["check"]: c["status"] for c in report["deployment_checks"]}
    assert selected["C03.version_compatibility"] == "pass"
    assert selected["C12.contract_isolation"] == "pass"
    c03 = next(r for r in report["rules"] if r["id"] == "C03")
    assert (
        next(c["status"] for c in c03["checks"] if c["check"] == "C03.full_semantics") == "unknown"
    )
    assert report["overall"] == "unknown"


@pytest.mark.parametrize("line_endings", ["lf", "crlf", "changed-content"])
def test_ontology_pinning_allows_only_line_ending_variants(line_endings):
    package = package_fixture()
    body = (ROOT / "config/eirvah-line-a.jsonld").read_bytes().replace(b"\r\n", b"\n")
    if line_endings == "crlf":
        body = body.replace(b"\n", b"\r\n")
    elif line_endings == "changed-content":
        body = body.replace(b"factory1", b"factory9")
    package["run"]["contracts"]["component_probes"]["edge"]["result"]["ontology_sha256"] = (
        hashlib.sha256(body).hexdigest()
    )

    verdict = next(c for c in checks(package) if c["check"] == "C03.public_receivers")

    assert verdict["status"] == ("fail" if line_endings == "changed-content" else "pass")

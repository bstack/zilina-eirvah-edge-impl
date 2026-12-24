from __future__ import annotations

import hashlib
import json

import pytest
from d3_pilot import Profile, configuration, main, validate_target
from d3_pilot_checks import assess, export_bundle


def cloud_target():
    cfg = configuration(False)
    nodes = [
        {
            "metadata": {
                "name": "edge-" + name,
                "labels": {"eirvah.uniza/placement": "edge", "eirvah.uniza/scenario": "D3"},
            },
            "status": {"conditions": [{"type": "Ready", "status": "True"}]},
        }
        for name in ("control", "worker-1", "worker-2")
    ]
    namespace = {
        "metadata": {
            "name": "eirvah-d3-edge",
            "labels": {"eirvah.uniza/purpose": "eirvah-azure-study", "eirvah.uniza/scenario": "D3"},
        }
    }
    return cfg, nodes, namespace


def measurement_case():
    binding = {"context": "edge-test", "namespace": "pilot-test"}
    rows = [
        {
            "phase": "workload",
            "command": {"correlation_id": cid},
            "published_ns": 100,
            "latency_s": latency,
            "result": {"decision": "approve"},
        }
        for cid, latency in [("one", 0.1), ("two", 0.2)]
    ]
    report = {
        "commands": rows,
        "scheduled_commands": 2,
        "bindings": {"edge": binding},
        "measurement_start_ns": 0,
        "measurement_end_ns": 10_000_000_000,
        "checks": [{"status": "pass"}],
        "parked": True,
        "capture_errors": [],
    }
    resources = [
        {
            "binding": binding,
            "host_monotonic_ns": ns,
            "status": "ok",
            "missing_pods": [],
            "values": [{"cpu_cores": 0.1}],
        }
        for ns in [5_000_000_000, 10_000_000_000]
    ]
    return report, resources, Profile().model_dump()


def test_azure_configuration_is_explicit_two_cluster_d3():
    cfg = configuration(False)

    assert cfg["scope"] == "azure_d3_pilot"
    assert cfg["bindings"]["cloud"]["context"] == "eirvah-d3-cloud"
    assert cfg["bindings"]["edge"]["namespace"] == "eirvah-d3-edge"


def test_local_rehearsal_cannot_be_labelled_cloud_evidence():
    cfg = configuration(True)

    assert cfg["scope"] == "local_rehearsal"
    assert cfg["bindings"]["edge"]["context"] == "kind-eirvah-link-edge"


@pytest.mark.parametrize(
    "change",
    [
        {"workload_seconds": 0},
        {"command_rate_hz": float("nan")},
        {"max_seconds": 100000},
        {"command_rate_hz": 3},
        {"scope": "formal_study"},
        {"surprise": True},
    ],
)
def test_profile_rejects_unbounded_or_unknown_settings(change):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        Profile.model_validate({**Profile().model_dump(), **change})


def test_run_without_execute_does_not_contact_cluster(monkeypatch, capsys):
    import d3_pilot

    def forbidden(*args, **kwargs):
        raise AssertionError("Must not contact a cluster")

    monkeypatch.setattr(d3_pilot, "preflight", forbidden)

    result = main(["run"])

    assert result == 0
    assert "NOT EXECUTED" in capsys.readouterr().out


def test_cloud_execution_from_windows_stops_before_cluster_access(monkeypatch):
    import d3_pilot

    monkeypatch.setattr(d3_pilot.sys, "platform", "win32")

    result = main(["run", "--execute"])

    assert result == 2


def test_validate_target_accepts_only_expected_ready_owned_nodes():
    cfg, nodes, namespace = cloud_target()

    validate_target(cfg, "edge", "https://10.200.0.10:6443", nodes, namespace)


@pytest.mark.parametrize(
    "server", ["https://work-cluster:6443", "https://127.0.0.1:6443", "http://10.200.0.10:6443"]
)
def test_validate_target_rejects_wrong_api_endpoint(server):
    cfg, nodes, namespace = cloud_target()

    with pytest.raises(ValueError):
        validate_target(cfg, "edge", server, nodes, namespace)


def test_validate_target_rejects_foreign_namespace():
    cfg, nodes, namespace = cloud_target()
    namespace["metadata"]["labels"]["eirvah.uniza/purpose"] = "other-project"

    with pytest.raises(ValueError):
        validate_target(cfg, "edge", "https://10.200.0.10:6443", nodes, namespace)


def test_assess_complete_pilot_has_accounted_work_and_measurements():
    report, resources, profile = measurement_case()

    result = assess(report, resources, profile)

    assert result["status"] == "pass"
    assert result["accounting"]["completed"] == 2
    assert result["accounting"]["outcomes"] == {"one": "approve", "two": "approve"}
    assert result["budgets"]["command_p95_s"]["value"] == pytest.approx(0.195)


def test_assess_missing_resource_evidence_remains_unknown():
    report, _resources, profile = measurement_case()

    result = assess(report, [], profile)

    assert result["functional"] == "pass"
    assert result["measurement"] == "unknown"
    assert result["status"] == "unknown"


def test_assess_valid_latency_budget_miss_is_retained():
    report, resources, profile = measurement_case()
    profile["command_p95_budget_s"] = 0.01

    result = assess(report, resources, profile)

    assert result["measurement"] == "pass"
    assert result["budgets"]["command_p95_s"]["status"] == "fail"
    assert result["status"] == "pass"


def test_assess_no_offered_load_is_not_valid_measurement():
    report, resources, profile = measurement_case()
    report["commands"] = []

    result = assess(report, resources, profile)

    assert result["measurement"] == "unknown"
    assert result["budgets"]["offered_fraction"]["value"] == 0


def test_assess_repeated_workload_id_is_not_unique_accounting():
    report, resources, profile = measurement_case()
    report["commands"][1]["command"]["correlation_id"] = "one"

    result = assess(report, resources, profile)

    assert result["accounting"]["unique_ids"] is False
    assert result["measurement"] == "unknown"


def test_assess_interruption_does_not_become_a_pilot_pass():
    report, resources, profile = measurement_case()
    report["error_type"] = "TimeoutError"

    result = assess(report, resources, profile)

    assert result["functional"] == "unknown"
    assert result["status"] == "unknown"


def test_export_copies_exact_evidence_and_checksums(tmp_path):
    source = tmp_path / "run"
    source.mkdir()
    (source / "report.json").write_text('{"status":"unknown"}')
    target = tmp_path / "export" / "run"

    receipt = export_bundle(source, target)

    assert (target / "report.json").read_bytes() == (source / "report.json").read_bytes()
    assert receipt["status"] == "verified_copy"
    assert receipt["files"] == [
        {
            "file": "report.json",
            "sha256": hashlib.sha256((source / "report.json").read_bytes()).hexdigest(),
            "bytes": 20,
        }
    ]


def test_export_refuses_destination_inside_source(tmp_path):
    source = tmp_path / "run"
    source.mkdir()

    with pytest.raises(ValueError):
        export_bundle(source, source / "export")


async def test_sender_timing_hooks_bracket_publish_and_result(monkeypatch):
    from unittest.mock import AsyncMock, MagicMock

    import control

    command = control.build_command("capper", "speed", 1200)
    events = []
    connection = AsyncMock()
    connection.__aenter__.return_value = connection
    channel = AsyncMock()
    connection.channel.return_value = channel
    exchange = AsyncMock()
    commands = AsyncMock()
    channel.get_exchange.side_effect = [exchange, commands]
    queue = AsyncMock()
    channel.declare_queue.return_value = queue
    incoming = MagicMock()
    incoming.body = json.dumps(
        {"correlation_id": command.correlation_id, "decision": "approve"}
    ).encode()
    incoming.process.return_value = AsyncMock()

    async def publish(*args, **kwargs):
        events.append("broker_publish")
        callback = queue.consume.call_args.args[0]
        await callback(incoming)

    commands.publish.side_effect = publish
    monkeypatch.setattr(control.aio_pika, "connect_robust", AsyncMock(return_value=connection))

    result = await control.send(command, "amqp://unused", trace=events.append)

    assert events == ["submitting", "broker_publish", "published", "result"]
    assert result["decision"] == "approve"


def test_local_target_rejects_a_foreign_one_node_cluster():
    cfg = configuration(True)
    nodes = [
        {
            "metadata": {
                "name": "eirvah-link-edge-control-plane",
                "labels": {"eirvah.uniza/purpose": "other"},
            },
            "status": {},
        }
    ]
    namespace = {
        "metadata": {
            "name": "eirvah-split-link-edge",
            "labels": {"eirvah.uniza/purpose": "eirvah-two-cluster-local"},
        }
    }

    with pytest.raises(ValueError):
        validate_target(cfg, "edge", "https://127.0.0.1:1234", nodes, namespace)


def test_export_refuses_to_overwrite_a_previous_run(tmp_path):
    source = tmp_path / "run"
    source.mkdir()
    destination = tmp_path / "saved"
    destination.mkdir()
    (destination / "retained.txt").write_text("history")

    with pytest.raises(FileExistsError):
        export_bundle(source, destination)

    assert (destination / "retained.txt").read_text() == "history"


@pytest.mark.parametrize(
    "before,current,rejected,expected",
    [(1, 2, 1, 2), (1, 1, 0, None), (1, 2, 2, None), (65535, 1, 65535, 1), (0, 0, 0, None)],
)
def test_manual_target_requires_new_native_bottle_not_last_rejection(
    before, current, rejected, expected
):
    from d3_pilot import available_bottle

    feedback = [0] * 12
    feedback[5] = current
    feedback[11] = rejected

    result = available_bottle(before, feedback)

    assert result == expected


def test_azure_scope_can_validate_existing_trust_without_generating_a_replacement():
    from scenario_deployment import new_trust, validate_trust

    cfg = configuration(False)
    state = new_trust(cfg)
    original = state["zones"]["edge"]["actuation"]["data"]["approval-key"]

    validate_trust(cfg, state)

    assert state["zones"]["edge"]["actuation"]["data"]["approval-key"] == original


async def test_command_persists_identity_before_publication_without_bulk_snapshot(
    monkeypatch, tmp_path
):
    import d3_pilot

    report = {"commands": [], "checks": [], "unrelated_capture": "x" * 1000000}

    async def sender(request, url, *, trace):
        first = json.loads((tmp_path / "commands.jsonl").read_text().splitlines()[0])
        assert first["command"]["correlation_id"] == request.correlation_id
        trace("submitting")
        trace("published")
        trace("result")
        return {"decision": "approve", "correlation_id": request.correlation_id}

    monkeypatch.setattr(d3_pilot, "send", sender)

    row = await d3_pilot.command(
        None, "unused", report, tmp_path, "capper", "speed", 1200, phase="workload"
    )

    assert row["result"]["decision"] == "approve"
    assert (tmp_path / "commands.jsonl").stat().st_size < 20000
    assert not (tmp_path / "report.json").exists()
    assert (
        json.loads((tmp_path / "commands.jsonl").read_text().splitlines()[-1])["event"] == "outcome"
    )


async def test_workload_timeout_retains_uncertain_command_without_retry(monkeypatch, tmp_path):
    import d3_pilot

    report = {"commands": [], "checks": []}
    calls = []

    async def sender(request, url, *, trace):
        calls.append(request.correlation_id)
        trace("submitting")
        trace("published")
        raise TimeoutError("no reply")

    monkeypatch.setattr(d3_pilot, "send", sender)

    row = await d3_pilot.command(
        None, "unused", report, tmp_path, "capper", "speed", 1200, phase="workload"
    )

    assert calls == [row["command"]["correlation_id"]]
    assert row["result"]["decision"] == "unresolved"
    assert row["error_type"] == "TimeoutError"
    assert "published_ns" in row


async def test_workload_keeps_schedule_when_replies_are_delayed(monkeypatch, tmp_path):
    import asyncio
    from types import SimpleNamespace

    import d3_pilot

    clock = [0.0]
    release = asyncio.Event()
    started = []
    completed = []
    real_sleep = asyncio.sleep
    report = {"commands": [], "checks": []}

    async def sleep(delay):
        clock[0] += delay
        if clock[0] >= 10:
            release.set()
        await real_sleep(0)

    async def delayed(*args, **kwargs):
        started.append(clock[0])
        await release.wait()
        completed.append(len(started))
        return {}

    monkeypatch.setattr(d3_pilot.time, "perf_counter", lambda: clock[0])
    monkeypatch.setattr(d3_pilot.time, "perf_counter_ns", lambda: int(clock[0] * 1e9))
    monkeypatch.setattr(d3_pilot.asyncio, "sleep", sleep)
    monkeypatch.setattr(d3_pilot, "command", delayed)
    profile = SimpleNamespace(workload_seconds=10, command_rate_hz=1)

    await d3_pilot.workload(None, "unused", report, tmp_path, profile)

    assert len(started) == report["scheduled_commands"] == 10
    assert completed == [10] * 10
    assert report["measurement_end_ns"] == 10_000_000_000


def test_readable_report_does_not_hide_a_valid_latency_budget_miss(tmp_path):
    from d3_pilot import render_report

    report = {
        "scope": "local_rehearsal",
        "status": "pass",
        "assessment": {
            "functional": "pass",
            "measurement": "pass",
            "budgets": {"command_p95_s": {"value": 5.3, "status": "fail", "observations": 30}},
        },
    }

    text = render_report(report, tmp_path)

    assert "measurement validity: pass" in text
    assert "| command_p95_s | 5.3 | fail |" in text
    assert "does not mean every budget passed" in text

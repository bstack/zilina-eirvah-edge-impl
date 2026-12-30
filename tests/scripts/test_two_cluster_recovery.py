"""Paired recovery evidence must remain independently checkable and scoped."""

import copy
import hashlib
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from two_cluster_deployment import DEFAULT_CONFIG, load
from two_cluster_recovery import (
    CLOUD,
    EDGE,
    MODES,
    POLICY,
    PROFILE,
    ROOT,
    check_case,
    prepare,
    state_topics,
)

from tests.scripts.test_recovery_checks import evidence as base_evidence


@pytest.fixture
def paired():
    evidence = base_evidence.__wrapped__()
    deployment = dict(config=load(DEFAULT_CONFIG), image="fixture")
    manifest = {"id": "fixture"}

    def actor(role):
        zone = "edge" if role in EDGE else "cloud"
        return dict(
            component=role,
            ready=True,
            context=deployment["config"][zone]["context"],
            namespace=deployment["config"][zone]["namespace"],
            uid=role,
            pod=role + "-pod",
            images=["sha256:test"],
            volumes={"disk": role + "-pvc"},
        )

    actors = {r: actor(r) for r in (*EDGE, *CLOUD)}
    evidence["two_cluster"] = dict(
        profile_sha256=hashlib.sha256(PROFILE.read_bytes()).hexdigest(),
        deployment=deployment,
        manifest=manifest,
        actors_before=actors,
        actors_after=copy.deepcopy(actors),
        policy=POLICY,
        policy_after=POLICY,
        command_gate="broker-link",
        restored=True,
        errors=[],
    )
    evidence["command_hold"] = dict(
        component="broker-link",
        replicas=0,
        **{k: deployment["config"]["cloud"][k] for k in ("context", "namespace")},
    )
    evidence["actor_samples"] = []
    for role in (
        "modbus-simulator",
        "modbus-data-subscriber",
        "decision-agent-stub",
        "actuation-signal-publisher",
    ):
        path = f"services/{role}/src/{role.replace('-', '_')}/" + (
            "server.py" if role == "modbus-simulator" else "service.py"
        )
        evidence["actor_samples"].append(
            dict(
                actor=actor(role),
                hashes={path: hashlib.sha256((ROOT / path).read_bytes()).hexdigest()},
            )
        )
    evidence["state_cases"] = {}
    for stream, topic in state_topics().items():
        for mode in MODES:
            base = {
                "sosa:hasSimpleResult": 0,
                "eirvah:position": dict(producer="test", epoch=1, sequence=1),
            }
            packet = copy.deepcopy(base)
            packet.update({"eirvah:correlationId": stream + mode, "sosa:hasSimpleResult": 1})
            if mode == "missing_position":
                del packet["eirvah:position"]
            if mode == "bad_quality":
                packet["eirvah:quality"] = "bad"
            audit = dict(
                topic=topic,
                payload=packet,
                correlation=stream + mode,
                decision=dict(accepted=False, reason=mode),
            )
            evidence["state_cases"][stream + "/" + mode] = dict(
                baseline=base,
                input=packet,
                audit=audit,
                before_positions=[dict(topic=topic, producer="test", epoch=1, sequence=2)],
            )
    return evidence, deployment, manifest


def test_paired_recovery_checks_pass_only_for_complete_evidence(paired):
    checks = check_case(*paired)

    assert len(checks) == 9
    assert {c["status"] for c in checks} == {"pass"}
    assert all("scope" in c for c in checks)


@pytest.mark.parametrize(
    "mutation",
    [
        "wrong_cluster",
        "different_image",
        "new_volume",
        "wrong_build",
        "not_restored",
        "old_gate",
        "timestamp_only",
        "missing_audit",
        "accepted_state",
        "wrong_topic",
        "missing_frontier",
        "missing_event",
        "double_effect",
        "new_deadline",
    ],
)
def test_contradictory_or_incomplete_recovery_cannot_pass(paired, mutation):
    data, _, _ = paired
    bound = data["two_cluster"]
    case = data["state_cases"]["speed/out_of_order"]
    if mutation == "wrong_cluster":
        bound["actors_after"]["broker-link"]["context"] = "other"
    elif mutation == "different_image":
        bound["actors_after"]["decision-agent-stub"]["images"] = ["other"]
    elif mutation == "new_volume":
        bound["actors_after"]["modbus-simulator"]["volumes"] = {"disk": "new"}
    elif mutation == "wrong_build":
        data["actor_samples"][0]["hashes"] = {
            next(iter(data["actor_samples"][0]["hashes"])): "wrong"
        }
    elif mutation == "not_restored":
        bound["restored"] = False
    elif mutation == "old_gate":
        bound["command_gate"] = "amqp-actuation-event-subscriber"
    elif mutation == "timestamp_only":
        bound["policy"] = {**POLICY, "require_positions": False}
    elif mutation == "missing_audit":
        del case["audit"]
    elif mutation == "accepted_state":
        case["audit"]["decision"]["accepted"] = True
    elif mutation == "wrong_topic":
        case["audit"]["topic"] = "other"
    elif mutation == "missing_frontier":
        case["before_positions"] = []
    elif mutation == "missing_event":
        data["end"]["source"]["events"] = []
    elif mutation == "double_effect":
        data["end"]["source"]["effects"] *= 2
    elif mutation == "new_deadline":
        data["pending_recovery"]["after_row"]["command"]["deadline"] = "renewed"

    checks = check_case(*paired)

    assert any(c["status"] != "pass" for c in checks)
    assert any(c["status"] != "pass" for c in checks if c["check"].endswith(".experiment"))


def test_deployment_evaluator_dispatches_recovery_without_command_trace_claims(paired, tmp_path):
    from deployment_evidence import check_package, read_package

    data, deployment, manifest = paired
    folder = tmp_path / "recovery"
    folder.mkdir()
    (folder / "report.json").write_text(
        json.dumps(dict(kind="two_cluster_recovery", recovery=data))
    )
    (tmp_path / "deployment.json").write_text(json.dumps(deployment))
    (tmp_path / "architecture.json").write_text(json.dumps(manifest))

    package, files = read_package(folder)
    checks, closed = check_package(package, manifest)

    assert package["records"] == [] and package["commands"] == []
    assert closed == set()
    assert PROFILE in files
    assert {c["status"] for c in checks} == {"pass"}


def test_wrong_fixture_is_refused_before_any_kubernetes_call(tmp_path):
    (tmp_path / "deployment.json").write_text(
        json.dumps({"config": {"edge": {"context": "production"}}})
    )

    with pytest.raises(ValueError, match="owned local configuration"):
        prepare(tmp_path)


def test_interrupted_capture_stays_unknown(paired):
    data, _, _ = paired
    data["capture_errors"].append("TimeoutExpired")
    data["two_cluster"]["restored"] = False

    checks = check_case(*paired)

    assert {c["status"] for c in checks} == {"unknown"}


def test_missing_recovery_payload_is_unknown():
    checks = check_case(None, {}, {})

    assert {c["status"] for c in checks} == {"unknown"}


@pytest.mark.asyncio
async def test_packet_selection_includes_remote_clock_read_round_trip(monkeypatch, tmp_path):
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, MagicMock

    import recovery_case

    ticks = [0.0]
    payload = {
        "sosa:resultTime": datetime.fromtimestamp(102, UTC).isoformat(),
        "eirvah:position": {"epoch": 1},
    }

    def source():
        ticks[0] = 2.0
        return {"clock": {"wall": 100.0}}

    async def messages():
        ticks[0] = 2.1
        yield SimpleNamespace(payload=json.dumps(payload).encode())

    client = SimpleNamespace(subscribe=AsyncMock(), messages=messages())
    context = MagicMock()
    context.__aenter__ = AsyncMock(return_value=client)
    context.__aexit__ = AsyncMock(return_value=False)
    monkeypatch.setattr(recovery_case.aiomqtt, "Client", lambda *a, **k: context)
    monkeypatch.setattr(recovery_case, "time", SimpleNamespace(monotonic=lambda: ticks[0]))
    runner = recovery_case.RecoveryRun(
        SimpleNamespace(), tmp_path, "unused", 1883, 5020, {"scope": "software test"}
    )
    runner.source = source

    observed = await runner.packet("lab/observation")

    assert observed == payload

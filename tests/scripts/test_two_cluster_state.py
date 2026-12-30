"""C05 checks must reject changed current state and incorrect boundary semantics."""

import copy
import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import two_cluster_state_checks as checks
from c05_state_probe import component
from decision_agent_stub.config import DecisionAgentSettings
from eirvah_contracts.ulid import generate_correlation_id


@pytest.fixture
def boundaries():
    settings = DecisionAgentSettings(
        max_observation_age_s=checks.profile()["max_age_s"], require_positions=True
    )
    result = {"cases": []}
    component(settings, {"profile": checks.profile()}, result)
    return result


def test_isolated_production_state_and_store_satisfy_all_exact_boundaries(boundaries):
    # Arrange
    cases = boundaries["cases"]
    # Act
    results = [checks.component_case(r, boundaries) for r in cases]
    # Assert
    assert len(cases) == 36
    assert all(results)
    assert all(r["before"] == r["after"] for r in boundaries["reopens"].values())


@pytest.mark.parametrize(
    "defect",
    [
        "exclusive_limit",
        "accept_stale",
        "fresh_after_limit",
        "restart_old_value",
        "lost_guard",
        "changed_db",
    ],
)
def test_boundary_oracle_detects_policy_or_recovery_contradictions(boundaries, defect):
    # Arrange
    by_mode = {r["mode"]: r for r in boundaries["cases"] if r["stream"] == "speed"}
    if defect == "exclusive_limit":
        row = by_mode["age_equal"]
        row["decision"] = {"accepted": False, "reason": "stale"}
    elif defect == "accept_stale":
        row = by_mode["age_after"]
        row["decision"] = {"accepted": True, "reason": "accepted"}
    elif defect == "fresh_after_limit":
        row = by_mode["snapshot_after"]
        row["snapshot"]["status"] = "fresh"
    elif defect == "restart_old_value":
        row = by_mode["restart_unknown"]
        row["snapshot"] = {"status": "fresh", "value": 0.55, "source_timestamp": row["at"]}
    elif defect == "lost_guard":
        row = by_mode["restart_duplicate"]
        row["positions"] = []
    else:
        row = by_mode["restart_recovered"]
        boundaries["reopens"]["speed"]["after"] = "different-database"
    # Act
    result = checks.component_case(row, boundaries)
    # Assert
    assert result is False


@pytest.fixture
def live_cases():
    base = datetime(2026, 1, 1, tzinfo=UTC)
    cases = {}

    def stored(topic, body):
        return dict(
            topic=topic,
            **{k: body["eirvah:position"][k] for k in ("producer", "epoch", "sequence")},
            binding=json.dumps(
                [
                    body["sosa:hasSimpleResult"],
                    datetime.fromisoformat(body["sosa:resultTime"]).isoformat(),
                    "good",
                ],
                separators=(",", ":"),
            ),
        )

    for stream, topic in checks.profile()["topics"].items():
        value = 0.55 if stream == "speed" else 17
        source = dict(producer="adapter/" + stream, epoch=4, sequence=10, boundary="adapter")
        old = {
            "eirvah:position": source,
            "sosa:hasSimpleResult": value,
            "sosa:resultTime": (base - timedelta(seconds=10)).isoformat(),
        }
        accepted = {
            "eirvah:position": {**source, "sequence": 11},
            "sosa:hasSimpleResult": value,
            "sosa:resultTime": base.isoformat(),
            "eirvah:quality": "good",
            "eirvah:correlationId": generate_correlation_id(),
        }
        old_position = stored(topic, old)
        position = stored(topic, accepted)
        for mode in checks.profile()["live_modes"]:
            body = copy.deepcopy(accepted)
            body["eirvah:correlationId"] = generate_correlation_id()
            at = base + timedelta(seconds=1)
            before = copy.deepcopy(position)
            after = copy.deepcopy(position)
            reason = (
                "accepted"
                if mode in ("accepted", "recovered")
                else "duplicate"
                if mode == "duplicate"
                else "position_conflict"
                if mode.startswith("conflict_")
                else "bad_quality"
            )
            snapshot = dict(
                status="fresh",
                value=value,
                source_timestamp=base.isoformat(),
                quality="good",
                position=accepted["eirvah:position"],
            )
            if mode == "initial_unknown":
                before = copy.deepcopy(old_position)
                after = copy.deepcopy(old_position)
                body["eirvah:quality"] = "bad"
                snapshot = dict(status="unknown", value=None, source_timestamp=None)
            elif mode == "accepted":
                body = copy.deepcopy(accepted)
                before = copy.deepcopy(old_position)
            elif mode == "conflict_value":
                body["sosa:hasSimpleResult"] = value + 0.01 if stream == "speed" else value + 1
            elif mode == "conflict_time":
                body["sosa:resultTime"] = (base + timedelta(milliseconds=1)).isoformat()
            elif mode == "bad_quality":
                body["eirvah:quality"] = "bad"
                body["sosa:resultTime"] = at.isoformat()
            elif mode == "aged_out":
                at = base + timedelta(seconds=6)
                body["eirvah:quality"] = "bad"
                body["sosa:resultTime"] = at.isoformat()
                snapshot["status"] = "stale"
            elif mode == "recovered":
                at = base + timedelta(seconds=7)
                body["sosa:resultTime"] = at.isoformat()
                body["eirvah:position"]["sequence"] = 12
                after = stored(topic, body)
                snapshot["position"] = body["eirvah:position"]
                snapshot["source_timestamp"] = at.isoformat()
            row = dict(
                stream=stream,
                mode=mode,
                baseline=copy.deepcopy(accepted),
                input=body,
                before_positions=[before],
                after_positions=[after],
                audit=dict(
                    topic=topic,
                    payload=copy.deepcopy(body),
                    correlation=body["eirvah:correlationId"],
                    decision={"accepted": reason == "accepted", "reason": reason},
                    snapshot=copy.deepcopy(snapshot),
                    at=at.timestamp(),
                ),
            )
            cases[(stream, mode)] = row
    return cases


def test_live_oracle_accepts_reconciled_inputs_positions_and_snapshots(live_cases):
    # Arrange
    cases = list(live_cases.values())
    # Act
    results = [checks.live_case(r, live_cases) for r in cases]
    # Assert
    assert len(cases) == 24
    assert all(results)


@pytest.mark.parametrize(
    "defect",
    [
        "changed_latest",
        "advanced_position",
        "fresh_stale_state",
        "renewed_timestamp",
        "wrong_refusal",
        "wrong_input",
        "wrong_age",
    ],
)
def test_live_oracle_detects_silent_state_corruption_or_unexercised_case(live_cases, defect):
    # Arrange
    row = live_cases[("speed", "aged_out" if defect == "fresh_stale_state" else "duplicate")]
    if defect == "changed_latest":
        row["audit"]["snapshot"]["value"] = 0.7
    elif defect == "advanced_position":
        row["after_positions"][0]["sequence"] += 1
    elif defect == "fresh_stale_state":
        row["audit"]["snapshot"]["status"] = "fresh"
    elif defect == "renewed_timestamp":
        row["audit"]["snapshot"]["source_timestamp"] = row["audit"]["at"].__str__()
    elif defect == "wrong_refusal":
        row["audit"]["decision"]["reason"] = "stale"
    elif defect == "wrong_input":
        row["audit"]["payload"]["sosa:hasSimpleResult"] = 0.8
    else:
        row["audit"]["at"] += 10
    # Act
    try:
        result = checks.live_case(row, live_cases)
    except ValueError:
        result = False
    # Assert
    assert result is False


def test_cloud_relay_must_preserve_every_selected_payload(live_cases):
    # Arrange
    data = {
        "live": {"cases": list(live_cases.values())},
        "cloud_observations": [
            {"topic": checks.profile()["topics"][r["stream"]], "payload": copy.deepcopy(r["input"])}
            for r in live_cases.values()
        ],
    }
    # Act
    complete = checks.relay(data)
    data["cloud_observations"].pop()
    missing = checks.relay(data)
    # Assert
    assert complete is True
    assert missing is False


def test_missing_capture_has_unknown_verdicts_not_a_vacuous_pass():
    # Arrange
    data = {}
    # Act
    result = checks.check_case(data, {}, {})
    # Assert
    assert len(result) == 75
    assert all(r["status"] == "unknown" for r in result)


def test_restart_conflict_cannot_replace_the_persisted_binding(boundaries):
    # Arrange
    row = next(
        r for r in boundaries["cases"] if r["stream"] == "speed" and r["mode"] == "restart_conflict"
    )
    row["positions"][0]["binding"] = '[0.8,"2026-01-01T00:00:00+00:00","good"]'
    # Act
    result = checks.component_case(row, boundaries)
    # Assert
    assert result is False


def test_evidence_adapter_recomputes_state_verdict_instead_of_accepting_summary(
    tmp_path, monkeypatch
):
    # Arrange
    from deployment_evidence import check_package, read_package

    package = tmp_path / "state-case"
    package.mkdir()
    (tmp_path / "deployment.json").write_text(json.dumps({"id": "paired"}))
    (tmp_path / "architecture.json").write_text(json.dumps({"id": "architecture"}))
    (package / "report.json").write_text(
        json.dumps(dict(kind="two_cluster_state", outcome="pass", state={"raw": "case"}))
    )
    calls = []

    def evaluator(data, deployment, manifest):
        calls.append((data, deployment, manifest))
        return [{"check": "C05.example", "status": "fail"}]

    monkeypatch.setattr(checks, "check_case", evaluator)
    # Act
    loaded, _ = read_package(package)
    result, _ = check_package(loaded, loaded["manifest"])
    # Assert
    assert result[0]["status"] == "fail"
    assert calls == [({"raw": "case"}, {"id": "paired"}, {"id": "architecture"})]


def test_refused_sample_cannot_be_used_as_a_fresh_duplicate_precondition(live_cases, monkeypatch):
    # Arrange
    row = copy.deepcopy(live_cases[("speed", "bad_quality")])
    row["condition_for"] = "duplicate"
    data = {"live": {"cases": list(live_cases.values()), "preconditions": [row]}}
    monkeypatch.setattr(checks, "attribution", lambda *_: True)
    # Act
    result = checks.check_case(data, {}, {})
    # Assert
    selected = next(r for r in result if r["check"] == "C05.precondition.speed.duplicate")
    assert selected["status"] == "fail"


def test_live_audit_reader_is_fenced_after_the_prepublication_serial(tmp_path):
    # Arrange
    from c05_state_probe import read
    from eirvah_controls.recovery import ConsumerStore

    path = tmp_path / "inbox.sqlite3"
    store = ConsumerStore(path)
    settings = DecisionAgentSettings(inbox_path=path)
    packet = {"eirvah:correlationId": "owned-correlation"}
    store.audit_state(
        "topic",
        packet,
        {"accepted": False, "reason": "bad_quality"},
        {"status": "unknown", "value": None, "source_timestamp": None},
        1.0,
    )
    store.close()
    # Act
    before = read(settings, {}, "owned-correlation")
    old = read(settings, {}, "owned-correlation", after=before["last_audit"])
    scoped = read(settings, {}, "owned-correlation", after=0)
    # Assert
    assert before["audits"] == []
    assert old["audits"] == []
    assert len(scoped["audits"]) == 1
    assert scoped["audits"][0]["correlation"] == "owned-correlation"


def test_component_probe_does_not_open_the_configured_live_inbox(tmp_path):
    # Arrange
    sentinel = tmp_path / "production-inbox"
    sentinel.write_text("leave this intact")
    settings = DecisionAgentSettings(
        inbox_path=sentinel,
        max_observation_age_s=checks.profile()["max_age_s"],
        require_positions=True,
    )
    result = {"cases": []}
    # Act
    component(settings, {"profile": checks.profile()}, result)
    # Assert
    assert sentinel.read_text() == "leave this intact"
    assert len(result["cases"]) == 36


def test_state_injection_uses_deployed_publisher_credentials_over_private_stdin(monkeypatch):
    import two_cluster_state as capture

    calls = []
    credentials = {"username": "publisher", "password": "unit-test-publisher-secret"}

    def kube(binding, *args, **kwargs):
        calls.append((binding, args, kwargs))
        return json.dumps({"mode": "live", "cases": [], "errors": []})

    monkeypatch.setattr(capture, "kube", kube)

    result = capture.probe(
        {"edge": {"context": "edge"}}, "consumer-pod", "live", {}, publisher=credentials
    )

    assert calls[0][2]["payload"]["publisher"] == credentials
    assert credentials["password"] not in str(calls[0][1])
    assert credentials["password"] not in json.dumps(result)


@pytest.mark.asyncio
async def test_live_state_probe_uses_publisher_account_and_fences_real_consumer_audits(
    tmp_path, monkeypatch
):
    from c05_state_probe import live, read
    from decision_agent_stub.service import DecisionAgentRuntime
    from eirvah_controls.recovery import ConsumerStore

    topic = checks.profile()["topics"]["speed"]
    settings = DecisionAgentSettings(
        inbox_path=tmp_path / "consumer.sqlite3",
        require_positions=True,
        mqtt_username="consumer",
        mqtt_password="consumer-secret",
        enabled=False,
    )
    store = ConsumerStore(settings.inbox_path)
    runtime = DecisionAgentRuntime(settings)
    runtime._store = store
    runtime._state.store = store
    packet = {
        "sosa:hasSimpleResult": 0.55,
        "sosa:resultTime": datetime.now(UTC).isoformat(),
        "eirvah:quality": "good",
        "eirvah:unit": "m/s",
        "eirvah:correlationId": generate_correlation_id(),
        "eirvah:position": {
            "producer": "modbus-test",
            "epoch": 1,
            "sequence": 1,
            "boundary": "adapter",
        },
    }
    runtime.observation(topic, packet, datetime.now(UTC))
    plan = {**checks.profile(), "topics": {"speed": topic}, "fresh_modes": []}
    credentials = {"username": "publisher", "password": "publisher-secret"}
    clients = []

    class Publisher:
        def __init__(self, host, **kwargs):
            clients.append(kwargs)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def publish(self, target, payload, **kwargs):
            runtime.observation(target, json.loads(payload), datetime.now(UTC))

    monkeypatch.setattr("aiomqtt.Client", Publisher)
    args = {"profile": plan, "publisher": credentials, "initial": read(settings, plan["topics"])}
    result = {"cases": [], "errors": []}
    try:
        await live(settings, args, result)

        assert clients == [{"port": settings.mqtt_port, **credentials}]
        assert [r["mode"] for r in result["cases"]] == [
            "initial_unknown",
            "accepted",
            "aged_out",
            "recovered",
        ]
        assert all(r["audit"]["serial"] > 1 for r in result["cases"])
        assert all(
            r["audit"]["correlation"] == r["input"]["eirvah:correlationId"] for r in result["cases"]
        )
        assert "publisher-secret" not in json.dumps(result)
        assert "consumer-secret" not in json.dumps(result)
        assert "active_case" not in result
    finally:
        store.close()

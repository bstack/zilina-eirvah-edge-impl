"""Staged E2 preserves native input lineage and checks both deployed MQTT destinations."""

import copy
from datetime import UTC, datetime

import pytest
from eirvah_contracts.signals import RawSignalEnvelope
from eirvah_contracts.ulid import generate_correlation_id
from two_cluster_e2_checks import check_case, commands_ok, data_ok, profile

from tests.scripts.test_e2_native import native_evidence as base_native


@pytest.fixture
def staged(tmp_path):
    native = base_native.__wrapped__(tmp_path)
    data = dict(native=native, replay_rows=[], observations={"edge": [], "cloud": []}, dlq=[])
    for original in native["rows"]:
        packet = copy.deepcopy(original["raw"])
        packet["correlation_id"] = generate_correlation_id()
        at = datetime.now(UTC).isoformat()
        for field in profile()["replay_rebased_fields"]:
            packet["payload"][field] = at
        row = dict(
            protocol=original["protocol"],
            case=original["case"],
            signal=original["signal"],
            source_observation=original["raw"]["correlation_id"],
            input=packet,
        )
        data["replay_rows"].append(row)
        if original["sample"].get("expected_error"):
            error = copy.deepcopy(original["dlq"])
            error["correlation_id"] = packet["correlation_id"]
            error["status"] = "error"
            error["payload"] = RawSignalEnvelope.model_validate(packet["payload"]).model_dump(
                mode="json"
            )
            data["dlq"].append(error)
        else:
            public = copy.deepcopy(original["packet"])
            public["eirvah:correlationId"] = packet["correlation_id"]
            public["sosa:resultTime"] = at
            for zone in ("edge", "cloud"):
                data["observations"][zone].append(
                    dict(topic=original["topic"], payload=copy.deepcopy(public))
                )
            if original["signal"] == "speed":
                row["command"] = copy.deepcopy(original["command"])
                row["baseline_command"] = copy.deepcopy(original["baseline_command"])
    return data


def test_complete_native_derived_replay_preserves_meaning(staged):
    result = data_ok(staged)

    assert result is True


@pytest.mark.parametrize(
    "mutation",
    [
        "missing_row",
        "missing_cloud",
        "changed_value",
        "changed_unit",
        "changed_identity",
        "changed_quality",
        "changed_position",
        "changed_native_input",
        "wrong_source_id",
        "unexpected_bad_publication",
        "missing_dlq",
        "wrong_decision",
        "wrong_target",
    ],
)
def test_misleading_or_incomplete_replay_cannot_pass(staged, mutation):
    row = staged["replay_rows"][0]
    if mutation == "missing_row":
        staged["replay_rows"].pop()
    elif mutation == "missing_cloud":
        staged["observations"]["cloud"].pop(0)
    elif mutation == "changed_value":
        staged["observations"]["cloud"][0]["payload"]["sosa:hasSimpleResult"] = 99
    elif mutation == "changed_unit":
        staged["observations"]["cloud"][0]["payload"]["eirvah:unit"] = "km/h"
    elif mutation == "changed_identity":
        staged["observations"]["cloud"][0]["payload"]["sosa:madeBySensor"] = {"@id": "wrong"}
    elif mutation == "changed_quality":
        staged["observations"]["cloud"][0]["payload"]["eirvah:quality"] = "bad"
    elif mutation == "changed_position":
        staged["observations"]["cloud"][0]["payload"]["eirvah:position"]["epoch"] += 1
    elif mutation == "changed_native_input":
        row["input"]["payload"]["value"] = 0.6
    elif mutation == "wrong_source_id":
        row["source_observation"] = "unrelated"
    elif mutation == "unexpected_bad_publication":
        bad = next(r for r in staged["replay_rows"] if r["case"] == 3 and r["signal"] == "speed")
        public = copy.deepcopy(staged["observations"]["cloud"][0])
        public["payload"]["eirvah:correlationId"] = bad["input"]["correlation_id"]
        staged["observations"]["cloud"].append(public)
    elif mutation == "missing_dlq":
        staged["dlq"].pop()
    elif mutation == "wrong_decision":
        row["command"]["requested_value"] = 25
    elif mutation == "wrong_target":
        row["command"]["target_uns_topic"] = "wrong"
        row["baseline_command"]["target_uns_topic"] = "wrong"

    try:
        result = data_ok(staged)
    except (KeyError, ValueError, TypeError):
        result = False

    assert result is False


def test_missing_e2_package_is_unknown():
    checks = check_case(None, {}, {})

    assert {r["status"] for r in checks} == {"unknown"}


def test_commands_must_reference_the_same_deployed_replay(staged, monkeypatch):
    import two_cluster_e2_checks as module

    monkeypatch.setattr(module, "evaluate_commands", lambda *a, **k: dict(command_case="pass"))
    replay = staged["replay_rows"][0]
    staged["commands"] = dict(
        rows=[
            dict(
                protocol=replay["protocol"],
                case=replay["case"],
                source_observation="unrelated",
                derived_command=replay["command"],
            )
        ]
    )

    staged["cloud_receipts"] = dict(
        source=dict(uid="cloud", pod="gateway"),
        probe=dict(
            remote=dict(
                overflow=False,
                records=[
                    dict(
                        action="request_received",
                        correlation_id="cmd",
                        host="gateway",
                        target="target",
                        requested_value=22,
                    )
                ],
            )
        ),
    )
    staged["inventory_before"] = dict(pods={"gateway": dict(component="broker-link", uid="cloud")})
    staged["commands"]["inventory_before"] = copy.deepcopy(staged["inventory_before"])
    staged["commands"]["rows"][0]["command"] = dict(
        correlation_id="cmd", target_uns_topic="target", requested_value=22
    )

    result = commands_ok(staged)

    assert result is False

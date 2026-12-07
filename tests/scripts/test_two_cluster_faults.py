"""Two-cluster C10 evidence is scoped, replay-safe and bound to actual ingress."""

import copy
import hashlib
import json

import pytest
from two_cluster_deployment import DEFAULT_CONFIG, load
from two_cluster_faults import GATEWAY, PROFILE, ROOT, actors, check_case

from tests.scripts.test_fault_checks import evidence as base_evidence


@pytest.fixture
def paired():
    data = base_evidence.__wrapped__()
    deployment = dict(config=load(DEFAULT_CONFIG))
    manifest = {"id": "paired"}
    before = {
        r: dict(
            component=r,
            context=deployment["config"][z]["context"],
            namespace=deployment["config"][z]["namespace"],
            ready=True,
            images=["image"],
            volumes={"disk": r},
            uid=r,
            pod=r + "-pod",
        )
        for r, z in actors().items()
    }
    path = "services/actuation-signal-publisher/src/actuation_signal_publisher/service.py"
    sample = dict(
        actor=copy.deepcopy(before["actuation-signal-publisher"]),
        hashes={path: hashlib.sha256((ROOT / path).read_bytes()).hexdigest()},
    )
    source_path = "services/modbus-simulator/src/modbus_simulator/server.py"
    source_sample = dict(
        actor=copy.deepcopy(before["modbus-simulator"]),
        hashes={source_path: hashlib.sha256((ROOT / source_path).read_bytes()).hexdigest()},
    )
    data["two_cluster"] = dict(
        profile_sha256=hashlib.sha256(PROFILE.read_bytes()).hexdigest(),
        deployment=deployment,
        manifest=manifest,
        actors_before=before,
        actors_after=copy.deepcopy(before),
        actor_samples=[sample, source_sample],
        restored=True,
        errors=[],
    )
    for case in data["cases"]:
        for key in ("first_result", "replay_result"):
            reply = case[key]
            if reply:
                reply["written_at"] = case["command"]["requested_at"]
                if reply["decision"] == "unknown":
                    reply["outcome_reason"] = "native_outcome_uncertain"
                elif reply["decision"] == "reject":
                    reply["rejection_reason"] = "native_write_refused"
        for ledger_row in case["first_ledger"]:
            if ledger_row.get("result"):
                ledger_row["result"]["written_at"] = case["command"]["requested_at"]
        command = case["command"]
        case["cloud_ingress"] = dict(
            source=dict(
                component="broker-link-cloud",
                pod="gateway",
                **{k: deployment["config"]["cloud"][k] for k in ("context", "namespace")},
            ),
            probe=dict(
                remote=dict(
                    overflow=False,
                    record_seq=1,
                    source_hashes={
                        GATEWAY: hashlib.sha256((ROOT / GATEWAY).read_bytes()).hexdigest()
                    },
                    records=[
                        dict(
                            record_seq=1,
                            host="gateway",
                            action="request_received",
                            correlation_id=command["correlation_id"],
                            requester=command["requester"],
                            requested_value=command["requested_value"],
                            target=command["target_uns_topic"],
                        )
                    ],
                )
            ),
        )
        if case["id"] == "delayed_expired_command":
            case["ingress_hold"] = dict(
                component="broker-link",
                replicas=0,
                **{k: deployment["config"]["cloud"][k] for k in ("context", "namespace")},
            )
    return data, deployment, manifest


def test_six_fault_cases_pass_for_complete_paired_evidence(paired):
    checks = check_case(*paired)

    assert len(checks) == 9
    assert {c["status"] for c in checks} == {"pass"}


@pytest.mark.parametrize(
    "mutation",
    [
        "missing_cloud",
        "wrong_cluster",
        "wrong_image",
        "new_ledger",
        "changed_build",
        "lost_receipt",
        "journal_gap",
        "wrong_payload",
        "legacy_ingress",
        "double_effect",
        "changed_retry",
        "not_restored",
        "capture_error",
    ],
)
def test_incomplete_or_contradictory_fault_evidence_cannot_pass(paired, mutation):
    data, _, _ = paired
    case = data["cases"][0]
    bound = data["two_cluster"]
    if mutation == "missing_cloud":
        del case["cloud_ingress"]
    elif mutation == "wrong_cluster":
        bound["actors_after"]["broker-link"]["context"] = "other"
    elif mutation == "wrong_image":
        bound["actors_after"]["actuation-signal-publisher"]["images"] = ["other"]
    elif mutation == "new_ledger":
        bound["actors_after"]["actuation-signal-publisher"]["volumes"] = {"disk": "new"}
    elif mutation == "changed_build":
        case["cloud_ingress"]["probe"]["remote"]["source_hashes"][GATEWAY] = "wrong"
    elif mutation == "lost_receipt":
        case["cloud_ingress"]["probe"]["remote"]["records"] = []
    elif mutation == "journal_gap":
        case["cloud_ingress"]["probe"]["remote"]["record_seq"] = 2
    elif mutation == "wrong_payload":
        case["cloud_ingress"]["probe"]["remote"]["records"][0]["requested_value"] = 999
    elif mutation == "legacy_ingress":
        data["cases"][-1]["ingress_hold"]["component"] = "amqp-actuation-event-subscriber"
    elif mutation == "double_effect":
        case["after"]["effects"] *= 2
    elif mutation == "changed_retry":
        case["replay_command"]["deadline"] = "invalid"
    elif mutation == "not_restored":
        data["restored"] = False
    elif mutation == "capture_error":
        data["capture_errors"] = ["TimeoutExpired"]

    checks = check_case(*paired)

    assert any(c["status"] != "pass" for c in checks)
    assert next(c for c in checks if c["check"] == "C10.experiment")["status"] != "pass"


def test_saved_fault_package_uses_its_own_evaluator(paired, tmp_path):
    from deployment_evidence import check_package, read_package

    data, deployment, manifest = paired
    folder = tmp_path / "faults"
    folder.mkdir()
    (folder / "report.json").write_text(json.dumps(dict(kind="two_cluster_faults", faults=data)))
    (tmp_path / "deployment.json").write_text(json.dumps(deployment))
    (tmp_path / "architecture.json").write_text(json.dumps(manifest))

    package, files = read_package(folder)
    checks, closed = check_package(package, manifest)

    assert {c["status"] for c in checks} == {"pass"}
    assert package["records"] == [] and package["commands"] == [] and closed == set()
    assert PROFILE in files


def test_absent_fault_capture_is_unknown():
    checks = check_case(None, {}, {})

    assert {c["status"] for c in checks} == {"unknown"}


@pytest.mark.parametrize(
    "mutation", ["missing_completion_time", "uncertainty_as_refusal", "changed_outcome_target"]
)
def test_outcome_representation_is_checked_from_fault_replies(paired, mutation):
    data, _, _ = paired
    if mutation == "missing_completion_time":
        del data["cases"][0]["replay_result"]["written_at"]
    elif mutation == "uncertainty_as_refusal":
        reply = data["cases"][1]["first_result"]
        reply["decision"] = "reject"
        reply["rejection_reason"] = "write_timeout"
    else:
        data["cases"][0]["replay_result"]["target_uns_topic"] = "changed"

    checks = check_case(*paired)

    assert next(c for c in checks if c["check"] == "C10.outcome_meaning")["status"] != "pass"

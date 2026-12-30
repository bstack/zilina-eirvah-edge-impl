"""C11 verdicts require raw traffic identities, queue conservation and owned provenance."""

import copy
import hashlib
import json

import pytest
from control import build_command
from eirvah_contracts.authorization import command_digest
from traffic_checks import PROFILE, ROLES, ROOT, check_case, profile
from two_cluster_deployment import DEFAULT_CONFIG, load


@pytest.fixture
def paired():
    p = profile()
    deployment = dict(config=load(DEFAULT_CONFIG))
    manifest = {"id": "paired"}
    before = {
        r: dict(
            component=r,
            context=deployment["config"][z]["context"],
            namespace=deployment["config"][z]["namespace"],
            ready=True,
            images=["image"],
            volumes={"pvc": r},
            uid=r,
        )
        for r, z in ROLES.items()
    }
    hashes = {
        path: hashlib.sha256((ROOT / path).read_bytes()).hexdigest()
        for path in (
            "libs/eirvah-observability/src/eirvah_observability/execution.py",
            "libs/eirvah-contracts/src/eirvah_contracts/actuation.py",
            "libs/eirvah-contracts/src/eirvah_contracts/authorization.py",
            "services/actuation-signal-publisher/src/actuation_signal_publisher/service.py",
        )
    }
    data = dict(
        profile_sha256=hashlib.sha256(PROFILE.read_bytes()).hexdigest(),
        deployment=deployment,
        manifest=manifest,
        actors_before=before,
        actors_after=copy.deepcopy(before),
        restored=True,
        errors=[],
        actor_samples=[
            dict(actor=copy.deepcopy(before[r]), hashes=hashes)
            for r in set(ROLES) - {"decision-agent-stub", "broker-link", "rabbitmq"}
        ],
        load_started_ns=1,
        load_finished_ns=100,
        data_inputs=[],
        observations={"edge": [], "cloud": []},
        mixed_commands=[],
        expired_commands=[],
        results=[],
        writer=dict(rows=[], clock=dict(domain="shared")),
        writer_journal=dict(
            overflow=False, record_seq=p["command_count"], source_hashes=hashes, records=[]
        ),
        queues_after={
            "edge": [dict(messages_ready=0, messages_unacknowledged=0)],
            "cloud": [dict(messages_ready=0, messages_unacknowledged=0)],
        },
    )
    for i in range(p["data_count"]):
        cid = "sample-" + str(i)
        at = "2026-12-07T12:00:00Z"
        data["data_inputs"].append(
            dict(correlation_id=cid, payload=dict(value=i, source_timestamp=at))
        )
        row = dict(
            topic=p["topic"],
            received_ns=50,
            payload={
                "eirvah:correlationId": cid,
                "sosa:hasSimpleResult": i,
                "eirvah:valueType": "int64",
                "eirvah:quality": "good",
                "sosa:resultTime": at,
            },
        )
        for z in ("edge", "cloud"):
            data["observations"][z].append(copy.deepcopy(row))
    event = dict(inspection_id="inspection-1", bottle_id=1, passed=False)
    data["mixed_source"] = dict(events=[dict(id="inspection-1", payload=event)])
    for z in ("edge", "cloud"):
        data["observations"][z].append(
            dict(
                topic="test/bottle_inspection",
                received_ns=50,
                payload={"sosa:hasSimpleResult": json.dumps(event)},
            )
        )
    for i in range(p["command_count"]):
        command = build_command("conveyor", "speed", 0.4)
        body = command.model_dump(mode="json")
        data["mixed_commands"].append(
            dict(
                command=body,
                started_ns=i + 1,
                elapsed_s=0.2,
                result={**body, "decision": "approve"},
                native=dict(state=dict(block=dict(conveyor=dict(setpoint=40)))),
            )
        )
        data["writer"]["rows"].append(
            dict(
                command_id=command.correlation_id, state="completed", digest=command_digest(command)
            )
        )
        data["writer_journal"]["records"].append(
            dict(
                record_seq=i + 1,
                record_id=str(i),
                action="write_initiated",
                correlation_id=command.correlation_id,
                command_digest=command_digest(command),
                target=command.target_uns_topic,
                requested_value=0.4,
                approval_verified=True,
            )
        )
    for _i in range(p["expired_count"]):
        body = build_command("conveyor", "speed", 0.5).model_dump(mode="json")
        data["expired_commands"].append(dict(command=body))
        data["results"].append({**body, "decision": "reject"})
    snapshot = dict(meta=dict(db_id="source"), last_effect=8, clock=dict(domain="shared"))
    data["outage"] = dict(
        zone="cloud",
        replicas=0,
        edge_pending=p["expired_count"],
        elapsed_after_ready_s=1,
        source_before=copy.deepcopy(snapshot),
        source_after=copy.deepcopy(snapshot),
        held_clock=dict(wall=1e12),
    )
    limit = p["queue_policy"]["x-max-length"]
    data["deployed_policy"] = p["queue_policy"]
    data["capacity"] = dict(
        arguments=p["queue_policy"],
        attempts=[
            dict(id=str(i), status="ack" if i < limit else "nack")
            for i in range(limit + p["capacity_extra"])
        ],
        drained=[str(i) for i in range(limit)],
        ready_before_drain=limit,
        ready_after_drain=0,
        deleted=True,
    )
    return data, deployment, manifest


def test_complete_c11_evidence_passes(paired):
    checks = check_case(*paired)

    assert len(checks) == 5
    assert {c["status"] for c in checks} == {"pass"}


@pytest.mark.parametrize(
    "mutation",
    [
        "lost_data",
        "altered_data",
        "lost_event",
        "late_command",
        "duplicate_write",
        "wrong_readback",
        "missing_reply",
        "expired_write",
        "backlog",
        "over_capacity",
        "cached_capacity",
        "false_ack",
        "missing_drain",
        "wrong_cluster",
        "changed_image",
        "changed_source",
        "missing_clock",
        "not_restored",
        "interrupted",
    ],
)
def test_missing_or_contradictory_traffic_cannot_pass(paired, mutation):
    data, _, _ = paired
    if mutation == "lost_data":
        data["observations"]["cloud"].pop(0)
    elif mutation == "altered_data":
        data["observations"]["cloud"][0]["payload"]["sosa:hasSimpleResult"] = -1
    elif mutation == "lost_event":
        data["observations"]["cloud"].pop()
    elif mutation == "late_command":
        data["mixed_commands"][0]["elapsed_s"] = 100
    elif mutation == "duplicate_write":
        row = copy.deepcopy(data["writer_journal"]["records"][0])
        row.update(record_id="extra", record_seq=6)
        data["writer_journal"]["records"].append(row)
        data["writer_journal"]["record_seq"] = 6
    elif mutation == "wrong_readback":
        data["mixed_commands"][0]["native"]["state"]["block"]["conveyor"]["setpoint"] = 50
    elif mutation == "missing_reply":
        data["results"].pop()
    elif mutation == "expired_write":
        data["outage"]["source_after"]["last_effect"] += 1
    elif mutation == "backlog":
        data["queues_after"]["edge"][0]["messages_ready"] = 1
    elif mutation == "over_capacity":
        data["capacity"]["ready_before_drain"] = 257
    elif mutation == "cached_capacity":
        data["capacity"]["ready_before_drain"] = 0
    elif mutation == "false_ack":
        data["capacity"]["attempts"][-1]["status"] = "ack"
    elif mutation == "missing_drain":
        data["capacity"]["drained"].pop()
    elif mutation == "wrong_cluster":
        data["actors_after"]["rabbitmq"]["context"] = "other"
    elif mutation == "changed_image":
        data["actors_after"]["actuation-signal-publisher"]["images"] = ["other"]
    elif mutation == "changed_source":
        data["actor_samples"][0]["hashes"] = {
            next(iter(data["actor_samples"][0]["hashes"])): "wrong"
        }
    elif mutation == "missing_clock":
        data["writer"]["clock"]["domain"] = ""
    elif mutation == "not_restored":
        data["restored"] = False
    elif mutation == "interrupted":
        data["errors"] = ["TimeoutExpired"]

    checks = check_case(*paired)

    assert any(c["status"] != "pass" for c in checks)
    assert checks[-1]["status"] != "pass"


def test_c11_saved_package_uses_independent_checks(paired, tmp_path):
    from deployment_evidence import check_package, read_package

    data, deployment, manifest = paired
    folder = tmp_path / "traffic"
    folder.mkdir()
    (folder / "report.json").write_text(json.dumps(dict(kind="two_cluster_traffic", traffic=data)))
    (tmp_path / "deployment.json").write_text(json.dumps(deployment))
    (tmp_path / "architecture.json").write_text(json.dumps(manifest))

    package, files = read_package(folder)
    checks, _ = check_package(package, manifest)

    assert {c["status"] for c in checks} == {"pass"}
    assert PROFILE in files and not package["commands"] and not package["records"]


def test_missing_capture_is_unknown():
    checks = check_case(None, {}, {})

    assert {c["status"] for c in checks} == {"unknown"}


def test_traffic_reconciliation_preserves_separate_actor_clock_domains(paired):
    data, deployment, manifest = paired
    data["writer"]["clock"]["domain"] = "writer-vm"
    for key in ("source_before", "source_after"):
        data["outage"][key]["clock"]["domain"] = "source-vm"

    result = check_case(data, deployment, manifest)

    assert {row["status"] for row in result} == {"pass"}

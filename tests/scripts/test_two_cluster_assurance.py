"""Synthetic assurance fixtures; actual two-cluster captures are separate evidence."""

from __future__ import annotations

import copy
import hashlib
import json
import os
import subprocess
import sys

import pytest
from assurance_components import contract_capture, retention_capture
from contract_checks import checks as compatibility_checks
from two_cluster_assurance import PROFILE, ROOT, checks

from tests.scripts.test_contract_checks import package_fixture


def assurance_fixture(tmp_path):
    p = package_fixture()
    plan = json.loads(PROFILE.read_text())
    contract = contract_capture()
    probe = p["run"]["contracts"]["component_probes"]["edge"]
    probe["result"]["bindings"] = contract["bindings"]
    probe["result"]["observations"] = [{**r, "accepted": True} for r in contract["observations"]]
    samples = {
        r["topic"]: r["packet"]
        for r in contract["observations"]
        if r["topic"] in plan["live_topics"]
    }
    pinned = dict(
        schema_version="1.0",
        profile=plan,
        profile_sha256=hashlib.sha256(PROFILE.read_bytes()).hexdigest(),
    )
    live = {
        **copy.deepcopy(pinned),
        "samples": samples,
        "receiver_before": copy.deepcopy(probe["identity_before"]),
        "receiver_after": copy.deepcopy(probe["identity_after"]),
        "receiver_logs": [
            dict(
                topic=t,
                correlation_id=v["eirvah:correlationId"],
                event="observation_contract_valid",
            )
            for t, v in samples.items()
        ],
    }
    source = copy.deepcopy(p["run"]["inventory"]["pods"]["actuation-signal-publisher"])
    source["image_id"] = "sha256:" + "1" * 64
    h = hashlib.sha256((ROOT / plan["ledger_source"]).read_bytes()).hexdigest()
    component = retention_capture(tmp_path / "retention")
    v = dict(uid="ledger-uid", volume="ledger-volume", phase="Bound")
    retention = {
        **copy.deepcopy(pinned),
        "ledger_sha256": h,
        "component": component,
        "writer_before": source,
        "writer_after": copy.deepcopy(source),
        "volume_before": v,
        "volume_after": copy.deepcopy(v),
    }
    p["run"]["inventory"]["ledger_volume"] = {k: v[k] for k in ("uid", "volume")}
    for key in ("journal_starts", "journal_ends"):
        remote = p["run"][key]["actuation-signal-publisher"]["remote"]
        remote["source_hashes"] = {plan["ledger_source"]: h}
        remote["writer_policy"] = dict(retention_s=86400, ledger_path=plan["ledger_path"])
    # Normal command/replay and the separate compatibility positive control.
    from eirvah_contracts.actuation import ActuationRequest
    from eirvah_contracts.authorization import command_digest

    replay = copy.deepcopy(p["run"]["commands"][0])
    replay["result"]["replayed"] = True
    positive = copy.deepcopy(replay)
    positive["command"]["correlation_id"] = "01ARZ3NDEKTSV4RRFFQ69G5FAW"
    positive["result"]["replayed"] = False
    new_id = positive["command"]["correlation_id"]
    new_digest = command_digest(ActuationRequest.model_validate(positive["command"]))
    p["run"]["commands"] += [replay, positive]
    new_ledger = {**p["run"]["ledger"][0], "command_id": new_id, "digest": new_digest}
    p["run"]["ledger"].append(new_ledger)
    p["run"]["ledger_query_ids"].append(new_id)
    for segment in p["segments"]:
        remote = segment["end"]["remote"]
        old_rows = remote["records"]
        count = len(old_rows)
        new_rows = []
        for row in old_rows:
            added = copy.deepcopy(row)
            added.update(
                correlation_id=new_id,
                command_digest=new_digest,
                record_id=row["record_id"] + "-new",
                record_seq=row["record_seq"] + count,
                monotonic_ns=row["monotonic_ns"] + count,
                attempt_id="new-attempt",
            )
            new_rows.append(added)
        remote["records"] = old_rows + new_rows
        remote["record_seq"] += count
    c = p["run"]["contracts"]
    c["positive_command_id"] = new_id
    c["ledger"] = [new_ledger]
    c["writer_start"] = copy.deepcopy(p["run"]["journal_starts"]["actuation-signal-publisher"])
    c["writer_start"]["remote"]["record_seq"] = 4
    c["writer_end"] = copy.deepcopy(p["run"]["journal_ends"]["actuation-signal-publisher"])
    c["writer_end"]["remote"]["records"] = c["writer_end"]["remote"]["records"][4:]
    p["run"]["assurance"] = dict(live=live, retention=retention)
    return p


def prior_checks(p):
    return compatibility_checks(p) + [
        dict(check=k, status="pass")
        for k in (
            "C12.route_capture",
            "C12.collection_coverage",
            "C09.deployment_ledger",
            "C03.transport_binding",
        )
    ]


def status(p, name):
    return next(c["status"] for c in checks(p, prior_checks(p)) if c["check"] == name)


def test_both_assurance_checks_pass_for_complete_matched_evidence(tmp_path):
    p = assurance_fixture(tmp_path)
    result = checks(p, prior_checks(p))
    assert {c["check"] for c in result} == {"C03.full_semantics", "C09.complete_history"}
    assert all(c["status"] == "pass" for c in result), result


@pytest.mark.parametrize(
    "mutation,check,expected",
    [
        ("missing_binding", "C03.full_semantics", "unknown"),
        ("binding_refused", "C03.full_semantics", "fail"),
        ("wrong_identity", "C03.full_semantics", "fail"),
        ("missing_live", "C03.full_semantics", "unknown"),
        ("bad_live_unit", "C03.full_semantics", "fail"),
        ("bad_inspection", "C03.full_semantics", "fail"),
        ("missing_receipt", "C03.full_semantics", "unknown"),
        ("refused_receipt", "C03.full_semantics", "fail"),
        ("changed_receiver", "C03.full_semantics", "fail"),
        ("retention_boundary", "C09.complete_history", "fail"),
        ("restart_token", "C09.complete_history", "fail"),
        ("ledger_hash", "C09.complete_history", "fail"),
        ("writer_policy", "C09.complete_history", "fail"),
        ("volume", "C09.complete_history", "fail"),
        ("writer_uid", "C09.complete_history", "unknown"),
        ("writer_image", "C09.complete_history", "unknown"),
        ("no_replay", "C09.complete_history", "unknown"),
        ("extra_initiation", "C09.complete_history", "fail"),
        ("wrong_profile", "C09.complete_history", "unknown"),
    ],
)
def test_missing_or_contradictory_assurance_does_not_pass(tmp_path, mutation, check, expected):
    p = assurance_fixture(tmp_path)
    a = p["run"]["assurance"]
    r = a["retention"]
    live = a["live"]
    rows = p["run"]["contracts"]["component_probes"]["edge"]["result"]["observations"]
    if mutation == "missing_binding":
        rows.pop()
    elif mutation == "binding_refused":
        rows[0]["accepted"] = False
    elif mutation == "wrong_identity":
        rows[0]["packet"]["sosa:madeBySensor"]["@id"] = "wrong"
    elif mutation == "missing_live":
        live["samples"].pop(next(iter(live["samples"])))
    elif mutation == "bad_live_unit":
        next(iter(live["samples"].values()))["eirvah:unit"] = "wrong"
    elif mutation == "bad_inspection":
        topic = next(t for t in live["samples"] if t.endswith("bottle_inspection"))
        live["samples"][topic]["sosa:hasSimpleResult"] = "{}"
    elif mutation == "missing_receipt":
        live["receiver_logs"].pop()
    elif mutation == "refused_receipt":
        live["receiver_logs"][0]["event"] = "observation_contract_refused"
    elif mutation == "changed_receiver":
        live["receiver_after"]["uid"] = "wrong"
    elif mutation == "retention_boundary":
        r["component"]["points"][1]["at"] += 1
    elif mutation == "restart_token":
        r["component"]["restarts"][0]["old_token_refused"] = False
    elif mutation == "ledger_hash":
        r["ledger_sha256"] = "wrong"
    elif mutation == "writer_policy":
        p["run"]["journal_ends"]["actuation-signal-publisher"]["remote"]["writer_policy"][
            "retention_s"
        ] = 1
    elif mutation == "volume":
        r["volume_after"]["uid"] = "wrong"
    elif mutation == "writer_uid":
        r["writer_before"]["uid"] = "wrong"
        r["writer_after"]["uid"] = "wrong"
    elif mutation == "writer_image":
        r["writer_before"]["image_id"] = "wrong"
        r["writer_after"]["image_id"] = "wrong"
    elif mutation == "no_replay":
        p["run"]["commands"] = [e for e in p["run"]["commands"] if not e["result"].get("replayed")]
    elif mutation == "extra_initiation":
        records = p["run"]["journal_ends"]["actuation-signal-publisher"]["remote"]["records"]
        row = copy.deepcopy(next(x for x in records if x["action"] == "write_initiated"))
        row["record_id"] = "extra"
        records.append(row)
    elif mutation == "wrong_profile":
        r["profile_sha256"] = "wrong"
    assert status(p, check) == expected, checks(p, prior_checks(p))


def test_no_assurance_is_not_promoted_by_compatibility_pass():
    assert checks(package_fixture(), []) == []


def test_cli_replaces_only_the_selected_c03_c09_obligations(tmp_path):
    p = assurance_fixture(tmp_path)
    run = tmp_path / "deployment" / "rehearsal"
    run.mkdir(parents=True)
    (run / "report.json").write_text(json.dumps(p["run"]))
    (run.parent / "deployment.json").write_text(json.dumps(p["deployment"]))
    (run.parent / "architecture.json").write_text(json.dumps(p["manifest"]))
    out = tmp_path / "evaluation"
    result = subprocess.run(
        [
            sys.executable,
            "scripts/conformance.py",
            "--deployment-evidence",
            str(run),
            "--output",
            str(out),
        ],
        capture_output=True,
        # The CLI only needs local repository identity. Isolate it from partial
        # process-injected Git config left by environment-restoring test cases.
        env={
            k: v
            for k, v in os.environ.items()
            if k != "GIT_CONFIG_COUNT"
            and not k.startswith(("GIT_CONFIG_KEY_", "GIT_CONFIG_VALUE_"))
        },
        cwd=ROOT,
        text=True,
        timeout=30,
    )
    assert result.returncode == 2, result.stdout + result.stderr
    report = json.loads((out / "report.json").read_text())
    selected = {c["check"]: c["status"] for c in report["deployment_checks"]}
    assert selected["C03.full_semantics"] == selected["C09.complete_history"] == "pass"
    rules = {r["id"]: r["status"] for r in report["rules"]}
    assert rules["C03"] == rules["C09"] == "pass"
    assert rules["C04"] == "unknown" and report["overall"] == "unknown"


def test_receiver_readiness_waits_for_every_selected_topic(monkeypatch):
    import two_cluster_assurance as module

    rows = iter(
        [
            [dict(topic="speed", event="observation_contract_valid")],
            [dict(topic=t, event="observation_contract_valid") for t in ("speed", "inspection")],
        ]
    )
    calls = []
    monkeypatch.setattr(module, "log_rows", lambda *args: calls.append(args) or next(rows))
    monkeypatch.setattr(module.time, "sleep", lambda _: None)

    module.receiver_ready({}, dict(pod="selected-receiver"), "since", ["speed", "inspection"])

    assert len(calls) == 2
    assert all(call[2] == "selected-receiver" for call in calls)


def test_pod_health_without_receiver_activity_is_not_semantic_readiness(monkeypatch):
    import two_cluster_assurance as module

    monkeypatch.setattr(module, "log_rows", lambda *args: [])

    with pytest.raises(RuntimeError, match="subscriptions are not active"):
        module.receiver_ready({}, dict(pod="selected-receiver"), "since", ["speed"], timeout_s=0)

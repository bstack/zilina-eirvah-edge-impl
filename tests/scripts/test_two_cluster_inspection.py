"""C06 must expose incomplete delivery and preserve immutable business identity."""

import copy
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import two_cluster_inspection_checks as checks
from c06_inspection_probe import command, component, event
from eirvah_contracts.actuation import ActuationRequest
from eirvah_contracts.authorization import command_digest


@pytest.fixture(scope="module")
def components():
    result = {"cases": []}
    component(checks.profile(), result)
    return result


def test_production_store_boundaries_satisfy_all_selected_cases(components):
    # Arrange
    cases = components["cases"]
    # Act
    results = {r["name"]: checks.component_case(r) for r in cases}
    # Assert
    assert set(results) == set(checks.profile()["component_cases"])
    assert len(results) == 26
    assert all(results.values()), results


@pytest.mark.parametrize(
    "defect",
    [
        "equal_age_fresh",
        "pending_evicted",
        "retention_extended",
        "capacity_overwritten",
        "source_unreceived_evicted",
        "wrap_reused",
    ],
)
def test_boundary_oracle_refuses_changed_policies_or_overwritten_records(components, defect):
    # Arrange
    by_name = {r["name"]: copy.deepcopy(r) for r in components["cases"]}
    if defect == "equal_age_fresh":
        row = by_name["age_equal"]
        row["row"]["disposition"] = "pending"
    elif defect == "pending_evicted":
        row = by_name["consumer_retention_after"]
        row["pending"] = None
    elif defect == "retention_extended":
        row = by_name["consumer_retention_before"]
        row["now"] += 60
    elif defect == "capacity_overwritten":
        row = by_name["consumer_capacity"]
        row["after"][0]["digest"] = "changed"
    elif defect == "source_unreceived_evicted":
        row = by_name["source_retention_after"]
        row["ids"].remove(row["unreceived"])
    else:
        row = by_name["session_wrap"]
        row["after"]["inspection_id"] = row["before"]["inspection_id"]
    # Act
    result = checks.component_case(row)
    # Assert
    assert result is False


@pytest.fixture
def cohort():
    at = datetime(2026, 1, 1, tzinfo=UTC)
    passed = event("0000000000000001", 1, 1, at, True)
    failed = event("0000000000000001", 2, 2, at)
    cmd = command(failed, at.timestamp() + 0.1, checks.profile()["max_age_s"])
    stored = ActuationRequest.model_validate(cmd)
    native = dict(
        serial=1, payload=dict(target=28, status=1, value=2, before_count=0, after_count=1)
    )
    start = dict(
        last_serial=0,
        last_effect=0,
        meta=dict(created="0", received="0", db_id="source"),
        state={"block": {"reject": {"count": 0}}},
    )
    source = dict(
        last_serial=2,
        last_effect=1,
        meta=dict(created="2", received="2", db_id="source"),
        pending=0,
        state={"block": {"reject": {"count": 1}}},
        effects=[native],
        clock={"domain": "edge-clock"},
        events=[
            dict(id=b["inspection_id"], serial=i, payload=b, received=1)
            for i, b in enumerate((passed, failed), 1)
        ],
    )
    consumer = dict(
        clock={"domain": "edge-clock"},
        inspections=[
            dict(
                id=passed["inspection_id"],
                digest=checks.body_digest(passed),
                payload=passed,
                disposition="passed",
                command_id=None,
                command=None,
            ),
            dict(
                id=failed["inspection_id"],
                digest=checks.body_digest(failed),
                payload=failed,
                disposition="completed",
                command_id=stored.correlation_id,
                command=cmd,
            ),
        ],
    )
    writer = dict(
        clock={"domain": "edge-clock"},
        rows=[
            dict(command_id=stored.correlation_id, state="completed", digest=command_digest(stored))
        ],
    )
    return dict(start=start, source=source, consumer=consumer, writer=writer)


def test_complete_native_cohort_reconciles_source_commands_and_effects(cohort):
    # Arrange
    data = cohort
    # Act
    result = checks.assess_coverage(data)
    # Assert
    assert result["status"] == "pass"
    assert result["generated"] == 2
    assert result["completed"] == 1


@pytest.mark.parametrize(
    "defect,expected",
    [
        ("inbox", "unknown"),
        ("source", "fail"),
        ("effect", "fail"),
        ("writer", "unknown"),
        ("duplicate_effect", "fail"),
        ("meaning", "fail"),
        ("clock", "unknown"),
        ("pending", "unknown"),
    ],
)
def test_missing_or_conflicting_evidence_does_not_report_completion(cohort, defect, expected):
    # Arrange
    if defect == "inbox":
        cohort["consumer"]["inspections"].pop(0)
    elif defect == "source":
        cohort["source"]["events"].pop(0)
    elif defect == "effect":
        cohort["source"]["effects"] = []
    elif defect == "writer":
        cohort["writer"]["rows"] = []
    elif defect == "duplicate_effect":
        extra = copy.deepcopy(cohort["source"]["effects"][0])
        extra["serial"] = 2
        cohort["source"]["effects"].append(extra)
        cohort["source"]["last_effect"] = 2
    elif defect == "meaning":
        cohort["consumer"]["inspections"][1]["digest"] = "changed"
    elif defect == "clock":
        cohort["writer"]["clock"]["domain"] = ""
    else:
        cohort["consumer"]["inspections"][1]["disposition"] = "pending"
    # Act
    result = checks.assess_coverage(cohort)
    # Assert
    assert result["status"] == expected


def test_withheld_deliveries_are_explicitly_missing_not_declared_lost(cohort):
    # Arrange
    cohort["consumer"]["inspections"] = []
    cohort["source"]["pending"] = 2
    for row in cohort["source"]["events"]:
        row["received"] = 0
    # Act
    result = checks.assess_coverage(cohort)
    # Assert
    assert result["status"] == "unknown"
    assert set(result["missing"]) == {r["id"] for r in cohort["source"]["events"]}


def test_missing_capture_cannot_pass_vacuously():
    # Arrange
    data = {}
    # Act
    result = checks.check_case(data, {}, {})
    # Assert
    assert len(result) == 45
    assert all(r["status"] == "unknown" for r in result)


def test_adapter_recomputes_inspection_evidence_instead_of_trusting_summary(tmp_path, monkeypatch):
    # Arrange
    from deployment_evidence import check_package, read_package

    package = tmp_path / "inspection"
    package.mkdir()
    (tmp_path / "deployment.json").write_text(json.dumps({"id": "paired"}))
    (tmp_path / "architecture.json").write_text(json.dumps({"id": "architecture"}))
    (package / "report.json").write_text(
        json.dumps(dict(kind="two_cluster_inspection", outcome="pass", inspection={"raw": "case"}))
    )
    calls = []

    def evaluator(data, deployment, manifest):
        calls.append((data, deployment, manifest))
        return [{"check": "C06.example", "status": "fail"}]

    monkeypatch.setattr(checks, "check_case", evaluator)
    # Act
    loaded, _ = read_package(package)
    result, _ = check_package(loaded, loaded["manifest"])
    # Assert
    assert result[0]["status"] == "fail"
    assert calls == [({"raw": "case"}, {"id": "paired"}, {"id": "architecture"})]


@pytest.fixture
def live_evidence():
    body = event("0000000000000001", 1, 65000, datetime(2026, 1, 1, tzinfo=UTC), True)
    normalized = copy.deepcopy(body)
    after = dict(
        command_id=None,
        command=None,
        digest=checks.body_digest(body),
        payload=json.dumps(normalized),
        disposition="passed",
    )
    payload = {
        "sosa:hasSimpleResult": json.dumps(body),
        "sosa:resultTime": body["inspected_at"],
        "eirvah:unit": "json",
        "eirvah:quality": "good",
        "eirvah:correlationId": "seed-correlation",
    }
    receipt = dict(
        serial=1,
        verified=True,
        receipt=dict(
            event_digest=checks.inspection_digest(checks.BottleInspection.model_validate(body)),
            inspection_id=body["inspection_id"],
            signature="[redacted]",
        ),
    )
    row = dict(
        name="passed",
        event=body,
        payload=payload,
        before=None,
        after=after,
        receipt_start=0,
        receipt_end=1,
        digest=receipt["receipt"]["event_digest"],
    )
    return row, dict(receipts=[receipt], barriers=[], logs=[])


def test_live_passed_inspection_requires_verified_ownership_without_command(live_evidence):
    # Arrange
    row, data = live_evidence
    # Act
    result = checks.live_case(row, data)
    # Assert
    assert result is True


@pytest.mark.parametrize(
    "defect",
    ["unverified", "changed_payload", "command_created", "wrong_digest", "missing_receipt"],
)
def test_live_ownership_checker_detects_changed_meaning_or_missing_receipt(live_evidence, defect):
    # Arrange
    row, data = live_evidence
    if defect == "unverified":
        data["receipts"][0]["verified"] = False
    elif defect == "changed_payload":
        row["payload"]["sosa:hasSimpleResult"] = "{}"
    elif defect == "command_created":
        row["after"]["command_id"] = "unwanted-command"
    elif defect == "wrong_digest":
        row["after"]["digest"] = "changed"
    else:
        data["receipts"] = []
    # Act
    result = checks.live_case(row, data)
    # Assert
    assert result is False


def test_unchanged_inbox_is_insufficient_without_a_closed_conflict_barrier(live_evidence):
    # Arrange
    row, data = live_evidence
    row["name"] = "conflict_result"
    row["before"] = copy.deepcopy(row["after"])
    row["event"]["passed"] = False
    row["payload"]["sosa:hasSimpleResult"] = json.dumps(row["event"])
    row["digest"] = checks.inspection_digest(checks.BottleInspection.model_validate(row["event"]))
    # Act
    try:
        result = checks.live_case(row, data)
    except StopIteration:
        result = False
    # Assert
    assert result is False


def test_inspection_effect_coverage_does_not_require_one_physical_clock(cohort):
    for role in ("source", "consumer", "writer"):
        cohort[role]["clock"]["domain"] = "host-" + role

    result = checks.assess_coverage(cohort)

    assert result["status"] == "pass"

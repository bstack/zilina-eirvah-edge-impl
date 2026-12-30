"""Local software validation; never invokes Azure or a real cluster."""

from __future__ import annotations

import copy
import importlib.util
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from azure_calibration import RULES, conclusion, make_plan, next_case, remaining_seconds
from azure_campaign import file_hash, read, run_campaign

_fixture_spec = importlib.util.spec_from_file_location(
    "calibration_campaign_fixtures", Path(__file__).with_name("test_azure_campaign.py")
)
_fixture_module = importlib.util.module_from_spec(_fixture_spec)
_fixture_spec.loader.exec_module(_fixture_module)
campaign_setup = _fixture_module.setup


@pytest.fixture
def setup(campaign_setup):
    profile, config, root = campaign_setup
    config.update(
        purpose="targeted_calibration",
        scope="local_calibration",
        max_session_s=10800,
        calibration=copy.deepcopy(RULES),
        local_rate_scale=0.0001,
        adapter_options={"e0_bundle": "synthetic-only-never-a-cloud-bundle"},
    )
    entry = root / "adapter.py"
    code = entry.read_text()
    marker = '(a.output / "evidence.json").write_text(json.dumps(e))'
    injection = """
if a.action == "capture" and r["case"]["family"] == "fixed" and r["case"]["variant"] == "one" and r["case"]["calibration_rate"] >= 1000:
    for row in e["requests"]:
        if row["flow"] == "command":
            row["completed_s"] = row["submitted_s"] + 2
"""
    entry.write_text(code.replace(marker, injection + marker))
    config["adapter"]["entrypoint"]["sha256"] = file_hash(entry)
    return profile, config, root


def append_outcome(results, profile, config, accepted):
    case = next_case(results, profile, config, True)
    results.append(
        {
            "calibration_case": case,
            "validity": "valid",
            "metrics": {},
            "acceptance": "pass" if accepted else "fail",
        }
    )
    return case


def test_adaptive_bracket_high_and_two_common_e2_cases_are_bounded(setup):
    profile, config, _ = setup
    results = []

    cases = [
        append_outcome(results, profile, config, value)
        for value in (True, False, True, True, True, True)
    ]
    review = conclusion(results)

    assert [c["calibration_rate"] for c in cases] == [500, 1000, 750, 1500, 5, 5]
    assert [c["variant"] for c in cases] == [
        "one",
        "one",
        "one",
        "three",
        "canonical",
        "source_specific",
    ]
    assert next_case(results, profile, config, True) is None
    assert review["candidate_common_e1_rates"] == [200, 575, 1000, 1500]
    assert review["candidate_common_e2_rate"] == 5
    assert review["profile_frozen"] is False


@pytest.mark.parametrize("outcomes,kind", [([True, True, True], "right"), ([False, False], "left")])
def test_unbracketed_capacity_is_censored_without_a_three_replica_claim(setup, outcomes, kind):
    profile, config, _ = setup
    results = []
    for value in outcomes:
        append_outcome(results, profile, config, value)

    following = next_case(results, profile, config, True)
    review = conclusion(results)

    assert following["family"] == "e2"
    assert review["censoring"] == kind
    assert review["candidate_common_e1_rates"] is None
    assert review["status"] == "review_required"


def test_high_rate_outside_reviewed_envelope_is_not_clipped_to_a_favourable_rate(setup):
    profile, config, _ = setup
    results = []
    for value in (True, True, False):
        append_outcome(results, profile, config, value)

    following = next_case(results, profile, config, True)

    assert following["family"] == "e2"
    assert conclusion(results)["fixed_one_upper_miss_rate"] == 1500
    assert conclusion(results)["candidate_common_e1_rates"] is None


@pytest.mark.parametrize("damage", ["invalid", "safety"])
def test_invalid_or_unsafe_capture_never_drives_the_next_rate(setup, damage):
    profile, config, _ = setup
    results = []
    append_outcome(results, profile, config, True)
    if damage == "invalid":
        results[0]["validity"] = "invalid"
    else:
        results[0]["metrics"]["safety_stop"] = True

    with pytest.raises(ValueError, match="Invalid/safety"):
        next_case(results, profile, config, True)


def test_real_local_subprocesses_reset_capture_assess_park_and_export_six_cases(setup, tmp_path):
    profile, config, root = setup
    original_profile = copy.deepcopy(profile)

    report = run_campaign(
        profile,
        config,
        tmp_path / "run",
        tmp_path / "export",
        local=True,
        calibration=True,
        root=root,
    )

    assert report["status"] == "completed_with_budget_misses", report
    assert report["formal_results"] is False
    assert report["scope"] == "local_calibration"
    assert len(report["cases"]) == 6
    assert report["parked"] is True
    assert report["cleanup_confirmed"] is True
    assert report["coverage"]["full_campaign"] is False
    assert report["effects"]["reason"] == "calibration_only"
    assert report["calibration"]["candidate_common_e1_rates"] == [200, 575, 1000, 1500]
    assert any(r["acceptance"] == "fail" and r["validity"] == "valid" for r in report["cases"])
    for request in (tmp_path / "run").glob("*/capture/request.json"):
        raw = read(request)
        assert raw["scope"] == "local_validation"
        assert raw["calibration_only"] and raw["rehearsal_only"]
    assert profile == original_profile
    assert read(tmp_path / "export/export-manifest.json")["status"] == "verified_copy"
    assert not list((tmp_path / "locks").glob("*.lock"))


@pytest.mark.parametrize(
    "mode,status,expected_cases",
    [
        ("missing-id", "failed", 1),
        ("unclean", "cleanup_unconfirmed", 0),
        ("not-ready", "failed", 0),
    ],
)
def test_failed_capture_or_preflight_stops_and_exports_partial_evidence(
    setup, tmp_path, mode, status, expected_cases
):
    profile, config, root = setup
    (root / "mode.txt").write_text(mode)
    config["adapter"]["inputs"][0]["sha256"] = file_hash(root / "mode.txt")

    report = run_campaign(
        profile,
        config,
        tmp_path / "run",
        tmp_path / "export",
        local=True,
        calibration=True,
        root=root,
    )

    assert report["status"] == status, report
    assert len(report["cases"]) == expected_cases
    assert not report["formal_results"]
    assert (tmp_path / "export/report.json").is_file()
    assert bool(list((tmp_path / "locks").glob("*.lock"))) is (mode == "unclean")


def test_collection_cutoff_preserves_cleanup_and_does_not_shorten_a_case(
    setup, tmp_path, monkeypatch
):
    import azure_campaign

    profile, config, root = setup
    elapsed = [0.0]
    original = azure_campaign.execute_adapter

    def invoke(adapter, action, request, directory, timeout, checkout):
        result = original(adapter, action, request, directory, timeout, checkout)
        if action == "preflight":
            elapsed[0] = 10600
        return result

    monkeypatch.setattr(azure_campaign.time, "monotonic", lambda: elapsed[0])
    monkeypatch.setattr(azure_campaign, "execute_adapter", invoke)

    report = run_campaign(
        profile,
        config,
        tmp_path / "run",
        tmp_path / "export",
        local=True,
        calibration=True,
        root=root,
    )

    assert report["status"] == "calibration_incomplete", report
    assert report["cases"] == []
    assert not list((tmp_path / "run").glob("cal-*/reset"))
    assert (tmp_path / "export/report.json").is_file()
    assert profile["run_design"]["measurement_s"] == 300


@pytest.mark.parametrize("damage", ["expired", "no-zone", "short-cleanup", "too-long"])
def test_absolute_session_deadlines_are_checked_before_execution(damage):
    now = datetime.now(UTC)
    start, cutoff, end = now, now + timedelta(hours=3), now + timedelta(hours=4)
    if damage == "expired":
        start, cutoff, end = [at - timedelta(hours=4) for at in (start, cutoff, end)]
    elif damage == "no-zone":
        start = start.replace(tzinfo=None)
    elif damage == "short-cleanup":
        end = cutoff + timedelta(minutes=30)
    else:
        end += timedelta(hours=1)
    config = {
        "max_session_s": 10800,
        "calibration_session": dict(
            zip(
                ("started_at_utc", "collection_deadline_utc", "session_deadline_utc"),
                (at.isoformat() for at in (start, cutoff, end)),
                strict=True,
            )
        ),
    }

    with pytest.raises(ValueError):
        remaining_seconds(config)


def test_unchanged_formal_runner_refuses_calibration_configuration(setup):
    from azure_campaign import make_plan as formal_plan

    profile, config, _ = setup
    profile["status"] = "frozen"
    profile["run_design"]["steady_rates"] = [1, 2, 3, 4]

    with pytest.raises(ValueError, match="cannot run or pool"):
        formal_plan(profile, config, True)


@pytest.mark.parametrize("command", ["plan", "run"])
def test_checked_in_configuration_is_offline_without_execute(monkeypatch, capsys, command):
    import azure_calibration

    monkeypatch.setattr(
        azure_calibration, "run_campaign", lambda *a, **k: pytest.fail("must remain offline")
    )

    code = azure_calibration.main([command])
    result = json.loads(capsys.readouterr().out)

    assert code == 0
    assert result["formal_results"] is False
    assert result["maximum_captures"] == 6
    assert result["hpa_runs"] == 0
    assert result["first_case"]["calibration_rate"] == 500
    assert any("E0" in item for item in result["execution_blockers"])
    if command == "run":
        assert result["execution"] == "NOT EXECUTED"


def test_pending_registration_remains_ineligible_for_formal_execution():
    from azure_calibration import DEFAULT_CONFIG, load_configuration
    from azure_campaign import validate_adapter

    _, config = load_configuration(DEFAULT_CONFIG)
    assert len(config["mandatory_e0_cases"]) == 204

    with pytest.raises(ValueError, match="qualification does not match"):
        validate_adapter(config, False)


@pytest.mark.parametrize(
    "key,value", [("maximum_captures", 7), ("maximum_rate", 2000), ("e2_nominal_rate", 10)]
)
def test_calibration_rules_cannot_be_expanded_by_configuration(setup, key, value):
    profile, config, _ = setup
    config["calibration"][key] = value

    with pytest.raises(ValueError, match="selection rules"):
        make_plan(profile, config, True)


def test_azure_calibration_cannot_use_reduced_local_windows_or_loads():
    from azure_calibration import DEFAULT_CONFIG, load_configuration

    profile, config = load_configuration(DEFAULT_CONFIG)
    config["local_rate_scale"] = 0.0001

    with pytest.raises(ValueError, match="Reduced local"):
        make_plan(profile, config)


def test_private_overrides_cannot_change_reviewed_rates(tmp_path):
    from azure_calibration import DEFAULT_CONFIG, load_configuration

    private = tmp_path / "private.json"
    private.write_text(json.dumps({"calibration": {"initial_rate": 5000}}))

    with pytest.raises(ValueError, match="Private overrides"):
        load_configuration(DEFAULT_CONFIG, private)


def test_calibration_marker_is_rejected_by_formal_raw_evidence_pooling(campaign_setup, tmp_path):
    from azure_campaign import combine_runs, digest, request_for, write
    from azure_campaign import make_plan as formal_plan

    profile, config, _ = campaign_setup
    directory = tmp_path / "saved"
    directory.mkdir()
    plan = formal_plan(profile, config, True)
    request = request_for(plan, plan["cases"][0], profile, config, "test")
    request["calibration_only"] = True
    request["request_sha256"] = digest({k: v for k, v in request.items() if k != "request_sha256"})
    capture = directory / "case/capture"
    capture.mkdir(parents=True)
    write(directory / "profile.json", profile)
    write(directory / "configuration.json", config)
    write(capture / "request.json", request)

    with pytest.raises(ValueError, match="Duplicate, foreign or mismatched"):
        combine_runs([directory], profile, config)

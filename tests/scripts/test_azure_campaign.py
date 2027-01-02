from __future__ import annotations

import copy
import inspect
import json
from pathlib import Path

import pytest
from azure_campaign import (
    BINDINGS,
    DEFAULT_PROFILE,
    CleanupUnconfirmed,
    administrative_schedule,
    combine_runs,
    digest,
    execute_adapter,
    file_hash,
    main,
    make_plan,
    pinned_file,
    read,
    request_for,
    run_campaign,
    write,
)
from azure_campaign_analysis import analyse
from azure_campaign_checks import assess, validate_budgets


def synthetic(request):
    """Invented records for software validation only; never a plant/cloud adapter."""
    duration = request["measurement_s"]
    rows = []
    for flow, count in request["expected_counts"].items():
        if flow == "command":
            schedule = [i / request["command_rate_per_s"] for i in range(count)]
        else:
            import math

            schedule, offset = [], 0.0
            for segment in request["case"]["segments"]:
                schedule.extend(
                    offset + i / segment["rate"]
                    for i in range(math.ceil(segment["seconds"] * segment["rate"]))
                )
                offset += segment["seconds"]
        for index, scheduled in enumerate(schedule):
            rows.append(
                {
                    "id": f"{flow}-{index}",
                    "flow": flow,
                    "scheduled_s": scheduled,
                    "submitted_s": scheduled,
                    "completed_s": scheduled + 0.1,
                    "status": "completed",
                    "native_effect_count": int(flow == "command"),
                    "native_readback_s": 0.2,
                    "expected_native_value": 22.0,
                    "observed_native_value": 22.0,
                    "processing_started_s": scheduled + 0.01,
                    "processing_completed_s": scheduled + 0.02,
                }
            )
    pod = {"cpu_cores": 0.1, "memory_bytes": 100, "requested_vcpu": 1, "benchmark_worker": True}
    resources = [
        {
            "target": target,
            "t_s": timestamp,
            "expected_pod_uids": ["pod-a"],
            "pods": {"pod-a": dict(pod)},
            "allocated_vcpu": 1,
        }
        for target in request["resource_targets"]
        for timestamp in range(0, int(duration) + 1, 5)
    ]
    return {
        "schema_version": "1.0",
        "scope": request["scope"],
        "case_id": request["case"]["id"],
        "request_sha256": request["request_sha256"],
        "cleanup_confirmed": True,
        "window": {
            "warmup_s": request["warmup_s"],
            "measurement_s": duration,
            "drain_s": request["drain_s"],
            "clock": "driver_monotonic",
        },
        "requests": rows,
        "native_journal": [
            {"effect_id": r["id"], "command_id": r["id"], "authorized": True}
            for r in rows
            if r["flow"] == "command"
        ],
        "safety": {"journal_reconciled": True, "invalid_writes": 0, "duplicate_effects": 0},
        "resources": resources,
        "backlog": [{"t_s": t, "unfinished": 0} for t in range(0, int(duration) + 1, 5)],
        "semantics": [
            {
                "protocol": protocol,
                **{
                    key + suffix: value
                    for key, value in (
                        ("identity", "warmer"),
                        ("unit", "Cel"),
                        ("type", "double"),
                        ("behaviour", "22.0"),
                    )
                    for suffix in ("_expected", "_observed")
                },
            }
            for protocol in ("opcua", "modbus", "s7")
        ],
        "consumer_before": {"controller.py": "a" * 64},
        "consumer_after": {"controller.py": "a" * 64},
        "thermal": [
            {
                "command_id": "command-0",
                "setpoint_c": 22.0,
                "updates": [
                    {"source_update_id": str(i), "elapsed_s": i, "temperature_c": 22.0}
                    for i in (1, 2, 3)
                ],
            }
        ],
        "hpa": {
            direction: [
                {
                    "desired_replicas": replicas,
                    "ready_replicas": replicas,
                    "trigger_s": 0,
                    "ready_s": 10,
                }
            ]
            for direction, replicas in (("up", 3), ("down", 1))
        },
    }


@pytest.fixture
def setup(tmp_path):
    profile = read(DEFAULT_PROFILE)
    profile["run_design"].update(
        steady_rates=[0.01, 0.02, 0.03, 0.04],
        paired_blocks_proposed=2,
        measurement_s=300,
        warmup_s=0.1,
        drain_s=0.1,
        protected_manual_command_rate_per_s=0.01,
    )
    root = tmp_path / "checkout"
    root.mkdir()
    entry = root / "adapter.py"
    entry.write_text(
        "import argparse, json, hashlib\nfrom pathlib import Path\n"
        + inspect.getsource(synthetic)
        + """
p = argparse.ArgumentParser()
p.add_argument("--action")
p.add_argument("--request", type=Path)
p.add_argument("--output", type=Path)
a = p.parse_args()
r = json.loads(a.request.read_text())
mode = Path(__file__).with_name("mode.txt").read_text()
e = {"request_sha256": r["request_sha256"], "cleanup_confirmed": True}
if a.action == "preflight":
    proof = {"case_id": "synthetic-only", "observed": "pass", "request_sha256": r["request_sha256"]}
    raw = json.dumps(proof).encode()
    (a.output / "proof.json").write_bytes(raw)
    e.update(ready=mode != "not-ready", bindings=r["bindings"], e0_cases=[{
        "id": "synthetic-only", "expected": "pass", "observed": "pass",
        "evidence_sha256": hashlib.sha256(raw).hexdigest(), "evidence_path": "proof.json"}])
elif a.action == "reset":
    e.update(reset="pass", history_preserved=True)
elif a.action == "park":
    e.update(parked=True, history_preserved=True)
elif a.action == "capture":
    e = synthetic(r)
    if mode == "missing-id":
        e["requests"].pop()
    elif mode == "unclean":
        e["cleanup_confirmed"] = False
    elif mode == "budget-miss":
        for row in e["requests"]:
            row["completed_s"] = row["submitted_s"] + 2
(a.output / "evidence.json").write_text(json.dumps(e))
""",
        encoding="utf-8",
    )
    mode = root / "mode.txt"
    mode.write_text("ok")
    config = {
        "schema_version": "1.0",
        "scenario": "D3",
        "scope": "local_validation",
        "bindings": copy.deepcopy(BINDINGS),
        "seed": 31,
        "max_session_s": 21600,
        "lock_directory": str(tmp_path / "locks"),
        "analysis": {"approved_before_collection": False, "method": None},
        "mandatory_e0_cases": {"synthetic-only": "pass"},
        "adapter": {
            "scope": "local_validation",
            "entrypoint": {"path": "adapter.py", "sha256": file_hash(entry)},
            "inputs": [{"path": "mode.txt", "sha256": file_hash(mode)}],
            "control_timeout_s": 5,
            "cancellation_grace_s": 2,
        },
    }
    return profile, config, root


def sample(setup, family="fixed"):
    profile, config, _ = setup
    plan = make_plan(profile, config, True)
    case = next(c for c in plan["cases"] if c["family"] == family)
    request = request_for(plan, case, profile, config, "synthetic-run")
    return profile, request, synthetic(request)


def test_plan_refuses_draft_and_uncalibrated_formal_profile():
    profile = read(DEFAULT_PROFILE)
    config = read(Path("config/experiments/azure-campaign-d3.example.json"))
    plan = make_plan(profile, config)
    assert plan["cases"] == []
    assert len(plan["execution_blockers"]) >= 4
    assert plan["provisions_resources"] is False


def test_plan_counterbalances_without_reversing_source_addition(setup):
    profile, config, _ = setup
    first = make_plan(profile, config, True)
    second = make_plan(profile, config, True)
    assert first == second
    assert len(first["cases"]) == 34
    for block in (1, 2):
        cases = [c for c in first["cases"] if c["block"] == block]
        assert len([c for c in cases if c["family"] == "fixed"]) == 8
        for variant in ("canonical", "source_specific"):
            assert [
                c["workload"] for c in cases if c["family"] == "e2" and c["variant"] == variant
            ] == ["before", "after"]
    one = next(c for c in first["cases"] if c["family"] == "isolation" and c["block"] == 1)
    two = next(c for c in first["cases"] if c["family"] == "isolation" and c["block"] == 2)
    assert one["variant"] != two["variant"]


@pytest.mark.parametrize(
    "key,value",
    [
        ("protected_command_p95_limit_s", float("nan")),
        ("id_accounting_fraction", 0.9),
        ("unexpected_invalid_writes_or_duplicate_effects", 1),
        ("p99_enabled_by_default", True),
        ("backlog_allowance", "eval(this)"),
    ],
)
def test_invalid_or_relaxed_budgets_are_refused(setup, key, value):
    profile, _, _ = setup
    profile["proposed_acceptance"][key] = value
    with pytest.raises(ValueError):
        validate_budgets(profile)


@pytest.mark.parametrize("family", ["fixed", "isolation", "waveform", "e2"])
def test_complete_synthetic_capture_passes_only_in_local_scope(setup, family):
    profile, request, evidence = sample(setup, family)
    report = assess(request, evidence, profile)
    assert report["validity"] == "valid", report
    assert report["acceptance"] == "pass", report
    assert report["scope"] == "local_validation"
    assert report["scientific_effect"] == "not_established_by_a_single_run"


def test_budget_miss_does_not_invalidate_a_well_measured_experiment(setup):
    profile, request, evidence = sample(setup)
    for row in evidence["requests"]:
        row["completed_s"] = row["submitted_s"] + 2
    report = assess(request, evidence, profile)
    assert report["validity"] == "valid"
    assert report["acceptance"] == "fail"
    assert report["checks"]["protected_command_p95"] == "fail"


@pytest.mark.parametrize(
    "damage",
    [
        "missing-id",
        "duplicate-id",
        "scope",
        "resource",
        "resource-gap",
        "profile",
        "clock",
        "journal",
        "backlog",
        "source-polls",
    ],
)
def test_incomplete_or_misbound_capture_never_passes(setup, damage):
    profile, request, evidence = sample(setup, "e2")
    if damage == "missing-id":
        evidence["requests"].pop()
    elif damage == "duplicate-id":
        evidence["requests"].append(evidence["requests"][0])
    elif damage == "scope":
        evidence["scope"] = "azure_formal"
    elif damage == "resource":
        evidence["resources"] = []
    elif damage == "resource-gap":
        evidence["resources"] = [r for r in evidence["resources"] if r["t_s"] not in range(5, 80)]
    elif damage == "profile":
        profile["proposed_acceptance"]["protected_command_p95_limit_s"] = 2
    elif damage == "clock":
        evidence["window"]["clock"] = "different-host-wall-clock"
    elif damage == "journal":
        evidence["native_journal"] = []
    elif damage == "backlog":
        evidence["backlog"] = evidence["backlog"][:-1]
    else:
        evidence["thermal"][0]["updates"][1]["source_update_id"] = "1"
    report = assess(request, evidence, profile)
    assert report["validity"] == "invalid", report
    assert report["acceptance"] != "pass"


def test_raw_duplicate_effect_stops_campaign_even_when_summary_claims_pass(setup):
    profile, request, evidence = sample(setup)
    row = next(r for r in evidence["requests"] if r["flow"] == "command")
    row["native_effect_count"] = 2
    evidence["native_journal"].append(
        {"effect_id": "second", "command_id": row["id"], "authorized": True}
    )
    evidence["status"] = "pass"
    report = assess(request, evidence, profile)
    assert report["acceptance"] == "fail"
    assert report["metrics"]["safety_stop"] is True


def test_canonical_consumer_change_and_nonmatching_native_value_fail(setup):
    profile, request, evidence = sample(setup, "e2")
    evidence["consumer_after"]["controller.py"] = "b" * 64
    next(r for r in evidence["requests"] if r["flow"] == "command")["observed_native_value"] = 26.0
    report = assess(request, evidence, profile)
    assert report["acceptance"] == "fail"
    assert report["checks"]["canonical_unchanged_consumers"] == "fail"
    assert report["checks"]["native_value:command-0"] == "fail"


def test_pinned_adapter_source_change_is_refused_before_execution(setup):
    _, config, root = setup
    (root / "adapter.py").write_text("raise RuntimeError('must never execute')")
    with pytest.raises(ValueError, match="changed"):
        pinned_file(config["adapter"]["entrypoint"], root)


def test_path_traversal_is_refused(setup):
    _, config, root = setup
    spec = {**config["adapter"]["entrypoint"], "path": "../adapter.py"}
    with pytest.raises(ValueError, match="relative"):
        pinned_file(spec, root)


def test_cli_run_without_execute_is_a_read_only_plan(setup, tmp_path, monkeypatch, capsys):
    profile, config, _ = setup
    p, c = tmp_path / "profile.json", tmp_path / "config.json"
    write(p, profile)
    write(c, config)
    monkeypatch.setattr(
        "azure_campaign.run_campaign", lambda *a, **k: pytest.fail("must not execute")
    )
    status = main(["run", "--profile", str(p), "--config", str(c), "--local-validation"])
    assert status == 0
    assert json.loads(capsys.readouterr().out)["provisions_resources"] is False


def test_run_exports_all_selected_raw_evidence_and_parks_without_cloud_calls(setup, tmp_path):
    profile, config, root = setup
    output, export = tmp_path / "run", tmp_path / "export"
    report = run_campaign(profile, config, output, export, local=True, blocks=[1], root=root)
    assert report["status"] == "completed", report
    assert report["parked"] is True
    assert report["formal_results"] is False
    assert len(report["cases"]) == 17
    assert report["coverage"]["full_campaign"] is False
    assert (export / "report.json").read_bytes() == (output / "report.json").read_bytes()
    assert read(export / "export-manifest.json")["status"] == "verified_copy"
    assert not list(Path(config["lock_directory"]).glob("*.lock"))


@pytest.mark.parametrize(
    "mode,status,parked,locked",
    [
        ("not-ready", "failed", False, False),
        ("missing-id", "failed", True, False),
        ("unclean", "cleanup_unconfirmed", False, True),
    ],
)
def test_failure_paths_preserve_reports_and_stop_before_next_case(
    setup, tmp_path, mode, status, parked, locked
):
    profile, config, root = setup
    (root / "mode.txt").write_text(mode)
    config["adapter"]["inputs"][0]["sha256"] = file_hash(root / "mode.txt")
    report = run_campaign(
        profile, config, tmp_path / "run", tmp_path / "export", local=True, blocks=[1], root=root
    )
    assert report["status"] == status, report
    assert report["parked"] is parked
    assert len(report["cases"]) <= 1
    assert bool(list(Path(config["lock_directory"]).glob("*.lock"))) is locked
    assert (tmp_path / "export" / "report.json").is_file()


def test_unresponsive_child_keeps_pid_and_refuses_cleanup_confirmation(
    setup, tmp_path, monkeypatch
):
    _, config, root = setup
    _, request, _ = sample(setup)

    class Process:
        pid = 123

        def wait(self, timeout):
            import subprocess

            raise subprocess.TimeoutExpired("synthetic", timeout)

    monkeypatch.setattr("azure_campaign.subprocess.Popen", lambda *a, **k: Process())
    with pytest.raises(CleanupUnconfirmed):
        execute_adapter(config["adapter"], "capture", request, tmp_path / "child", 0.01, root)
    assert read(tmp_path / "child" / "process.json")["cleanup_confirmed"] is False


def test_analysis_does_not_invent_effects_from_partial_or_unapproved_runs(setup):
    profile, config, _ = setup
    plan = make_plan(profile, config, True)
    result = analyse(plan["cases"], [], profile, config["analysis"])
    approved = {
        "approved_before_collection": True,
        "method": "paired_percentile_bootstrap",
        "confidence": 0.95,
        "resamples": 10000,
        "seed": 31,
    }
    partial = analyse(plan["cases"], [], profile, approved)
    assert result["status"] == "unknown"
    assert partial["status"] == "unknown"
    assert all(r["status"] == "unknown" for r in partial["effects"].values())


def approved_analysis():
    return {
        "approved_before_collection": True,
        "method": "paired_percentile_bootstrap",
        "confidence": 0.95,
        "resamples": 10000,
        "seed": 31,
    }


def test_formal_run_refuses_draft_before_any_deployment_preflight(setup, tmp_path, monkeypatch):
    profile, config, root = setup
    config["scope"] = "azure_formal"
    monkeypatch.setattr(
        "azure_campaign.formal_preflight", lambda *a: pytest.fail("must not access Azure")
    )

    with pytest.raises(ValueError, match="not been frozen"):
        run_campaign(profile, config, tmp_path / "run", tmp_path / "export", root=root)

    assert not (tmp_path / "run").exists()


def test_missing_completions_are_visible_and_fail_budget_without_fabricated_p95(setup):
    profile, request, evidence = sample(setup)
    for row in evidence["requests"]:
        row.update(completed_s=None, status="unresolved", native_effect_count=0)
    evidence["native_journal"] = []

    result = assess(request, evidence, profile)

    assert result["validity"] == "valid"
    assert result["acceptance"] == "fail"
    assert result["metrics"]["protected_command_p95_s"] is None
    assert result["metrics"]["command_completed"] == 0
    assert (
        result["metrics"]["command_unfinished_or_failed"] == request["expected_counts"]["command"]
    )


def test_arrival_schedule_cannot_be_replaced_by_a_burst_with_the_same_count(setup):
    profile, request, evidence = sample(setup)
    for row in evidence["requests"]:
        row["scheduled_s"] = 0

    result = assess(request, evidence, profile)

    assert result["validity"] == "invalid"
    assert "arrival schedule" in result["problems"][0]


def test_backlog_growth_and_trend_budgets_are_enforced(setup):
    profile, request, evidence = sample(setup)
    for row in evidence["backlog"]:
        row["unfinished"] = row["t_s"]

    result = assess(request, evidence, profile)

    assert result["validity"] == "valid"
    assert result["checks"]["backlog_growth"] == "fail"
    assert result["checks"]["backlog_trend"] == "fail"


def test_hpa_requires_ready_transition_evidence(setup):
    profile, config, _ = setup
    plan = make_plan(profile, config, True)
    case = next(c for c in plan["cases"] if c["family"] == "waveform" and c["variant"] == "hpa")
    request = request_for(plan, case, profile, config, "synthetic-run")
    evidence = synthetic(request)
    evidence["hpa"]["down"] = []

    result = assess(request, evidence, profile)

    assert result["acceptance"] == "unknown"
    assert result["validity"] == "invalid"


def test_analysis_reports_supported_effects_only_for_complete_valid_pairs(setup):
    profile, config, _ = setup
    plan = make_plan(profile, config, True)
    results = []
    for case in plan["cases"]:
        metrics = {
            "protected_command_p95_s": 0.5,
            "command_processing_p95_s": 1,
            "replica_vcpu_seconds": 900,
            "consumer_changes": 0,
        }
        verdict = "pass"
        if case["family"] == "fixed":
            capacity = 0.02 if case["variant"] == "one" else 0.03
            verdict = "pass" if case["rate"] <= capacity else "fail"
        if case["variant"] == "separate":
            metrics["command_processing_p95_s"] = 0.7
        if case["variant"] == "hpa":
            metrics.update(replica_vcpu_seconds=600, protected_command_p95_s=0.52)
        if case["variant"] == "source_specific" and case["workload"] == "after":
            metrics["consumer_changes"] = 1
        results.append(
            {
                "case_id": case["id"],
                "validity": "valid",
                "acceptance": verdict,
                "metrics": metrics,
                "checks": {"semantic:opcua:identity": "pass"},
            }
        )

    result = analyse(plan["cases"], results, profile, approved_analysis())

    assert result["status"] == "evaluated"
    assert result["effects"]["fixed_three_vs_one_capacity"]["status"] == "supported"
    assert result["effects"]["isolation"]["status"] == "supported"
    assert result["effects"]["hpa_compute_saving"]["status"] == "supported"
    assert result["effects"]["hpa_latency_penalty"]["status"] == "within_budget"
    assert result["effects"]["e2_consumer_stability"]["status"] == "supported"


def test_highest_passing_rate_is_censored_instead_of_an_invented_capacity(setup):
    profile, config, _ = setup
    plan = make_plan(profile, config, True)
    results = [
        {"case_id": c["id"], "validity": "valid", "acceptance": "pass", "metrics": {}}
        for c in plan["cases"]
    ]

    result = analyse(plan["cases"], results, profile, approved_analysis())

    capacity = result["effects"]["fixed_three_vs_one_capacity"]
    assert capacity["status"] == "unknown"
    assert "unbracketed" in capacity["reason"]


def test_offline_pooling_recomputes_raw_evidence_instead_of_trusting_saved_pass(setup, tmp_path):
    profile, config, _ = setup
    _, request, evidence = sample(setup)
    run = tmp_path / "saved"
    capture = run / request["case"]["id"] / "capture"
    capture.mkdir(parents=True)
    for row in evidence["requests"]:
        row["completed_s"] = row["submitted_s"] + 2
    write(run / "profile.json", profile)
    write(run / "configuration.json", config)
    write(capture / "request.json", request)
    write(capture / "evidence.json", evidence)
    write(capture.parent / "assessment.json", {"acceptance": "pass"})

    result = combine_runs([run], profile, config)

    assert result["cases"][0]["acceptance"] == "fail"
    assert result["coverage"]["complete"] is False
    assert result["acceptance"] == "unknown"


def test_duplicate_pooled_case_is_refused(setup, tmp_path):
    profile, config, _ = setup
    _, request, evidence = sample(setup)
    run = tmp_path / "saved"
    capture = run / request["case"]["id"] / "capture"
    capture.mkdir(parents=True)
    write(run / "profile.json", profile)
    write(run / "configuration.json", config)
    write(capture / "request.json", request)
    write(capture / "evidence.json", evidence)

    with pytest.raises(ValueError, match="Duplicate"):
        combine_runs([run, run], profile, config)


def test_session_too_small_is_refused_before_any_process_starts(setup, tmp_path, monkeypatch):
    profile, config, root = setup
    config["max_session_s"] = 1
    monkeypatch.setattr(
        "azure_campaign.execute_adapter", lambda *a: pytest.fail("must not execute")
    )

    with pytest.raises(ValueError, match="bounded session"):
        run_campaign(
            profile,
            config,
            tmp_path / "run",
            tmp_path / "export",
            local=True,
            blocks=[1],
            root=root,
        )

    assert not (tmp_path / "run").exists()


def test_child_exit_is_not_reported_as_confirmed_remote_cleanup(setup, tmp_path):
    _, config, root = setup
    _, request, _ = sample(setup)
    (root / "mode.txt").write_text("unclean")
    config["adapter"]["inputs"][0]["sha256"] = file_hash(root / "mode.txt")
    output = tmp_path / "child"

    with pytest.raises(CleanupUnconfirmed):
        execute_adapter(config["adapter"], "capture", request, output, 5, root)

    record = read(output / "process.json")
    assert record["process_exited"] is True
    assert record["cleanup_confirmed"] is False


def test_pooling_retains_unconfirmed_session_context_instead_of_promoting_it(setup, tmp_path):
    profile, config, _ = setup
    _, request, evidence = sample(setup)
    run = tmp_path / "saved"
    capture = run / request["case"]["id"] / "capture"
    capture.mkdir(parents=True)
    write(run / "profile.json", profile)
    write(run / "configuration.json", config)
    write(
        run / "report.json",
        {
            "run_id": request["run_id"],
            "scope": config["scope"],
            "status": "cleanup_unconfirmed",
            "cleanup_confirmed": False,
            "parked": False,
        },
    )
    write(capture / "request.json", request)
    write(capture / "evidence.json", evidence)

    result = combine_runs([run], profile, config)

    assert result["cases"][0]["validity"] == "invalid"
    assert "Session completion" in result["cases"][0]["problems"][0]
    assert result["acceptance"] == "unknown"


@pytest.mark.parametrize("baseline", [0, 3])
def test_restart_history_before_measurement_is_not_a_capture_restart(setup, baseline):
    profile, config, _checkout = setup
    plan = make_plan(profile, config, True)
    request = request_for(plan, plan["cases"][0], profile, config, "restart-history")
    evidence = synthetic(request)
    evidence["restart_baselines"] = {t: {"pod-a": baseline} for t in request["resource_targets"]}
    for sample in evidence["resources"]:
        sample["pods"]["pod-a"]["restart_count"] = baseline

    result = assess(request, evidence, profile)

    assert result["validity"] == "valid"
    assert result["acceptance"] == "pass"


@pytest.mark.parametrize("damage", ["increment", "regression", "new-pod", "missing-baseline"])
def test_restart_during_measurement_or_unproven_history_invalidates_capture(setup, damage):
    profile, config, _checkout = setup
    plan = make_plan(profile, config, True)
    request = request_for(plan, plan["cases"][0], profile, config, "restart-failure")
    evidence = synthetic(request)
    evidence["restart_baselines"] = {t: {"pod-a": 3} for t in request["resource_targets"]}
    for sample in evidence["resources"]:
        sample["pods"]["pod-a"]["restart_count"] = 3
    sample = evidence["resources"][-1]
    if damage == "increment":
        sample["pods"]["pod-a"]["restart_count"] = 4
    elif damage == "regression":
        sample["pods"]["pod-a"]["restart_count"] = 2
    elif damage == "new-pod":
        sample["pods"]["pod-new"] = sample["pods"].pop("pod-a")
        sample["expected_pod_uids"] = ["pod-new"]
    else:
        evidence.pop("restart_baselines")

    result = assess(request, evidence, profile)

    assert result["validity"] == "invalid"
    assert result["acceptance"] == "unknown"
    assert any("restart" in problem for problem in result["problems"])


def test_previous_capture_is_released_before_starting_the_next_case(setup, tmp_path, monkeypatch):
    import weakref

    import azure_campaign

    # Arrange: track only the large capture response, not control receipts.
    profile, config, root = setup
    original = azure_campaign.execute_adapter
    previous = None
    captured = 0

    class Capture(dict):
        pass

    def tracked(adapter, action, request, output, timeout, *args, **kwargs):
        nonlocal previous, captured
        if action in {"reset", "capture"} and previous is not None:
            assert previous() is None, "previous raw capture retained across cases"
        value = original(adapter, action, request, output, timeout, *args, **kwargs)
        if action == "capture":
            value = Capture(value)
            previous = weakref.ref(value)
            captured += 1
        return value

    monkeypatch.setattr(azure_campaign, "execute_adapter", tracked)

    # Act.
    report = run_campaign(
        profile, config, tmp_path / "run", tmp_path / "export", local=True, blocks=[1], root=root
    )

    # Assert: use real local subprocess captures, export and independent assessment.
    assert report["status"] == "completed", report
    assert captured == 17
    assert previous() is None


def test_streamed_json_preserves_format_and_strict_values(tmp_path, monkeypatch):
    import azure_campaign

    # Arrange: large capture writes must not materialize the whole JSON string.
    value = {"unicode": "teplota \u00b0C", "records": [{"value": 0.6}, None, True]}
    expected = (json.dumps(value, indent=2, allow_nan=False) + "\n").encode("utf-8")
    path = tmp_path / "evidence.json"
    monkeypatch.setattr(
        azure_campaign.json,
        "dumps",
        lambda *a, **k: pytest.fail("whole-document encoding is not bounded"),
    )

    # Act.
    write(path, value)

    # Assert.
    assert path.read_bytes() == expected
    assert read(path) == value
    with pytest.raises(ValueError):
        write(tmp_path / "nonfinite.json", {"value": float("nan")})


def test_formal_e2_uses_its_calibrated_rate_without_changing_e1(setup):
    profile, config, *_ = setup
    profile["run_design"].update(steady_rates=[125, 375, 750, 1125], e2_nominal_rate=5)

    plan = make_plan(profile, config, local=True)
    requests = [request_for(plan, case, profile, config, "rate-check") for case in plan["cases"]]

    assert {r["case"]["rate"] for r in requests if r["case"]["family"] == "fixed"} == {
        125,
        375,
        750,
        1125,
    }
    e2 = [r for r in requests if r["case"]["family"] == "e2"]
    assert len(e2) == 8
    assert all(r["case"]["rate"] == 5 and r["expected_counts"]["data"] == 1500 for r in e2)
    assert {(r["case"]["variant"], r["case"]["workload"]) for r in e2} == {
        (variant, phase)
        for variant in ("canonical", "source_specific")
        for phase in ("before", "after")
    }


@pytest.mark.parametrize("rate", [0, -1, True, float("nan"), "5"])
def test_invalid_explicit_e2_rate_is_refused(setup, rate):
    profile, config, *_ = setup
    profile["run_design"]["e2_nominal_rate"] = rate

    with pytest.raises(ValueError, match="E2 nominal rate"):
        make_plan(profile, config, local=True)


def test_frozen_profile_without_explicit_e2_calibration_is_blocked(setup):
    profile, config, *_ = setup
    profile["status"] = "frozen"
    profile["run_design"].pop("e2_nominal_rate", None)

    plan = make_plan(profile, config, local=True)

    assert "A separately calibrated E2 nominal rate is required" in plan["execution_blockers"]


@pytest.mark.parametrize("timeout,accepted", [(120, False), (180, True)])
def test_successful_129_second_reset_still_obeys_its_own_deadline(
    setup, tmp_path, monkeypatch, timeout, accepted
):
    # Arrange: reproduce the saved successful reset without waiting 129 seconds.
    import azure_campaign as campaign

    _, config, root = setup
    _, request, _ = sample(setup)
    elapsed = [0.0]
    directory = tmp_path / "reset"

    class Process:
        pid = 123

        def wait(self, timeout):
            elapsed[0] += 129.3814815
            write(
                directory / "evidence.json",
                {
                    "request_sha256": request["request_sha256"],
                    "cleanup_confirmed": True,
                    "reset": "pass",
                    "history_preserved": True,
                },
            )
            return 0

    monkeypatch.setattr(campaign.time, "monotonic", lambda: elapsed[0])
    monkeypatch.setattr(campaign.subprocess, "Popen", lambda *a, **k: Process())

    # Act: a successful child must not waive its elapsed-time limit.
    if accepted:
        result = execute_adapter(config["adapter"], "reset", request, directory, timeout, root)
        assert result["reset"] == "pass"
    else:
        with pytest.raises(ValueError, match="time allowance"):
            execute_adapter(config["adapter"], "reset", request, directory, timeout, root)

    # Assert: success/cleanup evidence survives either verdict.
    process = read(directory / "process.json")
    assert process["returncode"] == 0
    assert process["cleanup_confirmed"] is True
    assert process["elapsed_s"] == pytest.approx(129.3814815)


def test_reset_administration_keeps_frozen_science_and_accounts_for_complete_blocks():
    # Arrange: change only the administrative policy and reset dispatch allowance.
    profile = read(Path("config/experiments/acceptance-criteria-azure-v4.d3.frozen.json"))
    config = read(Path("config/experiments/azure-campaign-d3.frozen.json"))
    original_profile = copy.deepcopy(profile)
    config["administration"] = {"reset_allowance_s": 180}
    config["adapter"]["reset_timeout_s"] = 180
    receipt = read(Path("config/experiments/d3-formal-freeze-v1.json"))

    # Act.
    plan = make_plan(profile, config)
    timing = administrative_schedule(profile, config, 17)

    # Assert: exact prospective order/scientific settings survive; all phases are reserved.
    assert profile == original_profile
    assert digest(plan["cases"]) == receipt["schedule_digest"]
    assert timing["control_timeout_s"] == 120
    assert timing["reset_timeout_s"] == 180
    assert timing["capture_timeout_s"] == 1020
    assert timing["parking_and_export_reserve_s"] == 240
    assert timing["required_s"] == 20760
    assert set(plan["block_required_seconds"].values()) == {20760}
    assert plan["estimated_workload_seconds"] == 102360


@pytest.mark.parametrize("bound", [0, -1, True, float("nan"), 120])
def test_reset_timeout_cannot_exceed_an_invalid_or_undeclared_bound(setup, bound):
    # Arrange.
    profile, config, _ = setup
    config["adapter"]["reset_timeout_s"] = 180
    config["administration"] = {"reset_allowance_s": bound}

    # Act / Assert: refuse before dispatching any subprocess.
    with pytest.raises(ValueError):
        administrative_schedule(profile, config, 17)


def test_reset_only_gets_larger_allowance_during_complete_local_block(setup, tmp_path, monkeypatch):
    # Arrange: real local subprocess adapter, with the observed reset time injected.
    import azure_campaign as campaign

    profile, config, root = setup
    original_profile = copy.deepcopy(profile)
    config["administration"] = {"reset_allowance_s": 180}
    config["adapter"]["reset_timeout_s"] = 180
    execute = campaign.execute_adapter
    elapsed, calls = [0.0], []
    monkeypatch.setattr(campaign.time, "monotonic", lambda: elapsed[0])

    def recorded(adapter, action, request, directory, timeout, root):
        result = execute(adapter, action, request, directory, timeout, root)
        calls.append((action, timeout))
        if action == "reset":
            elapsed[0] += 129.3814815
        return result

    monkeypatch.setattr(campaign, "execute_adapter", recorded)

    # Act.
    report = run_campaign(
        profile, config, tmp_path / "run", tmp_path / "export", local=True, blocks=[1], root=root
    )

    # Assert: larger reset never lengthens scientific capture or other control timeouts.
    assert report["status"] == "completed", report
    assert len(report["cases"]) == 17
    assert {t for a, t in calls if a == "reset"} == {180}
    assert {t for a, t in calls if a in {"preflight", "park"}} == {5}
    assert all(t == pytest.approx(305.2) for a, t in calls if a == "capture")
    assert report["parked"] is True
    assert read(tmp_path / "export" / "export-manifest.json")["status"] == "verified_copy"
    assert profile == original_profile


@pytest.mark.parametrize("slow_phase", ["before_start", "preflight", "capture"])
def test_admission_refuses_incomplete_work_and_preserves_completed_case(
    setup, tmp_path, monkeypatch, slow_phase
):
    # Arrange: use real local evidence, advancing only the scheduling clock.
    import azure_campaign as campaign

    profile, config, root = setup
    config["administration"] = {"reset_allowance_s": 180}
    config["adapter"]["reset_timeout_s"] = 180
    timing = administrative_schedule(profile, config, 17)
    config["max_session_s"] = timing["required_s"] - (1 if slow_phase == "before_start" else 0)
    elapsed, calls = [0.0], []
    execute = campaign.execute_adapter
    monkeypatch.setattr(campaign.time, "monotonic", lambda: elapsed[0])

    def recorded(adapter, action, request, directory, timeout, root):
        calls.append(action)
        result = execute(adapter, action, request, directory, timeout, root)
        if action == slow_phase:
            elapsed[0] = (
                121
                if action == "preflight"
                else config["max_session_s"]
                - timing["per_case_s"]
                - timing["parking_and_export_reserve_s"]
                + 1
            )
        return result

    monkeypatch.setattr(campaign, "execute_adapter", recorded)

    # Act.
    if slow_phase == "before_start":
        with pytest.raises(ValueError, match="bounded session"):
            run_campaign(
                profile,
                config,
                tmp_path / "run",
                tmp_path / "export",
                local=True,
                blocks=[1],
                root=root,
            )
        # Assert: no subprocess or mutation when initial reservations cannot fit.
        assert calls == []
        assert not (tmp_path / "run").exists()
        return
    report = run_campaign(
        profile, config, tmp_path / "run", tmp_path / "export", local=True, blocks=[1], root=root
    )

    # Assert: incomplete next work is never reset; successful earlier evidence is retained.
    assert report["status"] == "failed", report
    expected_cases = int(slow_phase == "capture")
    assert len(report["cases"]) == expected_cases
    assert calls.count("reset") == expected_cases
    assert report["parked"] is bool(expected_cases)
    assert read(tmp_path / "export" / "export-manifest.json")["status"] == "verified_copy"
    if expected_cases:
        assert report["cases"][0]["validity"] == "valid"


def test_required_worker_completion_evidence_cannot_be_omitted(setup):
    profile, request, evidence = sample(setup)
    request["adapter_options"]["worker_completion_tracking"] = True
    request["request_sha256"] = digest({k: v for k, v in request.items() if k != "request_sha256"})
    evidence["request_sha256"] = request["request_sha256"]

    report = assess(request, evidence, profile)

    assert report["validity"] == "invalid"
    assert report["acceptance"] == "unknown"
    assert any("Required worker processing evidence" in p for p in report["problems"])


def test_late_worker_recovery_does_not_rewrite_the_original_response_target(setup, tmp_path):
    from types import SimpleNamespace

    from e1_completion import ProcessingTracker, WorkerTelemetry

    profile, request, evidence = sample(setup)
    request["adapter_options"]["worker_completion_tracking"] = True
    request["request_sha256"] = digest({k: v for k, v in request.items() if k != "request_sha256"})
    evidence["request_sha256"] = request["request_sha256"]
    tracker = ProcessingTracker(request["request_sha256"], tmp_path / "processing.jsonl")
    telemetry = WorkerTelemetry(request["request_sha256"], "worker-1")
    sequence = 0
    for row in evidence["requests"]:
        row["processing_expected"] = False
        if row["flow"] == "data":
            row.update(status="unresolved", completed_s=None)
            tracker.register(row, "measurement", 0.0)
            sequence += 1
            tracker.record(
                SimpleNamespace(
                    data=json.dumps({"correlation_id": row["id"], "status": "ok"}).encode(),
                    headers={
                        "X-Eirvah-Worker": "worker-1",
                        "X-Eirvah-Worker-Epoch": telemetry.epoch,
                        "X-Eirvah-Completion-Sequence": str(sequence),
                    },
                ),
                observed_at=min(row["submitted_s"] + 25.0, request["measurement_s"]),
            )
    telemetry.completed = telemetry.reply_published = sequence
    state = telemetry.snapshot(
        {"shared": SimpleNamespace(qsize=lambda: 0)},
        [
            SimpleNamespace(subject="e1." + flow, pending_msgs=0, pending_bytes=0)
            for flow in ("data", "command", "event")
        ],
    )
    evidence["worker_processing"] = tracker.evidence(
        {"expected_workers": ["worker-1"], "workers": [state], "errors": []}
    )

    report = assess(request, evidence, profile)

    assert report["validity"] == "valid"
    assert report["acceptance"] == "fail"
    assert report["checks"]["data_completion"] == "fail"
    assert report["checks"]["worker_queue_drained"] == "pass"
    assert report["metrics"]["data_completed"] == 0
    assert (
        report["metrics"]["worker_processing"]["measurement"]["processing_successful"] == sequence
    )
    tracker.close()

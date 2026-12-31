"""Plan/run bounded D3 campaigns on an existing deployment. Never provisions Azure resources."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import platform
import random
import subprocess
import sys
import time
import uuid
from pathlib import Path

from azure_campaign_checks import assess, number, validate_budgets
from d3_pilot_checks import export_bundle

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PROFILE = ROOT / "config/experiments/acceptance-criteria-azure-v3.draft.json"
BINDINGS = {
    z: {"context": "eirvah-d3-" + z, "namespace": "eirvah-d3-" + z} for z in ("edge", "cloud")
}


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def read(path):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("Duplicate JSON key")
            result[key] = value
        return result

    return json.loads(
        path.read_text(encoding="utf-8-sig"),
        object_pairs_hook=pairs,
        parse_constant=lambda _: (_ for _ in ()).throw(ValueError("Nonfinite JSON")),
    )


def write(path, data):
    # Stream encoder chunks: a million-row JSON string/list of chunks can exceed
    # the driver's memory budget even though the retained records fit comfortably.
    with path.open("w", encoding="utf-8", newline="\n", buffering=1024 * 1024) as handle:
        json.dump(data, handle, indent=2, allow_nan=False)
        handle.write("\n")


def file_hash(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def pinned_file(spec, root=ROOT):
    relative = Path(spec["path"])
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError("Adapter inputs must be repository-relative")
    path = root / relative
    if (
        any(p.is_symlink() for p in (path, *path.parents))
        or not path.is_file()
        or root.resolve() not in path.resolve().parents
    ):
        raise ValueError("Missing/unsafe pinned input")
    if file_hash(path) != spec["sha256"]:
        raise ValueError("Pinned adapter source changed")
    return path


def administrative_schedule(profile, config, case_count):
    """One administrative budget for planning, admission and action timeouts."""
    if type(case_count) is not int or case_count < 0:
        raise ValueError("Invalid administrative case count")
    baseline = number(profile["run_design"]["between_run_reset_allowance_s"], "reset baseline", 1)
    policy = config.get("administration", {})
    if not isinstance(policy, dict):
        raise ValueError("Invalid administrative policy")
    reset_bound = number(policy.get("reset_allowance_s", baseline), "reset allowance", 1)
    adapter = config.get("adapter") or {}
    control = number(adapter.get("control_timeout_s", baseline), "control timeout", 1)
    reset = number(adapter.get("reset_timeout_s", control), "reset timeout", 1)
    if control > baseline or reset > reset_bound:
        raise ValueError("Administrative timeout exceeds its declared allowance")
    window = sum(profile["run_design"][k] for k in ("warmup_s", "measurement_s", "drain_s"))
    capture = window + control
    per_case = reset + capture
    return {
        "case_count": case_count,
        "control_timeout_s": control,
        "reset_timeout_s": reset,
        "capture_timeout_s": capture,
        "per_case_s": per_case,
        "parking_and_export_reserve_s": 2 * control,
        "preflight_reserve_s": control,
        "required_s": case_count * per_case + 3 * control if case_count else 0,
    }


def make_plan(profile, config, local=False):
    validate_budgets(profile)
    if config.get("purpose") == "targeted_calibration":
        raise ValueError("Calibration configurations cannot run or pool as formal campaigns")
    if config["schema_version"] != "1.0" or config["scenario"] != "D3":
        raise ValueError("Only the D3 campaign contract is implemented")
    if config["bindings"] != BINDINGS:
        raise ValueError("Campaign bindings must match the protected D3 deployment")
    design = profile["run_design"]
    rates = design["steady_rates"]
    blockers = []
    if profile["status"] != "frozen":
        blockers.append("Acceptance profile has not been frozen")
    if not isinstance(rates, list) or len(rates) != 4:
        blockers.append("Four calibrated common absolute rates are required")
        rates = []
    elif any(number(r, "steady rate", 0.000001) <= 0 for r in rates) or rates != sorted(set(rates)):
        raise ValueError("Steady rates must be four increasing positive finite numbers")
    for key in (
        "warmup_s",
        "measurement_s",
        "drain_s",
        "paired_blocks_proposed",
        "protected_manual_command_rate_per_s",
    ):
        number(design[key], key, 0.000001)
    if design["hpa_min"] != 1 or design["hpa_max"] != 3:
        raise ValueError("The selected comparison fixes HPA replicas at one through three")
    blocks = design["paired_blocks_proposed"]
    if type(blocks) is not int or blocks < 2 or design["measurement_s"] < 300:
        raise ValueError("Paired campaigns need >=2 blocks and >=300s measurement windows")
    if design["drain_s"] > profile["proposed_acceptance"]["drain_limit_s"]:
        raise ValueError("Design exceeds the acceptance drain budget")
    if config["scope"] != ("local_validation" if local else "azure_formal"):
        blockers.append("Configuration scope does not match execution mode")
    if not config.get("mandatory_e0_cases"):
        blockers.append("Pin the complete mandatory E0 case/expected-verdict mapping")
    if (
        not local
        and config.get("e0_policy")
        and not config.get("adapter_options", {}).get("e0_bundle")
    ):
        blockers.append("Matching retained Azure E0 evidence bundle is required")
    if config.get("adapter") is None:
        blockers.append("No qualified Azure E1/E2 capture adapter has been registered")
    if (
        not config.get("analysis", {}).get("approved_before_collection", False)
        or config.get("analysis", {}).get("method") != "paired_percentile_bootstrap"
    ):
        blockers.append(
            "Run-level analysis method/final repetition count must be approved before collection"
        )
    analysis = config.get("analysis", {})
    if analysis.get("approved_before_collection") and (
        analysis.get("method") != "paired_percentile_bootstrap"
        or analysis.get("confidence") != 0.95
        or type(analysis.get("resamples")) is not int
        or analysis["resamples"] < 10000
        or type(analysis.get("seed")) is not int
    ):
        raise ValueError("Unsupported approved analysis contract")
    if type(config["seed"]) is not int:
        raise ValueError("A reproducible integer campaign seed is required")
    e2_rate = design.get("e2_nominal_rate")
    if e2_rate is not None:
        number(e2_rate, "E2 nominal rate", 0.000001)
    elif profile["status"] == "frozen":
        blockers.append("A separately calibrated E2 nominal rate is required")
    cases = []
    if rates:
        for block in range(1, blocks + 1):
            ordered_rates = list(rates)
            random.Random(config["seed"] + block).shuffle(ordered_rates)

            def order(values, reverse=not block % 2):
                return values if not reverse else tuple(reversed(values))

            cells = [
                ("fixed", v, r, "steady") for r in ordered_rates for v in order(("one", "three"))
            ]
            cells += [
                ("waveform", v, rates[-1], "low-high-low") for v in order(("one", "three", "hpa"))
            ]
            cells += [("isolation", v, rates[-2], "mixed") for v in order(("shared", "separate"))]
            # Source addition always follows the before condition, including reversed blocks.
            cells += [
                ("e2", v, e2_rate if e2_rate is not None else rates[1], phase)
                for v in order(("canonical", "source_specific"))
                for phase in ("before", "after")
            ]
            for index, (family, variant, rate, workload) in enumerate(cells, 1):
                identifier = f"b{block:02d}-{index:02d}-{family}-{variant}-{workload}"
                if family == "fixed":
                    identifier += "-" + str(rate).replace(".", "p")
                case = {
                    "id": identifier,
                    "block": block,
                    "family": family,
                    "variant": variant,
                    "rate": rate,
                    "workload": workload,
                    "seed": config["seed"] + block,
                }
                case["segments"] = (
                    [{"seconds": design["measurement_s"], "rate": rate}]
                    if family != "waveform"
                    else [
                        {"seconds": design["measurement_s"] / 3, "rate": r}
                        for r in (rates[0], rates[-1], rates[0])
                    ]
                )
                cases.append(case)
    timing = administrative_schedule(profile, config, len(cases))
    return {
        "schema_version": "1.0",
        "scenario": "D3",
        "scope": config["scope"],
        "runner_sources": {
            name: file_hash(ROOT / "scripts" / name)
            for name in (
                "azure_campaign.py",
                "azure_campaign_checks.py",
                "azure_campaign_analysis.py",
                "study_child.py",
            )
        },
        "profile_sha256": digest(profile),
        "config_sha256": digest(config),
        "cases": cases,
        "estimated_workload_seconds": timing["required_s"],
        "administrative_schedule": timing,
        "block_required_seconds": {
            str(block): administrative_schedule(
                profile, config, sum(c["block"] == block for c in cases)
            )["required_s"]
            for block in range(1, blocks + 1)
        },
        "execution_blockers": blockers,
        "provisions_resources": False,
        "budget_watchdog": False,
        "note": "Case adapters must supply raw evidence; local/pilot results are not formal campaign evidence.",
    }


def request_for(plan, case, profile, config, run_id):
    design = profile["run_design"]
    counts = {
        "data": sum(math.ceil(s["seconds"] * s["rate"]) for s in case["segments"]),
        "command": math.ceil(
            design["measurement_s"] * design["protected_manual_command_rate_per_s"]
        ),
    }
    request = {
        "schema_version": "1.0",
        "scope": plan["scope"],
        "run_id": run_id,
        "case": case,
        "runner_sources_sha256": digest(plan["runner_sources"]),
        "profile_sha256": plan["profile_sha256"],
        "config_sha256": plan["config_sha256"],
        "bindings": config["bindings"],
        "warmup_s": design["warmup_s"],
        "measurement_s": design["measurement_s"],
        "drain_s": design["drain_s"],
        "expected_counts": counts,
        "command_rate_per_s": design["protected_manual_command_rate_per_s"],
        "resource_targets": ["edge", "cloud"],
        "adapter_options": config.get("adapter_options", {}),
        "e0_policy": config.get("e0_policy"),
        "mandatory_e0_cases": config.get("mandatory_e0_cases"),
    }
    request["request_sha256"] = digest(request)
    return request


class CleanupUnconfirmed(RuntimeError):
    pass


def execute_adapter(adapter, action, request, directory, timeout_s, root=ROOT):
    """Cooperative cancellation; an unresponsive process keeps the campaign lock."""
    entry = pinned_file(adapter["entrypoint"], root)
    for spec in adapter["inputs"]:
        pinned_file(spec, root)
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    write(directory / "request.json", request)
    cancel = directory / "cancel"
    started = time.monotonic()
    interrupted = False
    returncode = None
    with (
        (directory / "stdout.log").open("wb") as stdout,
        (directory / "stderr.log").open("wb") as stderr,
    ):
        command = [
            sys.executable,
            str(ROOT / "scripts/study_child.py"),
            "--cancel",
            str(cancel),
            str(entry),
            "--action",
            action,
            "--request",
            str(directory / "request.json"),
            "--output",
            str(directory),
        ]
        if adapter.get("requires_execute"):
            command.append("--execute")
        process = subprocess.Popen(command, cwd=root, stdout=stdout, stderr=stderr, shell=False)
        try:
            returncode = process.wait(timeout=timeout_s)
        except (subprocess.TimeoutExpired, KeyboardInterrupt) as error:
            interrupted = isinstance(error, KeyboardInterrupt)
            cancel.touch()
            try:
                returncode = process.wait(timeout=adapter["cancellation_grace_s"])
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                write(
                    directory / "process.json",
                    {
                        "cleanup_confirmed": False,
                        "pid": process.pid,
                        "cancel_requested": True,
                        "elapsed_s": time.monotonic() - started,
                    },
                )
                raise CleanupUnconfirmed(
                    "Child still active; retain lock and inspect private process evidence"
                ) from None
    write(
        directory / "process.json",
        {
            "returncode": returncode,
            "process_exited": True,
            "cleanup_confirmed": False,
            "elapsed_s": time.monotonic() - started,
            "interrupted": interrupted,
        },
    )
    evidence_path = directory / "evidence.json"
    if not evidence_path.is_file():
        if action in {"reset", "capture", "park"}:
            raise CleanupUnconfirmed("Mutating adapter exited without a cleanup receipt")
        raise ValueError("Read-only preflight did not produce evidence")
    try:
        result = read(evidence_path)
    except (ValueError, OSError):
        raise CleanupUnconfirmed("Adapter cleanup receipt unreadable") from None
    if (
        result.get("request_sha256") != request["request_sha256"]
        or result.get("cleanup_confirmed") is not True
    ):
        raise CleanupUnconfirmed("Adapter result is unbound or cleanup was not confirmed")
    process_record = read(directory / "process.json")
    process_record["cleanup_confirmed"] = True
    write(directory / "process.json", process_record)
    if interrupted:
        raise KeyboardInterrupt
    if returncode != 0 or time.monotonic() - started > timeout_s:
        raise ValueError("Adapter failed or exceeded its time allowance")
    return result


def formal_preflight(config, driver_prefix):
    """All read-only; reuse the protected deployment/driver gates before adapter mutations."""
    from d3_pilot import configuration, preflight
    from driver_setup import validate_host, verify

    if sys.platform != "linux" or driver_prefix is None:
        raise ValueError("Formal campaign requires the prepared Linux driver")
    validate_host(
        read(Path("/etc/eirvah-infrastructure.json")),
        platform.freedesktop_os_release(),
        platform.machine(),
    )
    dirty = subprocess.run(
        ["git", "status", "--porcelain", "--untracked-files=normal"],
        cwd=ROOT,
        capture_output=True,
        check=True,
        text=True,
        timeout=15,
    ).stdout
    if dirty:
        raise ValueError("Formal campaign requires a clean recorded checkout")
    installed = verify(driver_prefix)
    if config["bindings"] != configuration(False)["bindings"]:
        raise ValueError("Deployment binding mismatch")
    return {"driver": installed, "deployment": preflight(configuration(False))}


def validate_adapter(config, local, root=ROOT, *, calibration=False):
    adapter = config["adapter"]
    if adapter["scope"] != ("local_validation" if local else "azure_formal"):
        raise ValueError("Local/pilot adapters cannot produce formal evidence")
    pinned_file(adapter["entrypoint"], root)
    if not adapter["inputs"]:
        raise ValueError("Capture dependencies must be pinned explicitly")
    for spec in adapter["inputs"]:
        pinned_file(spec, root)
    if not isinstance(adapter.get("inputs"), list):
        raise ValueError("Pinned dependency inventory must be a list")
    for key in ("cancellation_grace_s", "control_timeout_s"):
        number(adapter[key], key, 1)
    if not local:
        from campaign_e0 import expected_cases, load_policy

        policy = load_policy(config["e0_policy"])
        if config["mandatory_e0_cases"] != expected_cases(policy):
            raise ValueError("Formal campaign requires the complete pinned E0 obligation map")
        reference = read(pinned_file(config["conformance_reference"], root))
        required_rules = {rule["id"] for rule in reference["rules"]}
        mapped_rules = {case.split(".", 1)[0] for case in config["mandatory_e0_cases"]}
        if required_rules != mapped_rules:
            raise ValueError(
                "Mandatory E0 mapping must cover every rule in the revised mathematical reference"
            )
        if any(
            verdict not in {"pass", "fail"} for verdict in config["mandatory_e0_cases"].values()
        ):
            raise ValueError("Mandatory cases require explicit expected pass/fail verdicts")
        review = read(pinned_file(adapter["qualification"], root))
        if (
            review.get("status")
            not in (
                {"qualified", "requires_deployment_qualification"} if calibration else {"qualified"}
            )
            or review.get("scope") != "azure_formal"
            or review.get("entrypoint_sha256") != adapter["entrypoint"]["sha256"]
            or review.get("input_sha256") != digest(adapter["inputs"])
        ):
            raise ValueError("Reviewed Azure adapter qualification does not match its sources")
    return adapter


def run_campaign(
    profile,
    config,
    output,
    export,
    *,
    local=False,
    driver_prefix=None,
    blocks=None,
    root=ROOT,
    calibration=False,
):
    if calibration:
        import azure_calibration as calibration_run

        if blocks:
            raise ValueError("Calibration is not a formal block selection")
        plan = calibration_run.make_plan(profile, config, local)
    else:
        plan = make_plan(profile, config, local)
    if plan["execution_blockers"] and not (
        local
        and all(
            x.startswith(("Acceptance profile", "Run-level analysis"))
            for x in plan["execution_blockers"]
        )
    ):
        raise ValueError("Execution blocked: " + "; ".join(plan["execution_blockers"]))
    adapter = validate_adapter(config, local, root, calibration=calibration)
    output, export = output.resolve(), export.resolve()
    for path in (output, export):
        if (
            path.exists()
            or path == root.resolve()
            or root.resolve() in path.parents
            or any(p.is_symlink() for p in path.parents)
        ):
            raise ValueError("Use fresh private output/export directories outside the checkout")
    if output in export.parents or export in output.parents or output == export:
        raise ValueError("Evidence export must be separate")
    if blocks and (
        len(blocks) != len(set(blocks)) or not set(blocks) <= {c["block"] for c in plan["cases"]}
    ):
        raise ValueError("Unknown or repeated block selection")
    selected = [c for c in plan["cases"] if not blocks or c["block"] in blocks]
    if not selected:
        raise ValueError("No planned cases selected")
    maximum = number(config["max_session_s"], "session limit", 1)
    if calibration and not local:
        maximum = calibration_run.remaining_seconds(config)
    timing = administrative_schedule(profile, config, 1 if calibration else len(selected))
    needed = timing["required_s"]
    if (
        needed > maximum
        or maximum > profile["session_lifecycle"]["default_max_session_hours"] * 3600
    ):
        raise ValueError("Selected blocks do not fit the bounded session; select fewer blocks")
    output.parent.mkdir(parents=True, exist_ok=True)
    # One lock location per deployment, not per output directory. It must survive driver restarts.
    lock_root = Path(config["lock_directory"]).resolve()
    if root.resolve() == lock_root or root.resolve() in lock_root.parents:
        raise ValueError("Campaign lock must be outside the checkout")
    lock_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock = lock_root / (digest(config["bindings"]) + ".lock")
    descriptor = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(descriptor)
    output.mkdir(mode=0o700)
    started = time.monotonic()
    report = {
        "schema_version": "1.0",
        "scope": plan["scope"],
        "run_id": uuid.uuid4().hex,
        "status": "running",
        "cases": [],
        "parked": False,
        "cleanup_confirmed": True,
        "formal_results": not local and not calibration,
        "selected_blocks": blocks,
        "effects": "not_yet_analysed",
    }
    write(lock, {"pid": os.getpid(), "output": str(output), "run_id": report["run_id"]})
    write(output / "profile.json", profile)
    write(output / "configuration.json", config)
    write(output / "plan.json", plan)
    mutated = False

    def make_request(case):
        wire = (
            {**config, "scope": "local_validation" if local else "azure_formal"}
            if calibration
            else config
        )
        value = request_for({**plan, "scope": wire["scope"]}, case, profile, wire, report["run_id"])
        if calibration:
            # Keep the existing adapter wire contract while marking purpose explicitly.
            value.update(calibration_only=True, rehearsal_only=True)
            value["request_sha256"] = digest(
                {k: v for k, v in value.items() if k != "request_sha256"}
            )
        return value

    request = make_request(plan["first_case"] if calibration else selected[0])

    def invoke(action, current, directory, allowance):
        remaining = maximum - (time.monotonic() - started)
        if action != "park" and remaining < allowance + timing["parking_and_export_reserve_s"]:
            raise ValueError("Insufficient session time; preserve time for parking/export")
        print(f"[campaign] {action} {current['case']['id']}", flush=True)
        return execute_adapter(adapter, action, current, directory, allowance, root)

    try:
        if not local:
            write(output / "deployment-preflight.json", formal_preflight(config, driver_prefix))
        readiness = invoke("preflight", request, output / "preflight", adapter["control_timeout_s"])
        if readiness.get("ready") is not True or readiness.get("bindings") != config["bindings"]:
            raise ValueError("Capture adapter readiness/bindings failed")
        # Mandatory E0 coverage is independently recounted against a pinned requirement list.
        expected_e0 = config["mandatory_e0_cases"]
        rows = readiness.get("e0_cases", [])
        if (
            not expected_e0
            or len({r["id"] for r in rows}) != len(rows)
            or {r["id"] for r in rows} != set(expected_e0)
        ):
            raise ValueError("Mandatory E0 coverage missing or duplicated")
        if any(
            r["expected"] != expected_e0[r["id"]]
            or r["observed"] != r["expected"]
            or not r.get("evidence_sha256")
            for r in rows
        ):
            raise ValueError("Mandatory E0 expected verdict not detected")
        for row in rows:
            proof = Path(row["evidence_path"])
            if proof.is_absolute() or ".." in proof.parts:
                raise ValueError("E0 evidence must be inside the preflight capture")
            path = output / "preflight" / proof
            if (
                path.is_symlink()
                or any(p.is_symlink() for p in path.parents)
                or file_hash(path) != row["evidence_sha256"]
            ):
                raise ValueError("Missing/changed E0 raw proof")
            raw = read(path)
            if (
                raw.get("case_id") != row["id"]
                or raw.get("observed") != row["observed"]
                or raw.get("request_sha256") != request["request_sha256"]
            ):
                raise ValueError("E0 proof is not bound to this live preflight")
        if not calibration and maximum - (time.monotonic() - started) < (
            len(selected) * timing["per_case_s"] + timing["parking_and_export_reserve_s"]
        ):
            raise ValueError("Preflight left insufficient time for the complete selected block")
        sequence = (
            calibration_run.cases(report["cases"], profile, config, local)
            if calibration
            else selected
        )
        for case in sequence:
            request = make_request(case)
            if maximum - (time.monotonic() - started) < (
                timing["per_case_s"] + timing["parking_and_export_reserve_s"]
            ):
                if calibration:
                    report["calibration_cutoff_reached"] = True
                    break
                raise ValueError("Insufficient session time for the next complete case")
            case_dir = output / case["id"]
            case_dir.mkdir()
            mutated = True
            reset = invoke("reset", request, case_dir / "reset", timing["reset_timeout_s"])
            if reset.get("reset") != "pass" or reset.get("history_preserved") is not True:
                raise ValueError("Repeatable reset failed or journals were cleared")
            capture_start = time.monotonic()
            evidence = invoke("capture", request, case_dir / "capture", timing["capture_timeout_s"])
            if (
                not local
                and time.monotonic() - capture_start + 0.1
                < request["warmup_s"] + request["measurement_s"]
            ):
                raise ValueError("Claimed live capture is shorter than its measurement window")
            result = assess(request, evidence, profile)
            # Raw evidence is already saved by the adapter. Do not retain a previous
            # million-row capture while the next child captures/loads another one.
            del evidence
            if calibration:
                result.update(scope=plan["scope"], calibration_only=True, calibration_case=case)
            write(case_dir / "assessment.json", result)
            report["cases"].append(result)
            print(
                f"[campaign] validity={result['validity']} acceptance={result['acceptance']}",
                flush=True,
            )
            write(output / "report.json", report)
            if result["metrics"].get("safety_stop"):
                raise ValueError("Safety violation; campaign stopped")
            # Invalid captures stop collection. Valid budget misses remain usable observations.
            if result["validity"] != "valid":
                raise ValueError("Invalid measurement; campaign stopped")
        report["status"] = (
            "completed"
            if all(c["acceptance"] == "pass" for c in report["cases"])
            else "completed_with_budget_misses"
        )
    except CleanupUnconfirmed:
        report["status"] = "cleanup_unconfirmed"
        report["cleanup_confirmed"] = False
    except KeyboardInterrupt:
        report["status"] = "interrupted"
    except Exception as error:
        report["status"] = "failed"
        # Keep raw logs private; never echo arbitrary child exception messages containing credentials.
        report["error_type"] = type(error).__name__
    finally:
        if mutated and report["cleanup_confirmed"]:
            try:
                parked = invoke("park", request, output / "park", adapter["control_timeout_s"])
                report["parked"] = (
                    parked.get("parked") is True and parked.get("history_preserved") is True
                )
                if not report["parked"]:
                    report["cleanup_confirmed"] = False
            except (Exception, KeyboardInterrupt):
                report["cleanup_confirmed"] = False
        if not report["cleanup_confirmed"]:
            report["status"] = "cleanup_unconfirmed"
        from azure_campaign_analysis import analyse

        if calibration:
            report["calibration"] = calibration_run.conclusion(report["cases"])
            report["effects"] = {"status": "not_applicable", "reason": "calibration_only"}
            if report["status"] in {"completed", "completed_with_budget_misses"}:
                if report.get("calibration_cutoff_reached"):
                    report["status"] = "calibration_incomplete"
                elif report["calibration"]["status"] == "review_required":
                    report["status"] = "completed_with_review_needed"
        else:
            report["effects"] = analyse(plan["cases"], report["cases"], profile, config["analysis"])
        report["formal_results"] = (
            not local
            and not calibration
            and report["status"] in {"completed", "completed_with_budget_misses"}
            and report["cleanup_confirmed"]
        )
        report["elapsed_s"] = time.monotonic() - started
        report["coverage"] = {
            "selected": len(selected),
            "assessed": len(report["cases"]),
            "full_campaign": not calibration
            and len(selected) == len(plan["cases"])
            and len(report["cases"]) == len(plan["cases"]),
        }
        write(output / "report.json", report)
        try:
            receipt = export_bundle(output, export)
            write(output / "export-receipt.json", receipt)
        finally:
            if report["cleanup_confirmed"]:
                lock.unlink()
    return report


def combine_runs(paths, profile, config):
    """Re-evaluate raw captures across sessions; never trust saved assessment summaries."""
    from azure_campaign_analysis import analyse

    plan = make_plan(profile, config, config["scope"] == "local_validation")
    expected_cases = {case["id"]: case for case in plan["cases"]}
    seen, results = set(), []
    for directory in paths:
        directory = directory.resolve()
        if digest(read(directory / "profile.json")) != digest(profile) or digest(
            read(directory / "configuration.json")
        ) != digest(config):
            raise ValueError("Cannot pool different profile/configuration revisions")
        session_path = directory / "report.json"
        session = read(session_path) if session_path.is_file() else {}
        eligible = (
            session.get("status") in {"completed", "completed_with_budget_misses"}
            and session.get("cleanup_confirmed") is True
            and session.get("parked") is True
            and session.get("scope") == config["scope"]
        )
        manifest_path = directory / "export-manifest.json"
        if config["scope"] == "azure_formal" and not manifest_path.is_file():
            eligible = False
        if manifest_path.exists():
            for item in read(manifest_path)["files"]:
                relative = Path(item["file"])
                path = directory / relative
                if (
                    relative.is_absolute()
                    or ".." in relative.parts
                    or path.is_symlink()
                    or any(p.is_symlink() for p in path.parents)
                    or file_hash(path) != item["sha256"]
                ):
                    raise ValueError("Exported evidence changed or is unsafe")
        for path in sorted(directory.glob("*/capture/request.json")):
            request = read(path)
            case = request["case"]
            if (
                request.get("calibration_only")
                or request.get("rehearsal_only")
                or case["id"] in seen
                or expected_cases.get(case["id"]) != case
                or request["config_sha256"] != digest(config)
                or request["bindings"] != config["bindings"]
            ):
                raise ValueError("Duplicate, foreign or mismatched campaign case")
            seen.add(case["id"])
            result = assess(request, read(path.parent / "evidence.json"), profile)
            if not eligible or session.get("run_id") != request["run_id"]:
                result["validity"] = "invalid"
                result["problems"].append(
                    "Session completion/parking/export provenance unconfirmed"
                )
            results.append(result)
    return {
        "schema_version": "1.0",
        "scope": config["scope"],
        "cases": results,
        "coverage": {
            "expected": len(expected_cases),
            "assessed": len(seen),
            "complete": seen == set(expected_cases),
        },
        "effects": analyse(plan["cases"], results, profile, config["analysis"]),
        "acceptance": "unknown"
        if seen != set(expected_cases)
        or any(r["acceptance"] == "unknown" or r["validity"] != "valid" for r in results)
        else "pass"
        if all(r["acceptance"] == "pass" for r in results)
        else "fail",
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan", "run", "evaluate", "analyse"))
    parser.add_argument("--profile", type=Path, default=DEFAULT_PROFILE)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--export-dir", type=Path)
    parser.add_argument("--driver-prefix", type=Path)
    parser.add_argument("--blocks", type=int, nargs="+")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--local-validation", action="store_true")
    parser.add_argument("--runs", type=Path, nargs="+")
    parser.add_argument("--request", type=Path)
    parser.add_argument("--evidence", type=Path)
    args = parser.parse_args(argv)
    try:
        profile, config = read(args.profile), read(args.config)
        if args.command == "analyse":
            if not args.runs:
                parser.error("analyse requires --runs with saved campaign directories")
            result = combine_runs(args.runs, profile, config)
        elif args.command == "evaluate":
            if args.request is None or args.evidence is None:
                parser.error("evaluate requires --request and --evidence")
            result = assess(read(args.request), read(args.evidence), profile)
        elif args.command == "plan" or not args.execute:
            result = make_plan(profile, config, args.local_validation)
        else:
            if args.output is None or args.export_dir is None:
                parser.error("run --execute requires --output and --export-dir")
            result = run_campaign(
                profile,
                config,
                args.output,
                args.export_dir,
                local=args.local_validation,
                driver_prefix=args.driver_prefix,
                blocks=args.blocks,
            )
        print(json.dumps(result, indent=2, allow_nan=False))
        return (
            0
            if result.get("status") in (None, "completed")
            and result.get("acceptance") in (None, "pass")
            else 1
        )
    except (ValueError, KeyError, TypeError, OSError):
        print(
            "[campaign] Refused: invalid/incomplete configuration or evidence; see the campaign documentation.",
            file=sys.stderr,
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

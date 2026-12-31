"""Bounded D3 engineering calibration; never freezes or produces formal campaign results."""

from __future__ import annotations

import argparse
import math
from datetime import UTC, datetime
from pathlib import Path

from azure_campaign import (
    BINDINGS,
    ROOT,
    administrative_schedule,
    digest,
    file_hash,
    pinned_file,
    read,
    run_campaign,
    validate_adapter,
)
from azure_campaign_checks import validate_budgets

DEFAULT_CONFIG = ROOT / "config/experiments/d3-targeted-calibration.json"
RULES = {
    "maximum_captures": 6,
    "maximum_fixed_one": 3,
    "initial_rate": 500,
    "second_if_pass": 1000,
    "second_if_miss": 250,
    "third_if_all_pass": 1500,
    "rate_grid": 25,
    "maximum_rate": 1600,
    "e2_nominal_rate": 5,
}


def bounds(results):
    one = [
        r
        for r in results
        if r["calibration_case"]["family"] == "fixed" and r["calibration_case"]["variant"] == "one"
    ]
    passed = [r["calibration_case"]["calibration_rate"] for r in one if r["acceptance"] == "pass"]
    missed = [r["calibration_case"]["calibration_rate"] for r in one if r["acceptance"] == "fail"]
    return one, max(passed, default=None), min(missed, default=None)


def next_case(results, profile, config, local=False):
    if len(results) >= RULES["maximum_captures"]:
        return None
    if any(r["validity"] != "valid" or r["metrics"].get("safety_stop") for r in results):
        raise ValueError("Invalid/safety evidence cannot select calibration rates")
    one, lower, upper = bounds(results)
    family, variant, rate = "fixed", "one", None
    if not one:
        rate = RULES["initial_rate"]
    elif len(one) == 1:
        rate = RULES["second_if_pass"] if lower is not None else RULES["second_if_miss"]
    elif len(one) < RULES["maximum_fixed_one"]:
        if lower is not None and upper is None:
            rate = RULES["third_if_all_pass"]
        elif lower is not None and upper is not None and lower < upper:
            middle = math.floor((lower + upper) / (2 * RULES["rate_grid"])) * RULES["rate_grid"]
            if lower < middle < upper:
                rate = middle
    if rate is None:
        three = [r for r in results if r["calibration_case"]["variant"] == "three"]
        high = (
            None
            if upper is None
            else math.ceil(1.5 * upper / RULES["rate_grid"]) * RULES["rate_grid"]
        )
        if (
            lower is not None
            and upper is not None
            and lower < upper
            and not three
            and high <= RULES["maximum_rate"]
        ):
            variant, rate = "three", high
        else:
            seen = {
                r["calibration_case"]["variant"]
                for r in results
                if r["calibration_case"]["family"] == "e2"
            }
            variant = next((v for v in ("canonical", "source_specific") if v not in seen), None)
            if variant is None:
                return None
            family, rate = "e2", RULES["e2_nominal_rate"]
    scale = config.get("local_rate_scale", 1) if local else 1
    actual = rate * scale
    return {
        "id": f"cal-{len(results) + 1:02d}-{family}-{variant}-{rate}",
        "block": 0,
        "family": family,
        "variant": variant,
        "rate": actual,
        "calibration_rate": rate,
        "workload": "before" if family == "e2" else "steady",
        "seed": config["seed"],
        "segments": [{"seconds": profile["run_design"]["measurement_s"], "rate": actual}],
    }


def conclusion(results):
    _, lower, upper = bounds(results)
    three = [r for r in results if r["calibration_case"]["variant"] == "three"]
    e2 = [r for r in results if r["calibration_case"]["family"] == "e2"]
    rates = None
    if lower is not None and upper is not None and lower < upper and three:
        grid = RULES["rate_grid"]
        rates = [
            max(grid, math.floor(lower * fraction / grid + 0.5) * grid) for fraction in (0.25, 0.75)
        ]
        rates += [upper, three[0]["calibration_case"]["calibration_rate"]]
        if rates != sorted(set(rates)):
            rates = None
    complete = rates is not None and len(e2) == 2 and all(r["acceptance"] == "pass" for r in e2)
    return {
        "status": "ready_for_rate_review" if complete else "review_required",
        "fixed_one_lower_pass_rate": lower,
        "fixed_one_upper_miss_rate": upper,
        "censoring": "right"
        if lower is not None and upper is None
        else "left"
        if lower is None and upper is not None
        else None,
        "candidate_common_e1_rates": rates,
        "candidate_common_e2_rate": RULES["e2_nominal_rate"]
        if len(e2) == 2 and all(r["acceptance"] == "pass" for r in e2)
        else None,
        "profile_frozen": False,
        "formal_effects_established": False,
    }


def make_plan(profile, config, local=False):
    validate_budgets(profile)
    if (
        config.get("schema_version") != "1.0"
        or config.get("scenario") != "D3"
        or config.get("purpose") != "targeted_calibration"
    ):
        raise ValueError("Select the explicit D3 targeted calibration configuration")
    if (
        config.get("scope") != ("local_calibration" if local else "azure_calibration")
        or config.get("bindings") != BINDINGS
    ):
        raise ValueError("Calibration scope/bindings mismatch")
    if config.get("calibration") != RULES:
        raise ValueError("Calibration selection rules differ from the reviewed bounded plan")
    if not local:
        design = profile["run_design"]
        for key, value in {
            "warmup_s": 120,
            "measurement_s": 600,
            "drain_s": 180,
            "protected_manual_command_rate_per_s": 1,
            "between_run_reset_allowance_s": 120,
        }.items():
            if design[key] != value:
                raise ValueError("Calibration must preserve the reviewed full windows/workload")
        if config.get("local_rate_scale", 1) != 1:
            raise ValueError("Reduced local loads cannot run on Azure")
    scale = config.get("local_rate_scale", 1)
    if not isinstance(scale, (int, float)) or not math.isfinite(scale) or not 0 < scale <= 1:
        raise ValueError("Invalid local software-validation rate scale")
    if type(config.get("seed")) is not int or config.get("max_session_s") != 10800:
        raise ValueError("Calibration requires a fixed seed and three-hour collection ceiling")
    blockers = []
    if not config.get("adapter"):
        blockers.append("Load the pinned adapter registration")
    if not config.get("mandatory_e0_cases") or not config.get("adapter_options", {}).get(
        "e0_bundle"
    ):
        blockers.append("Supply current deployment-bound E0 evidence")
    if not config.get("lock_directory"):
        blockers.append("Supply a private deployment lock directory")
    if not local:
        try:
            remaining_seconds(config)
        except (ValueError, KeyError, TypeError):
            blockers.append(
                "Supply a current session start and valid absolute collection/cleanup deadlines"
            )
    return {
        "schema_version": "1.0",
        "scenario": "D3",
        "scope": config["scope"],
        "runner_sources": {
            name: file_hash(ROOT / "scripts" / name)
            for name in (
                "azure_campaign.py",
                "azure_calibration.py",
                "azure_campaign_checks.py",
                "study_child.py",
            )
        },
        "profile_sha256": digest(profile),
        "config_sha256": digest(config),
        "cases": [{"id": f"adaptive-slot-{i}"} for i in range(1, 7)],
        "first_case": next_case([], profile, config, local),
        "selection_rules": RULES,
        "execution_blockers": blockers,
        "formal_results": False,
        "maximum_captures": 6,
        "administrative_schedule": administrative_schedule(profile, config, 6),
        "minimum_next_case_seconds": (
            administrative_schedule(profile, config, 1)["per_case_s"]
            + administrative_schedule(profile, config, 1)["parking_and_export_reserve_s"]
        ),
        "hpa_runs": 0,
        "provisions_resources": False,
        "destroys_resources": False,
        "budget_watchdog": False,
        "note": "External session watchdog must enforce spending/VM teardown; calibration is excluded from formal pooling.",
    }


def cases(results, profile, config, local=False):
    while True:
        case = next_case(results, profile, config, local)
        if case is None:
            return
        yield case


def remaining_seconds(config):
    lease = config["calibration_session"]
    start, cutoff, end = [
        datetime.fromisoformat(lease[key])
        for key in ("started_at_utc", "collection_deadline_utc", "session_deadline_utc")
    ]
    if any(at.tzinfo is None for at in (start, cutoff, end)):
        raise ValueError("Session deadlines require timezones")
    if (
        not 0 < (cutoff - start).total_seconds() <= 10800
        or (end - cutoff).total_seconds() < 3600
        or (end - start).total_seconds() > 14400
    ):
        raise ValueError("Preserve the three-hour cutoff and final cleanup hour within four hours")
    now = datetime.now(UTC)
    if not start <= now < cutoff:
        raise ValueError("Calibration session has not started or collection deadline has expired")
    return min(config["max_session_s"], (cutoff - now).total_seconds())


def load_configuration(path, private=None):
    config = read(path)
    profile = read(pinned_file(config["profile"]))
    pinned_file(config["plan_reference"])
    pinned_file(config["runner"])
    from campaign_e0 import expected_cases, load_policy

    config["mandatory_e0_cases"] = expected_cases(load_policy(config["e0_policy"]))
    config["adapter"] = read(pinned_file(config["adapter_registration"]))
    validate_adapter(config, False, calibration=True)
    if private is not None:
        values = read(private)
        if set(values) - {"adapter_options", "lock_directory", "calibration_session"}:
            raise ValueError("Private overrides cannot change the reviewed calibration design")
        config.update(values)
    return profile, config


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan", "run"))
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--private-config", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--export-dir", type=Path)
    parser.add_argument("--driver-prefix", type=Path)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    try:
        profile, config = load_configuration(args.config, args.private_config)
        if args.command == "plan" or not args.execute:
            result = make_plan(profile, config)
            if args.command == "run":
                result["execution"] = "NOT EXECUTED"
        else:
            if args.output is None or args.export_dir is None:
                parser.error(
                    "Execution requires private output and separate external export directories"
                )
            result = run_campaign(
                profile,
                config,
                args.output,
                args.export_dir,
                driver_prefix=args.driver_prefix,
                calibration=True,
            )
        import json

        print(json.dumps(result, indent=2, allow_nan=False))
        return (
            0
            if result.get("status")
            in (None, "completed", "completed_with_budget_misses", "completed_with_review_needed")
            else 1
        )
    except (ValueError, KeyError, TypeError, OSError):
        print(
            "[calibration] Refused invalid/incomplete inputs or I/O failed; preserve any existing run evidence."
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

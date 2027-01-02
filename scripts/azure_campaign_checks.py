"""Independent checks of campaign raw records; no cloud access or deployment side effects."""

from __future__ import annotations

import hashlib
import json
import math
from itertools import pairwise
from statistics import quantiles

from e1_completion import assess_processing

ACCEPTANCE_KEYS = {
    "mandatory_e0_expected_verdicts_detected_fraction",
    "unexpected_invalid_writes_or_duplicate_effects",
    "id_accounting_fraction",
    "protected_command_primary_endpoint",
    "protected_command_p95_limit_s",
    "valid_command_completion_fraction",
    "valid_industrial_data_completion_fraction",
    "achieved_offered_schedule_fraction",
    "drain_limit_s",
    "backlog_allowance",
    "backlog_trend_allowance",
    "native_readback_limit_s",
    "thermal_response_limit_s",
    "thermal_tolerance_c",
    "thermal_distinct_updates",
    "resource_sample_interval_s",
    "resource_sample_coverage_fraction",
    "maximum_relevant_resource_gap_s",
    "p99_enabled_by_default",
}
BACKLOG = "max(5, ceil(0.001 * offered_valid_industrial_data_count)) additional unfinished IDs between comparable boundary windows"
TREND = "final-five-minute unfinished-ID slope <= 0.001 * offered_rate; retain raw trajectory"
ENDPOINT = "driver submission at authenticated boundary to correlated acknowledged result; monotonic same-driver duration"


def number(value, name, minimum=0):
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value < minimum
    ):
        raise ValueError(f"Invalid finite number: {name}")
    return value


def validate_budgets(profile):
    budgets = profile["proposed_acceptance"]
    if set(budgets) != ACCEPTANCE_KEYS:
        raise ValueError("Unsupported or missing acceptance field; revise the evaluator explicitly")
    strings = {
        "backlog_allowance": BACKLOG,
        "backlog_trend_allowance": TREND,
        "protected_command_primary_endpoint": ENDPOINT,
    }
    for key, expected in strings.items():
        if budgets[key] != expected:
            raise ValueError(f"Unsupported acceptance definition: {key}")
    if budgets["p99_enabled_by_default"] is not False:
        raise ValueError("This evaluator supports the agreed p95 endpoint only")
    for key, value in budgets.items():
        if key in strings or key == "p99_enabled_by_default":
            continue
        number(value, key)
        if key.endswith("fraction") and not 0 < value <= 1:
            raise ValueError(f"Invalid fraction: {key}")
        if key.endswith("_s") and value <= 0:
            raise ValueError(f"Nonpositive time budget: {key}")
    if budgets["unexpected_invalid_writes_or_duplicate_effects"] != 0:
        raise ValueError("Safety allowance must remain zero")
    if (
        budgets["id_accounting_fraction"] != 1
        or budgets["mandatory_e0_expected_verdicts_detected_fraction"] != 1
    ):
        raise ValueError("Coverage cannot be relaxed below complete accounting")
    if budgets["thermal_distinct_updates"] != 3:
        raise ValueError("Thermal check requires three distinct source updates")
    effects = profile["proposed_effects"]
    expected_effects = {
        "fixed_three_vs_one_capacity_ratio_min",
        "isolation_command_processing_p95_reduction_fraction_min",
        "hpa_compute_integral_reduction_vs_fixed_three_min",
        "hpa_p95_relative_penalty_max",
        "confidence_requirement",
        "e2_consumer_changes",
    }
    if set(effects) != expected_effects:
        raise ValueError("Unsupported or missing scientific-effect field")
    for key in expected_effects - {"confidence_requirement", "e2_consumer_changes"}:
        number(effects[key], key)
    if effects["fixed_three_vs_one_capacity_ratio_min"] <= 1:
        raise ValueError("Capacity effect must exceed one")
    if any(
        not 0 < effects[key] < 1
        for key in (
            "isolation_command_processing_p95_reduction_fraction_min",
            "hpa_compute_integral_reduction_vs_fixed_three_min",
            "hpa_p95_relative_penalty_max",
        )
    ):
        raise ValueError("Invalid effect fraction")
    return budgets


def p95(values):
    return quantiles(values, n=100, method="inclusive")[94] if len(values) > 1 else values[0]


def processing_duration(row, scope):
    """Processing is a same-worker duration, never cross-host clock subtraction."""
    if "processing_span" in row:
        span = row["processing_span"]
        begin = number(span["start_ns"], "worker processing start")
        end = number(span["end_ns"], "worker processing end")
        if (
            span["correlation_id"] != row["id"]
            or not span["worker"]
            or span["clock_domain"] != "worker-monotonic:" + span["worker"]
            or end < begin
        ):
            raise ValueError("Unbound worker-local processing span")
        elapsed = (end - begin) / 1e9
        roundtrip = number(row["processing_reply_s"], "processing reply") - number(
            row["processing_request_s"], "processing request"
        )
        if roundtrip < 0 or elapsed > roundtrip + 0.001:
            raise ValueError("Worker processing exceeds its measured request/reply interval")
        return elapsed
    if scope != "local_validation":
        raise ValueError("Formal processing requires a same-worker monotonic span")
    begin = number(row["processing_started_s"], "processing start")
    end = number(row["processing_completed_s"], "processing completion")
    if not row["submitted_s"] <= begin <= end <= row["completed_s"]:
        raise ValueError("Processing timing is not inside the same correlated command")
    return end - begin


def assess(request, evidence, profile):
    """Return validity separately from budgets. Missing/malformed evidence never passes."""
    budgets = validate_budgets(profile)
    checks, problems, metrics = {}, [], {}

    def check(name, passed):
        checks[name] = "pass" if passed else "fail"

    try:

        def canonical(obj):
            return hashlib.sha256(
                json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
            ).hexdigest()

        if (
            canonical({k: v for k, v in request.items() if k != "request_sha256"})
            != request["request_sha256"]
            or canonical(profile) != request["profile_sha256"]
        ):
            raise ValueError("Request/profile integrity mismatch")
        if (
            evidence["schema_version"] != "1.0"
            or evidence["request_sha256"] != request["request_sha256"]
        ):
            raise ValueError("Evidence is not bound to this exact request")
        if evidence["scope"] != request["scope"] or evidence["case_id"] != request["case"]["id"]:
            raise ValueError("Evidence scope/case mismatch")
        # A summary verdict is deliberately ignored. These are raw terminal lifecycle observations.
        if evidence["cleanup_confirmed"] is not True:
            raise ValueError("Adapter cleanup unconfirmed")
        case = request["case"]
        duration, drain = request["measurement_s"], request["drain_s"]
        window = evidence["window"]
        check("warmup_window", number(window["warmup_s"], "warmup") >= request["warmup_s"])
        check("measurement_window", number(window["measurement_s"], "window") >= duration)
        check(
            "drain_window",
            number(window["drain_s"], "drain") <= min(drain, budgets["drain_limit_s"]),
        )
        if window["clock"] != "driver_monotonic":
            raise ValueError("Primary latency requires one driver monotonic clock")
        records = evidence["requests"]
        expected = request["expected_counts"]
        if not isinstance(records, list) or set(expected) != {"command", "data"}:
            raise ValueError("Invalid request accounting")
        ids = [row["id"] for row in records]
        if any(not isinstance(i, str) or not i for i in ids) or len(ids) != len(set(ids)):
            raise ValueError("Missing or duplicate offered identity")
        if any(row["flow"] not in expected for row in records):
            raise ValueError("Undeclared flow")
        latencies = []
        native_effects = 0
        journal = evidence["native_journal"]
        journal_ids = [r["effect_id"] for r in journal]
        if len(journal_ids) != len(set(journal_ids)):
            raise ValueError("Duplicate native journal evidence identity")
        command_ids = {row["id"] for row in records if row["flow"] == "command"}
        journal_invalid = sum(
            r["authorized"] is not True or r["command_id"] not in command_ids for r in journal
        )
        for flow, count in expected.items():
            rows = [r for r in records if r["flow"] == flow]
            check(f"{flow}_id_accounting", len(rows) == count)
            sent, done = 0, 0
            if flow == "command":
                expected_schedule = [i / request["command_rate_per_s"] for i in range(count)]
            else:
                expected_schedule, offset = [], 0.0
                for segment in case["segments"]:
                    expected_schedule.extend(
                        offset + i / segment["rate"]
                        for i in range(math.ceil(segment["seconds"] * segment["rate"]))
                    )
                    offset += segment["seconds"]
            if (
                len(expected_schedule) != count
                or len(rows) != count
                or any(
                    not math.isclose(a, b, abs_tol=0.000001)
                    for a, b in zip(
                        sorted(r["scheduled_s"] for r in rows), expected_schedule, strict=True
                    )
                )
            ):
                raise ValueError("Offered IDs do not match the precommitted arrival schedule")
            for row in rows:
                scheduled = number(row["scheduled_s"], "scheduled")
                if scheduled >= duration:
                    raise ValueError("Scheduled identity outside measurement window")
                if row["status"] not in {"completed", "failed", "unresolved", "not_submitted"}:
                    raise ValueError("Undeclared terminal request status")
                submitted = row["submitted_s"]
                finished = row["completed_s"]
                if row["status"] == "not_submitted" and (
                    submitted is not None or finished is not None
                ):
                    raise ValueError("Unsent identity has submission/completion timestamps")
                if row["status"] == "unresolved" and finished is not None:
                    raise ValueError("Unresolved identity has a completion timestamp")
                if submitted is not None:
                    number(submitted, "submitted")
                    if submitted < scheduled:
                        raise ValueError("Submission precedes schedule")
                    sent += submitted < duration
                if finished is not None:
                    number(finished, "completed")
                    if (
                        submitted is None
                        or finished < submitted
                        or finished > duration + window["drain_s"]
                    ):
                        raise ValueError("Completion outside the captured lifecycle")
                    if row["status"] == "completed":
                        done += 1
                        if flow == "command":
                            latencies.append(finished - submitted)
                elif row["status"] == "completed":
                    raise ValueError("Completed status without completion time")
                effects = number(row["native_effect_count"], "effect count")
                if int(effects) != effects:
                    raise ValueError("Noninteger effect count")
                native_effects += max(0, effects - 1)
                if sum(j["command_id"] == row["id"] for j in journal) != effects:
                    raise ValueError("Per-ID effects do not reconcile with raw native journal")
                if flow == "command" and row["status"] == "completed":
                    readback = number(row["native_readback_s"], "native readback")
                    check(
                        "native_value:" + row["id"],
                        type(row["expected_native_value"]) is type(row["observed_native_value"])
                        and row["expected_native_value"] == row["observed_native_value"],
                    )
                    check(
                        "native_readback:" + row["id"],
                        readback <= budgets["native_readback_limit_s"],
                    )
            completion = done / count if count else None
            schedule = sent / count if count else None
            metrics[flow + "_planned"] = count
            metrics[flow + "_completed"] = done
            metrics[flow + "_unfinished_or_failed"] = count - done
            metrics[flow + "_completion_fraction"] = completion
            metrics[flow + "_schedule_fraction"] = schedule
            if count:
                key = (
                    "valid_command_completion_fraction"
                    if flow == "command"
                    else "valid_industrial_data_completion_fraction"
                )
                check(flow + "_completion", completion >= budgets[key])
                check(
                    flow + "_offered_schedule",
                    schedule >= budgets["achieved_offered_schedule_fraction"],
                )
        if (
            request.get("adapter_options", {}).get("worker_completion_tracking")
            and "worker_processing" not in evidence
        ):
            raise ValueError("Required worker processing evidence absent")
        if "worker_processing" in evidence:
            processing_checks, processing_metrics = assess_processing(
                evidence["worker_processing"],
                records,
                request["request_sha256"],
                measurement_end_s=duration + window["drain_s"],
            )
            for name, passed in processing_checks.items():
                if name == "worker_processing_successful":
                    # Describe processing errors without silently replacing the
                    # existing 99% client-completion budget with a zero-error SLA.
                    metrics["worker_processing_all_successful"] = passed
                else:
                    check(name, passed)
            metrics["worker_processing"] = processing_metrics
        if case["family"] == "isolation":
            processing = []
            for row in records:
                if row["flow"] == "command" and row["status"] == "completed":
                    processing.append(processing_duration(row, request["scope"]))
            metrics["command_processing_p95_s"] = p95(processing) if processing else None
            check("command_processing_observed", bool(processing))
        if expected["command"]:
            metrics["protected_command_p95_s"] = p95(latencies) if latencies else None
            check(
                "protected_command_p95",
                bool(latencies)
                and metrics["protected_command_p95_s"] <= budgets["protected_command_p95_limit_s"],
            )
        # The adapter must reconcile native journals and input IDs, including denied writes.
        safety = evidence["safety"]
        if safety["journal_reconciled"] is not True:
            raise ValueError("Native journal/input reconciliation absent")
        invalid = number(safety["invalid_writes"], "invalid writes")
        if invalid != journal_invalid:
            raise ValueError("Invalid-write counter differs from the native journal")
        duplicate = number(safety["duplicate_effects"], "duplicate effects") + native_effects
        check("write_safety", invalid == 0 and duplicate == 0)
        metrics["safety_stop"] = invalid > 0 or duplicate > 0

        # All expected targets and pod identities must be covered at the planned sampling slots.
        interval = budgets["resource_sample_interval_s"]
        slots = math.floor(duration / interval) + 1
        allocations = []
        for target in request["resource_targets"]:
            samples = sorted(
                [s for s in evidence["resources"] if s["target"] == target], key=lambda s: s["t_s"]
            )
            if not samples:
                raise ValueError("Missing resource target: " + target)
            seen, times, integral = set(), [], 0.0
            restart_counts = dict(evidence.get("restart_baselines", {}).get(target, {}))
            for count in restart_counts.values():
                if type(count) is not int or count < 0:
                    raise ValueError("Invalid restart baseline")
            for index, sample in enumerate(samples):
                timestamp = number(sample["t_s"], "resource timestamp")
                if timestamp > duration + interval / 2:
                    raise ValueError("Resource sample outside measurement")
                slot = round(timestamp / interval)
                if slot in seen or abs(timestamp - slot * interval) > interval / 2:
                    raise ValueError("Duplicate/invalid resource sample slot")
                seen.add(slot)
                expected_pods, observed = sample["expected_pod_uids"], sample["pods"]
                if not expected_pods or len(expected_pods) != len(set(expected_pods)):
                    raise ValueError("Expected resource pod identity inventory absent")
                covered = set(observed) == set(expected_pods)
                worker_allocation = 0.0
                for uid, values in observed.items():
                    number(values["cpu_cores"], "CPU usage")
                    number(values["memory_bytes"], "memory usage")
                    count = values.get("restart_count", 0)
                    previous_count = restart_counts.get(uid, 0)
                    if type(count) is not int or count < previous_count:
                        raise ValueError("Invalid or regressed container restart counter")
                    if count > previous_count:
                        raise ValueError("An observed container restarted during the capture")
                    restart_counts[uid] = count
                    allocated = number(values["requested_vcpu"], "pod CPU allocation")
                    if type(values["benchmark_worker"]) is not bool:
                        raise ValueError("Explicit benchmark-worker identity is required")
                    if values["benchmark_worker"]:
                        worker_allocation += allocated
                if not math.isclose(worker_allocation, sample["allocated_vcpu"]):
                    raise ValueError("Worker allocation does not reconcile with pod inventory")
                if covered:
                    times.append(timestamp)
                number(sample["allocated_vcpu"], "allocated CPU")
                if index:
                    previous = samples[index - 1]
                    integral += previous["allocated_vcpu"] * (
                        min(duration, timestamp) - min(duration, previous["t_s"])
                    )
            coverage = len(times) / slots
            gaps = [b - a for a, b in zip([0, *times], [*times, duration], strict=True)]
            check(
                target + "_resource_coverage",
                coverage >= budgets["resource_sample_coverage_fraction"],
            )
            check(target + "_resource_gap", max(gaps) <= budgets["maximum_relevant_resource_gap_s"])
            allocations.append(integral)
        metrics["replica_vcpu_seconds"] = sum(allocations)

        if expected["data"]:
            trajectory = evidence["backlog"]
            times = [number(r["t_s"], "backlog timestamp") for r in trajectory]
            values = [number(r["unfinished"], "unfinished IDs") for r in trajectory]
            if (
                len(times) < 3
                or times != sorted(set(times))
                or times[0] != 0
                or times[-1] != duration
            ):
                raise ValueError("Backlog trajectory does not cover the measurement")
            if max(b - a for a, b in pairwise(times)) > interval * 2:
                raise ValueError("Backlog trajectory has missing intervals")
            check(
                "backlog_growth",
                values[-1] - values[0] <= max(5, math.ceil(0.001 * expected["data"])),
            )
            points = [(t, v) for t, v in zip(times, values, strict=True) if t >= duration - 300]
            if duration < 300 or len(points) < 3:
                raise ValueError("Final-five-minute backlog trend not captured")
            mean_t = sum(t for t, _ in points) / len(points)
            mean_v = sum(v for _, v in points) / len(points)
            slope = sum((t - mean_t) * (v - mean_v) for t, v in points) / sum(
                (t - mean_t) ** 2 for t, _ in points
            )
            metrics["backlog_slope_per_s"] = slope
            check("backlog_trend", slope <= 0.001 * expected["data"] / duration)

        if case["family"] == "e2":
            semantics = evidence["semantics"]
            if {r["protocol"] for r in semantics} != {"opcua", "modbus", "s7"}:
                raise ValueError("Equivalent protocol evidence incomplete")
            for row in semantics:
                for field in ("identity", "unit", "type", "behaviour"):
                    check(
                        "semantic:" + row["protocol"] + ":" + field,
                        row[field + "_expected"] == row[field + "_observed"],
                    )
            before, after = evidence["consumer_before"], evidence["consumer_after"]
            if not before or set(before) != set(after):
                raise ValueError("Missing comparable downstream consumer inventories")
            changes = sum(before[k] != after[k] for k in before)
            for hashes in (before, after):
                if any(
                    not isinstance(value, str)
                    or len(value) != 64
                    or any(c not in "0123456789abcdef" for c in value)
                    for value in hashes.values()
                ):
                    raise ValueError("Invalid consumer code/config content hash")
            metrics["consumer_changes"] = changes
            if case["variant"] == "canonical":
                check("canonical_unchanged_consumers", changes == 0)
            thermal = evidence["thermal"]
            if not thermal:
                raise ValueError("Thermal response evidence absent")
            for response in thermal:
                updates = response["updates"]
                if len({u["source_update_id"] for u in updates}) != len(updates):
                    raise ValueError("Repeated poll is not a distinct thermal source update")
                consecutive, achieved = 0, False
                previous = -1
                for update in updates:
                    elapsed = number(update["elapsed_s"], "thermal elapsed")
                    if elapsed <= previous:
                        raise ValueError("Thermal source updates out of order")
                    previous = elapsed
                    actual = number(update["temperature_c"], "temperature", -273.15)
                    target = number(response["setpoint_c"], "setpoint", -273.15)
                    consecutive = (
                        consecutive + 1
                        if abs(actual - target) <= budgets["thermal_tolerance_c"]
                        else 0
                    )
                    achieved |= (
                        consecutive >= budgets["thermal_distinct_updates"]
                        and elapsed <= budgets["thermal_response_limit_s"]
                    )
                check("thermal:" + response["command_id"], achieved)
        if case["family"] == "waveform" and case["variant"] == "hpa":
            for direction, limit in (
                ("up", "hpa_scale_up_ready_limit_s"),
                ("down", "hpa_scale_down_ready_limit_s"),
            ):
                events = evidence["hpa"][direction]
                if not events:
                    raise ValueError("Missing HPA readiness transition: " + direction)
                for index, event in enumerate(events):
                    desired, ready = event["desired_replicas"], event["ready_replicas"]
                    if (
                        desired != ready
                        or not profile["run_design"]["hpa_min"]
                        <= ready
                        <= profile["run_design"]["hpa_max"]
                    ):
                        raise ValueError("HPA desired/ready evidence mismatch")
                    check(
                        f"hpa_{direction}:{index}",
                        number(event["ready_s"], "ready") - number(event["trigger_s"], "trigger")
                        >= 0
                        and event["ready_s"] - event["trigger_s"] <= profile["run_design"][limit],
                    )
    except (KeyError, TypeError, ValueError, ZeroDivisionError, IndexError) as error:
        problems.append(str(error))
    if problems:
        checks["evidence_complete"] = "unknown"
    valid = not problems and all(
        v == "pass"
        for k, v in checks.items()
        if k.endswith("id_accounting")
        or "resource_" in k
        or k in {"warmup_window", "measurement_window", "drain_window", "write_safety"}
    )
    return {
        "schema_version": "1.0",
        "case_id": request["case"]["id"],
        "validity": "valid" if valid else "invalid",
        "acceptance": "unknown"
        if problems
        else "pass"
        if checks and all(v == "pass" for v in checks.values())
        else "fail",
        "checks": checks,
        "problems": problems,
        "metrics": metrics,
        "scope": request["scope"],
        "scientific_effect": "not_established_by_a_single_run",
    }

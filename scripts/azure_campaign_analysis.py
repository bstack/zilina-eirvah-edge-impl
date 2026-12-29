"""Paired run-level campaign effects. Incomplete/censored comparisons remain unknown."""

from __future__ import annotations

import random
from statistics import mean


def interval(values, seed, repetitions):
    rng = random.Random(seed)
    estimates = sorted(mean(rng.choices(values, k=len(values))) for _ in range(repetitions))
    return [
        estimates[int(0.025 * repetitions)],
        estimates[min(repetitions - 1, int(0.975 * repetitions))],
    ]


def analyse(cases, results, profile, analysis):
    paired = {r["case_id"]: r for r in results}
    blocks = range(1, profile["run_design"]["paired_blocks_proposed"] + 1)
    effects = profile["proposed_effects"]
    report = {
        "scope": "paired_run_level",
        "effects": {},
        "notes": [
            "A usable experiment can show no improvement. Missing evidence is not a negative result.",
            "Capacity at a passing highest tested rate is right-censored; four rates may not bracket capacity.",
            "Source-addition effort is descriptive evidence from one task per variant, not replicated developer trials.",
        ],
    }
    if (
        not analysis.get("approved_before_collection")
        or analysis.get("method") != "paired_percentile_bootstrap"
        or analysis.get("confidence") != 0.95
        or type(analysis.get("resamples")) is not int
        or analysis["resamples"] < 10000
        or type(analysis.get("seed")) is not int
    ):
        report["status"] = "unknown"
        report["reason"] = "Approved analysis contract missing/unsupported"
        return report

    def find(block, family, variant, workload=None):
        rows = [
            c
            for c in cases
            if c["block"] == block
            and c["family"] == family
            and c["variant"] == variant
            and (workload is None or c["workload"] == workload)
        ]
        if not rows or any(
            c["id"] not in paired or paired[c["id"]]["validity"] != "valid" for c in rows
        ):
            raise ValueError("Missing/invalid paired run")
        return [(c, paired[c["id"]]) for c in rows]

    def effect(name, values, threshold, upper=False):
        bounds = interval(values, analysis["seed"], analysis["resamples"])
        point = mean(values)
        supported = (
            point <= threshold and bounds[1] < 0 if upper else point >= threshold and bounds[0] > 0
        )
        report["effects"][name] = {
            "status": "supported" if supported else "not_supported",
            "paired_effects": values,
            "mean_effect": point,
            "confidence_interval_95": bounds,
            "threshold": threshold,
        }

    ratios, isolation, compute, penalty, consumer_changes = [], [], [], [], []
    capacity_error = None
    for block in blocks:
        try:
            capacities = []
            for variant in ("one", "three"):
                rows = sorted(find(block, "fixed", variant), key=lambda x: x[0]["rate"])
                verdicts = [r["acceptance"] == "pass" for _, r in rows]
                if verdicts[-1] or not any(verdicts) or verdicts != sorted(verdicts, reverse=True):
                    raise ValueError(
                        "Capacity unbracketed/nonmonotonic; add prospectively agreed rates"
                    )
                capacities.append(max(c["rate"] for c, r in rows if r["acceptance"] == "pass"))
            ratios.append(capacities[1] / capacities[0] - 1)
        except ValueError as error:
            capacity_error = str(error)
        try:
            shared = find(block, "isolation", "shared")[0][1]["metrics"]["command_processing_p95_s"]
            separate = find(block, "isolation", "separate")[0][1]["metrics"][
                "command_processing_p95_s"
            ]
            isolation.append(1 - separate / shared)
            fixed = find(block, "waveform", "three")[0][1]["metrics"]
            hpa = find(block, "waveform", "hpa")[0][1]["metrics"]
            compute.append(1 - hpa["replica_vcpu_seconds"] / fixed["replica_vcpu_seconds"])
            penalty.append(hpa["protected_command_p95_s"] / fixed["protected_command_p95_s"] - 1)
            for variant in ("canonical", "source_specific"):
                find(block, "e2", variant, "before")
                after = find(block, "e2", variant, "after")[0][1]
                if any(
                    value != "pass"
                    for name, value in after["checks"].items()
                    if name.startswith("semantic:")
                ):
                    raise ValueError(
                        "Semantic equivalence failed; consumer-stability benefit is not established"
                    )
                consumer_changes.append((variant, after["metrics"]["consumer_changes"]))
        except (KeyError, TypeError, ValueError, ZeroDivisionError):
            continue
    count = len(list(blocks))
    if len(ratios) == count:
        effect(
            "fixed_three_vs_one_capacity",
            ratios,
            effects["fixed_three_vs_one_capacity_ratio_min"] - 1,
        )
    else:
        report["effects"]["fixed_three_vs_one_capacity"] = {
            "status": "unknown",
            "reason": capacity_error,
        }
    for name, values, threshold in (
        (
            "isolation",
            isolation,
            effects["isolation_command_processing_p95_reduction_fraction_min"],
        ),
        (
            "hpa_compute_saving",
            compute,
            effects["hpa_compute_integral_reduction_vs_fixed_three_min"],
        ),
    ):
        if len(values) == count:
            effect(name, values, threshold)
        else:
            report["effects"][name] = {
                "status": "unknown",
                "reason": "Incomplete paired run metrics",
            }
    report["effects"]["hpa_latency_penalty"] = (
        {
            "status": "within_budget"
            if mean(penalty) <= effects["hpa_p95_relative_penalty_max"]
            else "exceeded",
            "paired_penalties": penalty,
            "mean_penalty": mean(penalty),
        }
        if len(penalty) == count
        else {"status": "unknown"}
    )
    report["effects"]["e2_consumer_stability"] = (
        {
            "status": "supported"
            if all(
                changes == 0 if variant == "canonical" else changes >= 1
                for variant, changes in consumer_changes
            )
            else "not_supported",
            "observations": consumer_changes,
        }
        if len(consumer_changes) == 2 * count
        else {"status": "unknown"}
    )
    report["status"] = (
        "unknown"
        if any(r["status"] == "unknown" for r in report["effects"].values())
        else "evaluated"
    )
    return report

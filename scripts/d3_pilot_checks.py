"""Bounded pilot accounting and a verified private filesystem export."""

from __future__ import annotations

import hashlib
import json
import math
import shutil
from itertools import pairwise
from pathlib import Path
from statistics import quantiles


def assess(report: dict, resources: list[dict], profile: dict) -> dict:
    rows = [r for r in report.get("commands", []) if r.get("phase") == "workload"]
    published = [r for r in rows if "published_ns" in r]
    completed = [r for r in published if r.get("result", {}).get("decision") == "approve"]
    scheduled = report.get("scheduled_commands", 0)
    identities = [r["command"]["correlation_id"] for r in rows]
    offered = len(published) / scheduled if scheduled else 0
    completion = len(completed) / len(published) if published else 0
    latencies = [r["latency_s"] for r in completed if r.get("latency_s") is not None]
    p95 = quantiles(latencies, n=100, method="inclusive")[94] if len(latencies) >= 2 else None
    outcomes = {
        r["command"]["correlation_id"]: r.get("result", {}).get("decision", "unresolved")
        for r in rows
    }
    accounting = (
        scheduled > 0 and len(identities) == len(set(identities)) and len(outcomes) == len(rows)
    )
    start, end = report.get("measurement_start_ns"), report.get("measurement_end_ns")
    resource_checks = []
    for binding in report.get("bindings", {}).values():
        samples = [
            r
            for r in resources
            if r.get("binding") == binding
            and start is not None
            and end is not None
            and start <= r.get("host_monotonic_ns", -1) <= end
        ]
        good = [
            r
            for r in samples
            if r.get("status") == "ok" and not r.get("missing_pods") and r.get("values")
        ]
        points = (
            [start, *sorted(r["host_monotonic_ns"] for r in good), end]
            if start is not None and end is not None
            else []
        )
        gap = max(((b - a) / 1e9 for a, b in pairwise(points)), default=math.inf)
        duration = (end - start) / 1e9 if start is not None and end is not None else 0
        expected = max(1, math.floor(duration / profile["sample_interval_s"]))
        coverage = min(1.0, len(good) / expected)
        resource_checks.append(
            {
                "binding": binding,
                "good_samples": len(good),
                "coverage": coverage,
                "maximum_gap_s": gap if math.isfinite(gap) else None,
                "status": "pass"
                if coverage >= profile["minimum_resource_coverage"]
                and gap <= profile["maximum_resource_gap_s"]
                else "unknown",
            }
        )
    verdicts = [c["status"] for c in report.get("checks", [])]
    functional = (
        "fail"
        if "fail" in verdicts
        else "pass"
        if verdicts
        and all(v == "pass" for v in verdicts)
        and report.get("parked")
        and not report.get("error_type")
        else "unknown"
    )
    measurement = (
        "pass"
        if accounting
        and offered >= profile["minimum_offered_fraction"]
        and resource_checks
        and all(r["status"] == "pass" for r in resource_checks)
        and not report.get("capture_errors")
        else "unknown"
    )
    budgets = {
        "offered_fraction": {
            "value": offered,
            "status": "pass" if offered >= profile["minimum_offered_fraction"] else "fail",
        },
        "completion_fraction": {
            "value": completion,
            "status": "pass" if completion >= profile["minimum_completion_fraction"] else "fail",
        },
        "command_p95_s": {
            "value": p95,
            "observations": len(latencies),
            "status": "unknown"
            if p95 is None
            else "pass"
            if p95 <= profile["command_p95_budget_s"]
            else "fail",
        },
    }
    return {
        "scope": "selected functional pilot only; whole-study E0/E1/E2/E3 not assessed",
        "functional": functional,
        "measurement": measurement,
        "accounting": {
            "scheduled": scheduled,
            "attempts": len(rows),
            "published": len(published),
            "completed": len(completed),
            "outcomes": outcomes,
            "unique_ids": accounting,
        },
        "resources": resource_checks,
        "budgets": budgets,
        "p95_note": "Descriptive pilot estimate; no precision or main-study hypothesis claim",
        "status": "pass"
        if functional == measurement == "pass"
        else "fail"
        if functional == "fail"
        else "unknown",
    }


def export_bundle(source: Path, destination: Path) -> dict:
    source, destination = source.resolve(), destination.resolve()
    if destination == source or source in destination.parents or destination in source.parents:
        raise ValueError("Export must be separate from the run directory")
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.mkdir(mode=0o700, exist_ok=False)
    manifest = []
    for path in sorted(source.rglob("*")):
        if path.is_symlink():
            raise ValueError("Refusing symlinks in an evidence bundle")
        if not path.is_file():
            continue
        relative = path.relative_to(source)
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)
        expected = hashlib.sha256(path.read_bytes()).hexdigest()
        if hashlib.sha256(target.read_bytes()).hexdigest() != expected:
            raise ValueError("Evidence export checksum mismatch")
        manifest.append({"file": str(relative), "sha256": expected, "bytes": path.stat().st_size})
    receipt = {
        "status": "verified_copy",
        "files": manifest,
        "destination": str(destination),
        "durability": "Operator must verify destination is outside disposable VMs; hashes prove copying only",
    }
    (destination / "export-manifest.json").write_text(json.dumps(receipt, indent=2) + "\n")
    return receipt

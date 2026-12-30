"""Offline memory stress probe, never experiment evidence or a network/cluster runner.

Uses saved row shapes, production schedules/JSON I/O/evaluator and independent
records. Run capture and evaluation in separate bounded Linux containers.
No timings here measure industrial throughput or deployment performance.
"""

from __future__ import annotations

import argparse
import asyncio
import copy
import json
import time
from pathlib import Path

from azure_campaign import digest, read, write
from azure_campaign_checks import assess
from azure_capture import MAX_IN_FLIGHT, schedules


def snapshot(phase):
    import resource  # Linux RSS units; run this probe in the documented local container.

    result = {
        "phase": phase,
        "process_peak_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
    }
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            result["process_current_bytes"] = int(line.split()[1]) * 1024
    for name in ("memory.current", "memory.peak", "memory.max", "memory.events"):
        path = Path("/sys/fs/cgroup") / name
        if path.exists():
            result[name] = path.read_text().strip()
    print(json.dumps(result), flush=True)
    return result


def clone_row(template, index, scheduled):
    row = copy.deepcopy(template)
    row.update(
        id=f"{index:026X}",
        scheduled_s=scheduled,
        submitted_s=scheduled + 0.001,
        completed_s=scheduled + 0.2,
    )
    if "worker" in row:
        # Reply headers create independent worker strings for each response.
        row["worker"] = row["worker"].encode().decode()
    if "native_input" in row:
        native = row["native_input"]
        native["observed_at"] = f"2026-01-01T00:00:00.{index % 1000000:06d}+00:00"
        native["protocol"] = ("opcua", "modbus", "s7")[index % 3]
        # Native reads decode fresh float objects, unlike deepcopy of immutable floats.
        native["native_values"] = {
            key: float(str(value)) if isinstance(value, float) else value
            for key, value in native["native_values"].items()
        }
    if row["flow"] == "command":
        row["acknowledgement"]["correlation_id"] = row["id"]
    return row


def prepare(seed, count, family):
    request = read(seed / "request.json")
    profile = read(seed.parent / "engineering-profile.json")
    evidence = read(seed / "capture" / "evidence.json")
    templates = {
        flow: next(r for r in evidence["requests"] if r["flow"] == flow)
        for flow in ("data", "command")
    }
    if family == "fixed":
        templates["data"].pop("native_input", None)
    request.update(
        warmup_s=120,
        measurement_s=600,
        drain_s=180,
        command_rate_per_s=1,
        expected_counts={"data": count - 600, "command": 600},
    )
    request["case"].update(
        family=family,
        variant="canonical" if family == "e2" else "one",
        segments=[{"seconds": 600, "rate": (count - 600) / 600}],
    )
    request["profile_sha256"] = digest(profile)
    request["request_sha256"] = digest({k: v for k, v in request.items() if k != "request_sha256"})
    evidence.update(
        request_sha256=request["request_sha256"],
        requests=[],
        native_journal=[],
        backlog=[{"t_s": t, "unfinished": 0} for t in range(0, 601, 5)],
        window={"warmup_s": 120, "measurement_s": 600, "drain_s": 180, "clock": "driver_monotonic"},
    )
    samples = {
        target: next(s for s in evidence["resources"] if s["target"] == target)
        for target in request["resource_targets"]
    }
    evidence["resources"] = []
    for sample in samples.values():
        for t in range(0, 601, 5):
            row = copy.deepcopy(sample)
            row["t_s"] = t
            evidence["resources"].append(row)
    return request, profile, evidence, templates


async def capture(args):
    request, profile, evidence, templates = prepare(args.seed, args.count, args.family)
    jobs = schedules(request, 600)
    assert len(jobs) == args.count, "Probe schedule must match the requested guard boundary"
    warm_jobs = schedules(request, 120)
    warm = [clone_row(templates[flow], i + 2000000, t) for i, (t, flow) in enumerate(warm_jobs)]
    # Round up the warmup reserve to 200,000 at the million-record boundary.
    while len(warm) < (args.count + 4) // 5:
        warm.append(clone_row(templates["data"], len(warm) + 2000000, 0.0))
    rows = evidence["requests"]
    for i, (t, flow) in enumerate(jobs):
        row = clone_row(templates[flow], i, t)
        rows.append(row)
        if flow == "command":
            evidence["native_journal"].append(
                {
                    "effect_id": f"effect-{i}",
                    "command_id": row["id"],
                    "authorized": True,
                    "native_action": "device_acknowledged",
                }
            )

    # Conservative simultaneous task/future and 4 KiB serialized payload reserve.
    # Not live client sockets: network is disabled for this software memory probe.
    async def pending(payload, reply):
        await reply
        return len(payload)

    replies = [asyncio.get_running_loop().create_future() for _ in range(MAX_IN_FLIGHT)]
    tasks = [asyncio.create_task(pending(bytes(bytearray(4096)), reply)) for reply in replies]
    await asyncio.sleep(0)
    phases = [snapshot("capture_rows_warmup_schedule_pending")]
    write(args.output / "warmup.json", warm)
    phases.append(snapshot("warmup_json_written"))
    write(args.output / "evidence.json", evidence)
    phases.append(snapshot("capture_evidence_json_written"))
    # Keep schedules, warmup and task reserve alive through serialization (overlap bound).
    assert len(warm) >= len(warm_jobs) and len(jobs) == len(rows)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    write(args.output / "request.json", request)
    write(args.output / "profile.json", profile)
    return {
        "scope": "offline_memory_only",
        "phase": "capture",
        "family": args.family,
        "measured_records": len(rows),
        "warmup_records": len(warm),
        "pending_task_reserve": MAX_IN_FLIGHT,
        "payload_reserve_per_task_bytes": 4096,
        "phases": phases,
    }


def evaluate(args):
    request, profile = read(args.output / "request.json"), read(args.output / "profile.json")
    evidence = read(args.output / "evidence.json")
    phases = [snapshot("evaluation_json_loaded")]
    start = time.monotonic()
    result = assess(request, evidence, profile)
    phases.append(snapshot("evaluation_complete"))
    if result["validity"] != "valid":
        raise ValueError(f"Probe did not exercise a complete valid evaluator path: {result}")
    record_count = len(evidence["requests"])
    del evidence
    phases.append(snapshot("evaluation_raw_evidence_released"))
    return {
        "scope": "offline_memory_only",
        "phase": "evaluation",
        "family": args.family,
        "measured_records": record_count,
        "phases": phases,
        "evaluation_seconds": time.monotonic() - start,
        "software_fixture_validity": result["validity"],
        "not_scientific_evidence": True,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase", choices=("capture", "evaluation"), required=True)
    parser.add_argument("--family", choices=("fixed", "e2"), required=True)
    parser.add_argument("--seed", type=Path, required=True)
    parser.add_argument("--count", type=int, default=1000000)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    if not 1000 <= args.count <= 1000000:
        parser.error("count must be between 1000 and 1000000")
    args.output.mkdir(parents=True, exist_ok=True)
    report = args.output / f"{args.phase}-memory.json"
    if report.exists() or (args.phase == "capture" and (args.output / "evidence.json").exists()):
        parser.error("refusing to overwrite an existing probe")
    result = asyncio.run(capture(args)) if args.phase == "capture" else evaluate(args)
    write(report, result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

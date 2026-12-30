"""Bounded D3 functional pilot. Planning never contacts a cluster."""

from __future__ import annotations

import argparse
import asyncio
import base64
import hashlib
import json
import math
import os
import subprocess
import sys
import time
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit, urlunsplit

from control import build_command, send
from d3_pilot_checks import assess, export_bundle
from d3_pilot_resources import PilotSampler as Sampler
from deployment_timing import ClockCapture
from deployment_topology import load_config
from e0_capture import Cluster, native_matches, validate_fence
from observation_freshness import capture as capture_freshness
from pydantic import BaseModel, ConfigDict, Field
from scenario import port_forward
from scenario_deployment import OWNER, validate_cluster
from two_cluster_deployment import DEFAULT_CONFIG
from two_cluster_deployment import OWNER as LOCAL_OWNER
from two_cluster_deployment import load as load_local
from two_cluster_rehearsal import tls_check, warmer

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "config/experiments/d3-pilot.json"
ACTORS = [
    "decision-agent-stub",
    "amqp-actuation-event-subscriber",
    "actuation-control-orchestrator",
    "actuation-event-validator",
    "actuation-signal-publisher",
]
CLOUD = set(ACTORS[1:4])


class Profile(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    schema_version: Literal["1.0"] = "1.0"
    scope: Literal["d3_functional_pilot"] = "d3_functional_pilot"
    workload_seconds: int = Field(default=30, ge=10, le=120)
    command_rate_hz: float = Field(default=1, gt=0, le=2)
    arrival_window_s: int = Field(default=5, ge=3, le=15)
    sample_interval_s: float = Field(default=5, ge=2, le=10)
    max_seconds: int = Field(default=600, ge=180, le=1200)
    command_p95_budget_s: float = Field(default=1, gt=0, le=10)
    minimum_completion_fraction: float = Field(default=0.99, gt=0, le=1)
    minimum_offered_fraction: float = Field(default=0.98, gt=0, le=1)
    minimum_resource_coverage: float = Field(default=0.95, gt=0, le=1)
    maximum_resource_gap_s: float = Field(default=15, gt=0, le=60)


def configuration(local: bool) -> dict:
    if local:
        raw = load_local(DEFAULT_CONFIG)
        bindings = {z: {k: raw[z][k] for k in ("context", "namespace")} for z in ("edge", "cloud")}
        return {"scope": "local_rehearsal", "bindings": bindings}
    cfg = load_config(ROOT / "config/deployments/azure/d3.json")
    expected = {
        z: {"context": "eirvah-d3-" + z, "namespace": "eirvah-d3-" + z} for z in ("edge", "cloud")
    }
    if (
        cfg["scenario"] != "D3"
        or cfg["bindings"] != expected
        or cfg["authority"] != "cloud"
        or cfg["monitoring"] != "cloud"
    ):
        raise ValueError("Only the selected D3 realization is supported")
    return {**cfg, "scope": "azure_d3_pilot"}


def validate_target(cfg: dict, zone: str, server: str, nodes: list[dict], namespace: dict) -> None:
    if cfg["scope"] == "local_rehearsal":
        expected = "eirvah-link-" + zone + "-control-plane"
        if (
            len(nodes) != 1
            or nodes[0]["metadata"]["name"] != expected
            or nodes[0]["metadata"].get("labels", {}).get("eirvah.uniza/purpose") != LOCAL_OWNER
        ):
            raise ValueError("Local rehearsal is restricted to the owned two-cluster fixture")
        if not server.startswith("https://127.0.0.1:"):
            raise ValueError("Local rehearsal requires a loopback kind API")
        purpose = LOCAL_OWNER
    else:
        validate_cluster(cfg, zone, server, nodes)
        purpose = OWNER
    labels = namespace["metadata"].get("labels", {})
    if (
        namespace["metadata"]["name"] != cfg["bindings"][zone]["namespace"]
        or labels.get("eirvah.uniza/purpose") != purpose
    ):
        raise ValueError("Refusing a namespace outside the selected owned fixture")
    if purpose == OWNER and labels.get("eirvah.uniza/scenario") != "D3":
        raise ValueError("Namespace is not owned by D3")


def wait_decision_agent_ready(cluster: Cluster, timeout_s: float = 90) -> dict:
    """Read-only startup gate, bound to one stable current container, not pod availability."""
    deadline = time.monotonic() + timeout_s
    previous, stable = None, 0
    while time.monotonic() < deadline:
        try:

            def run(*args):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Decision-agent startup gate timed out")
                return cluster.run(*args, timeout=min(15, remaining))

            pods = json.loads(
                run("get", "pods", "-l", "app.kubernetes.io/name=decision-agent-stub", "-o", "json")
            )["items"]
            if len(pods) != 1 or pods[0]["metadata"].get("deletionTimestamp"):
                raise ValueError("Exactly one nonterminating decision agent is required")
            pod = pods[0]
            statuses = pod.get("status", {}).get("containerStatuses", [])
            current = next(c for c in statuses if c["name"] == "decision-agent-stub")
            if pod["status"].get("phase") != "Running" or current.get("ready") is not True:
                raise ValueError("Decision-agent container is not ready")
            started = current["state"]["running"]["startedAt"]
            began = datetime.fromisoformat(started)
            if began.tzinfo is None:
                raise ValueError("Container startup time has no timezone")
            identity = (
                pod["metadata"]["uid"],
                current["containerID"],
                current["restartCount"],
                started,
            )
            logs = run(
                "logs",
                pod["metadata"]["name"],
                "-c",
                "decision-agent-stub",
                "--previous=false",
                "--since-time=" + started,
            )
            ready_at = None
            for line in logs.splitlines():
                try:
                    event = json.loads(line)
                    if not isinstance(event, dict) or event.get("event") != "decision_agent_ready":
                        continue
                    observed = datetime.fromisoformat(event["timestamp"])
                    if observed.tzinfo is not None and observed >= began:
                        ready_at = event["timestamp"]
                except (ValueError, KeyError, TypeError):
                    continue
            if ready_at is None:
                raise ValueError("Current container has no broker-ready event")
            stable = stable + 1 if identity == previous else 1
            previous = identity
            if stable >= 2:
                return {
                    "status": "pass",
                    "pod": pod["metadata"]["name"],
                    "pod_uid": identity[0],
                    "container_id": identity[1],
                    "restart_count": identity[2],
                    "container_started_at": started,
                    "ready_event_at": ready_at,
                    "stable_observations": stable,
                    "log_sha256": hashlib.sha256(logs.encode()).hexdigest(),
                }
        except (
            ValueError,
            KeyError,
            TypeError,
            StopIteration,
            OSError,
            subprocess.SubprocessError,
        ):
            previous, stable = None, 0
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(2, remaining))
    raise TimeoutError(
        "Decision agent did not establish stable broker-ready startup within the limit"
    )


def preflight(cfg: dict) -> dict:
    records = {}
    for zone, binding in cfg["bindings"].items():
        cluster = Cluster(**binding)
        server = cluster.run(
            "config", "view", "--minify", "-o", "jsonpath={.clusters[0].cluster.server}"
        )
        nodes = json.loads(cluster.run("get", "nodes", "-o", "json"))["items"]
        ns = json.loads(cluster.run("get", "namespace", binding["namespace"], "-o", "json"))
        validate_target(cfg, zone, server, nodes, ns)
        deployments = json.loads(cluster.run("get", "deployments", "-o", "json"))["items"]
        if not deployments or any(
            d.get("status", {}).get("availableReplicas", 0) != d["spec"].get("replicas", 1)
            for d in deployments
        ):
            raise ValueError("Every selected deployment must be available")
        if cfg["scope"] != "local_rehearsal":
            if any(
                d["metadata"].get("labels", {}).get("eirvah.uniza/purpose") != OWNER
                for d in deployments
            ):
                raise ValueError("Deployment ownership mismatch")
            if any(
                "@sha256:" not in c["image"]
                for d in deployments
                for c in d["spec"]["template"]["spec"]["containers"]
            ):
                raise ValueError("D3 requires immutable application/broker/monitoring images")
        records[zone] = {
            "server": server,
            "namespace_uid": ns["metadata"]["uid"],
            "nodes": [{"name": n["metadata"]["name"], "uid": n["metadata"]["uid"]} for n in nodes],
            "deployments": [
                {"name": d["metadata"]["name"], "replicas": d["spec"].get("replicas", 1)}
                for d in deployments
            ],
        }
    records["edge"]["decision_agent_startup"] = wait_decision_agent_ready(
        Cluster(**cfg["bindings"]["edge"])
    )
    return records


def save(output: Path, report: dict) -> None:
    (output / "report.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")


def require(report: dict, name: str, good: bool, evidence: Any) -> None:
    report["checks"].append(
        {"check": name, "status": "pass" if good else "fail", "evidence": evidence}
    )
    print(name + ": " + ("pass" if good else "FAIL"), flush=True)
    if not good:
        raise RuntimeError("Selected pilot check failed")


def append_command(output: Path, event: dict) -> None:
    with (output / "commands.jsonl").open("a", encoding="utf-8") as journal:
        journal.write(json.dumps(event, allow_nan=False) + "\n")


async def command(
    edge: Cluster,
    amqp: str,
    report: dict,
    output: Path,
    target: str,
    action: str,
    value: Any = None,
    *,
    expected: str = "approve",
    phase: str = "functional",
    original: Any = None,
) -> dict:
    request = original if original is not None else build_command(target, action, value)
    row = {
        "command": request.model_dump(mode="json"),
        "phase": phase,
        "attempt_ns": time.perf_counter_ns(),
        "expected": expected,
    }
    report["commands"].append(row)
    append_command(output, {"event": "attempt", **row})

    def trace(event: str) -> None:
        row[event + "_ns"] = time.perf_counter_ns()
        append_command(
            output,
            {
                "event": event,
                "command_id": request.correlation_id,
                "monotonic_ns": row[event + "_ns"],
            },
        )

    try:
        async with asyncio.timeout(18):
            row["result"] = await send(request, amqp, trace=trace)
        row["latency_s"] = (row["result_ns"] - row["submitting_ns"]) / 1e9
        if phase != "workload":
            row["native"] = await asyncio.to_thread(edge.native, target)
            good = row["result"].get("decision") == expected and (
                expected != "approve" or native_matches(row["command"], row["native"])
            )
            require(
                report,
                target + " " + action,
                good,
                {"id": request.correlation_id, "decision": row["result"].get("decision")},
            )
    except (TimeoutError, OSError) as exc:
        row["error_type"] = type(exc).__name__
        row.setdefault("result", {"decision": "unresolved"})
        if phase != "workload":
            raise
    finally:
        append_command(output, {"event": "outcome", **row})
    return row


def available_bottle(before: int, feedback: list[int]) -> int | None:
    current, rejected = feedback[5], feedback[11]
    return current if current and current != before and current != rejected else None


async def workload(edge, amqp, report, output, profile):
    """Schedule independently of reply latency; retain every attempted command."""
    report["scheduled_commands"] = math.ceil(profile.workload_seconds * profile.command_rate_hz)
    report["measurement_start_ns"] = time.perf_counter_ns()
    start = time.perf_counter()
    pending = set()
    tasks = []

    async def dispatch(index):
        row = await command(
            edge,
            amqp,
            report,
            output,
            "capper",
            "speed",
            1000 if index % 2 else 1200,
            phase="workload",
        )
        row["scheduled_offset_s"] = index / profile.command_rate_hz

    try:
        for index in range(report["scheduled_commands"]):
            await asyncio.sleep(
                max(0, start + index / profile.command_rate_hz - time.perf_counter())
            )
            if time.perf_counter() - start >= profile.workload_seconds:
                break
            if len(pending) >= 40:
                report.setdefault("workload_skipped", []).append(index)
                continue
            task = asyncio.create_task(dispatch(index))
            tasks.append(task)
            pending.add(task)
            task.add_done_callback(pending.discard)
        await asyncio.sleep(max(0, start + profile.workload_seconds - time.perf_counter()))
        report["measurement_end_ns"] = time.perf_counter_ns()
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def exercise(edge: Cluster, amqp: str, report: dict, output: Path, profile: Profile) -> None:
    from eirvah_contracts.actuation import ActuationRequest

    now = datetime.now(UTC).isoformat()
    await command(edge, amqp, report, output, "conveyor", "stop")
    for target, index in (("conveyor", 4), ("capper", 1)):
        state = await asyncio.to_thread(edge.native, target)
        if state["feedback"][index]:
            await command(edge, amqp, report, output, target, "reset")
    await command(edge, amqp, report, output, "temperature", "set", 24.0)
    await command(edge, amqp, report, output, "filler", "close")
    await command(edge, amqp, report, output, "filler", "open")
    await command(edge, amqp, report, output, "capper", "speed", 1200)
    await command(edge, amqp, report, output, "capper", "start")
    first = await command(edge, amqp, report, output, "capper", "speed", 1100)
    await command(
        edge,
        amqp,
        report,
        output,
        "capper",
        "speed",
        original=ActuationRequest.model_validate(first["command"]),
    )
    before = await asyncio.to_thread(edge.native, "capper")
    await command(edge, amqp, report, output, "capper", "speed", 2000, expected="reject")
    after = await asyncio.to_thread(edge.native, "capper")
    require(report, "invalid command leaves capper unchanged", before == after, after)
    await command(edge, amqp, report, output, "conveyor", "speed", 0.4)
    await command(edge, amqp, report, output, "conveyor", "start")
    baseline = (await asyncio.to_thread(edge.native, "conveyor"))["feedback"][5]
    async with asyncio.timeout(15):
        while True:
            state = await asyncio.to_thread(edge.native, "conveyor")
            selected = available_bottle(baseline, state["feedback"])
            if selected is not None:
                break
            await asyncio.sleep(0.2)
    report["selected_bottle"] = {
        "value": selected,
        "boundary": "new native bottle in rejection window; no passing-inspection claim",
        "native": state,
    }
    await command(edge, amqp, report, output, "conveyor", "stop")
    await command(edge, amqp, report, output, "reject", "reject", selected)
    await command(edge, amqp, report, output, "conveyor", "stop")
    for speed, temperature in ((0.8, 26.0), (0.4, 22.0)):
        await command(edge, amqp, report, output, "conveyor", "speed", speed)
        await command(edge, amqp, report, output, "conveyor", "start")
        await asyncio.sleep(0.75)
        start = time.perf_counter()
        before = await asyncio.to_thread(edge.native, "conveyor")
        await asyncio.sleep(profile.arrival_window_s)
        after = await asyncio.to_thread(edge.native, "conveyor")
        elapsed = time.perf_counter() - start
        count = (after["feedback"][5] - before["feedback"][5]) % 65535
        expected = elapsed * speed / 0.25
        sample = {
            "speed_m_s": speed,
            "elapsed_s": elapsed,
            "bottles": count,
            "expected_bottles": expected,
            "tolerance_bottles": 2,
        }
        require(
            report,
            "arrival rate " + str(speed),
            abs(count - expected) <= 2 and after["feedback"][4] == 0,
            sample,
        )
        readings = []
        await warmer(edge.native_ports["opcua-simulator"], temperature, samples=readings)
        require(
            report,
            "automatic warmer " + str(temperature),
            bool(readings),
            {
                "samples": readings,
                "scope": "60-second engineering check; repeated polls are not distinct-source-update evidence",
            },
        )
    logs = await asyncio.to_thread(
        edge.run, "logs", "deployment/decision-agent-stub", "--since-time=" + now
    )
    confirmed = [
        json.loads(line)
        for line in logs.splitlines()
        if '"automatic_rejection_outcome"' in line and '"confirmed"' in line
    ]
    require(report, "automatic rejection confirmed", bool(confirmed), confirmed)
    await command(edge, amqp, report, output, "conveyor", "stop")
    await asyncio.sleep(0.75)
    before = await asyncio.to_thread(edge.native, "conveyor")
    await asyncio.sleep(2)
    after = await asyncio.to_thread(edge.native, "conveyor")
    require(
        report,
        "stopped conveyor has no arrivals",
        before["feedback"][5] == after["feedback"][5] and after["feedback"][3] == 0,
        {"before": before, "after": after},
    )
    await workload(edge, amqp, report, output, profile)
    require(
        report,
        "generated workload has no explicit invalid outcome",
        all(
            r.get("result", {}).get("decision") != "reject"
            for r in report["commands"]
            if r["phase"] == "workload"
        ),
        {"scheduled": report["scheduled_commands"]},
    )


async def execute(
    cfg: dict, profile: Profile, output: Path, observer_password: str | None = None
) -> dict:
    routing = {name: cfg["bindings"]["cloud"] for name in CLOUD}
    edge = Cluster(**cfg["bindings"]["edge"], components=routing)
    report = {
        "schema_version": "1.0",
        "scope": cfg["scope"],
        "profile": profile.model_dump(),
        "driver_verification": cfg.get("driver_verification"),
        "bindings": cfg["bindings"],
        "checks": [],
        "commands": [],
        "parked": False,
        "capture_errors": [],
        "started_at": datetime.now(UTC).isoformat(),
        "not_run": [
            "formal E1/E2 comparisons",
            "full E0 obligations",
            "broker/host failure campaign",
            "Azure provisioning or teardown",
        ],
    }
    output.mkdir(parents=True, mode=0o700, exist_ok=False)
    save(output, report)
    sampler = None
    clock = None
    starts = {}
    amqp = None
    with ExitStack() as stack:
        try:
            async with asyncio.timeout(profile.max_seconds):
                report["preflight"] = await asyncio.to_thread(preflight, cfg)
                report["inventory_start"] = await asyncio.to_thread(edge.inventory, ACTORS)
                for pod, info in report["inventory_start"]["pods"].items():
                    starts[pod] = await asyncio.to_thread(edge.probe, pod, info["component"], 0)
                report["journal_starts"] = starts
                source = next(
                    v
                    for v in report["inventory_start"]["pods"].values()
                    if v["component"] == "actuation-signal-publisher"
                )
                clock = ClockCapture(source)
                await asyncio.to_thread(clock.start)
                sampler = Sampler(
                    output / "resources.jsonl",
                    list(cfg["bindings"].values()),
                    output / "events.jsonl",
                    interval=profile.sample_interval_s,
                )
                sampler.add_process(os.getpid())
                sampler.start()
                for name, port in (
                    ("rabbitmq", 5672),
                    ("opcua-simulator", 4840),
                    ("modbus-simulator", 5020),
                    ("s7-simulator", 102),
                ):
                    edge.native_ports[name] = stack.enter_context(
                        port_forward(edge.prefix, name, port)
                    )
                encoded = await asyncio.to_thread(
                    edge.run,
                    "get",
                    "secret",
                    "actuation-security",
                    "-o",
                    "jsonpath={.data.experiment-amqp-url}",
                )
                parts = urlsplit(base64.b64decode(encoded).decode())
                amqp = urlunsplit(
                    (
                        parts.scheme,
                        parts.netloc.rsplit("@", 1)[0]
                        + f"@127.0.0.1:{edge.native_ports['rabbitmq']}",
                        parts.path,
                        "",
                        "",
                    )
                )
                cloud = Cluster(**cfg["bindings"]["cloud"])
                security = json.loads(
                    await asyncio.to_thread(
                        cloud.run, "get", "secret", "actuation-security", "-o", "json"
                    )
                )["data"]
                local = cfg["scope"] == "local_rehearsal"
                ca = base64.b64decode(security["ca.crt" if local else "server-ca.crt"]).decode()
                host = base64.b64decode(security["tls-host"]).decode() if local else "10.200.0.20"
                tls_port = stack.enter_context(port_forward(cloud.prefix, "rabbitmq-link", 5671))
                tls = await asyncio.to_thread(tls_check, tls_port, host, ca)
                require(
                    report,
                    "TLS trust verified and unknown CA refused",
                    tls["untrusted_ca_refused"],
                    tls,
                )
                password = (
                    base64.b64decode(security["mqtt-observer-password"]).decode()
                    if local
                    else observer_password
                )
                mqtt_port = stack.enter_context(port_forward(cloud.prefix, "mosquitto", 1883))
                report["freshness"] = await capture_freshness(mqtt_port, password)
                require(
                    report,
                    "cloud receives fresh selected MQTT observations",
                    report["freshness"]["status"] == "pass",
                    report["freshness"],
                )
                save(output, report)
                await exercise(edge, amqp, report, output, profile)
        except BaseException as exc:
            report["error_type"] = type(exc).__name__
            report["capture_errors"].append("pilot interrupted: " + type(exc).__name__)
        finally:
            if amqp is not None:
                try:
                    await command(edge, amqp, report, output, "conveyor", "stop", phase="cleanup")
                    await asyncio.sleep(0.75)
                    state = await asyncio.to_thread(edge.native, "conveyor")
                    report["parked"] = state["feedback"][3] == 0 and not state["feedback"][9]
                except BaseException as exc:
                    report["capture_errors"].append("park not confirmed: " + type(exc).__name__)
            if sampler is not None:
                await asyncio.to_thread(sampler.stop)
                report["capture_errors"] += sampler.errors
            if clock is not None:
                report["timing"] = await asyncio.to_thread(clock.stop)
                report["capture_errors"] += report["timing"]["errors"]
            report["journal_segments"] = []
            for pod, info in report.get("inventory_start", {}).get("pods", {}).items():
                try:
                    ended = await asyncio.to_thread(
                        edge.probe, pod, info["component"], starts[pod]["remote"]["record_seq"]
                    )
                    fences = validate_fence(starts[pod], ended)
                    report["journal_segments"].append(
                        {"source": info, "start": starts[pod], "end": ended, "fence_errors": fences}
                    )
                    report["capture_errors"] += fences
                except Exception as exc:
                    report["capture_errors"].append("journal: " + type(exc).__name__)
            if len(report["journal_segments"]) == len(ACTORS):
                trace_rows = [
                    (segment["source"], row)
                    for segment in report["journal_segments"]
                    for row in segment["end"]["remote"]["records"]
                ]
                refused = {
                    r["command"]["correlation_id"]
                    for r in report["commands"]
                    if r["expected"] == "reject"
                }
                bad_writes = [
                    r
                    for source, r in trace_rows
                    if r.get("correlation_id") in refused and r.get("action") == "write_initiated"
                ]
                report["checks"].append(
                    {
                        "check": "refused commands have no writer initiation",
                        "status": "fail" if bad_writes else "pass",
                        "evidence": {"unexpected_initiations": len(bad_writes)},
                    }
                )
                valid = next(
                    (
                        r
                        for r in report["commands"]
                        if r["command"]["target_uns_topic"].endswith(
                            "capper/motor_01/speed_setpoint"
                        )
                        and r["expected"] == "approve"
                    ),
                    None,
                )
                if valid:
                    cid = valid["command"]["correlation_id"]
                    route = {
                        (source["component"], source["context"], r["action"])
                        for source, r in trace_rows
                        if r.get("correlation_id") == cid
                    }
                    expected = {
                        (
                            "actuation-event-validator",
                            cfg["bindings"]["cloud"]["context"],
                            "validation_decided",
                        ),
                        (
                            "actuation-signal-publisher",
                            cfg["bindings"]["edge"]["context"],
                            "write_initiated",
                        ),
                    }
                    report["checks"].append(
                        {
                            "check": "selected command traverses cloud validation and edge writer",
                            "status": "pass" if expected <= route else "unknown",
                            "evidence": {"command_id": cid},
                        }
                    )
            else:
                report["capture_errors"].append("execution journal coverage incomplete")
            try:
                from collections import Counter

                counts = Counter(r["command"]["correlation_id"] for r in report["commands"])
                repeated = [cid for cid, n in counts.items() if n > 1]
                report["replay_ledger"] = (
                    await asyncio.to_thread(edge.ledger, repeated) if repeated else []
                )
                for cid in repeated:
                    initiations = sum(
                        r.get("correlation_id") == cid and r.get("action") == "write_initiated"
                        for segment in report["journal_segments"]
                        for r in segment["end"]["remote"]["records"]
                    )
                    ledger = [
                        r
                        for r in report["replay_ledger"]
                        if r["command_id"] == cid and r["state"] == "completed"
                    ]
                    report["checks"].append(
                        {
                            "check": "exact replay retains one initiation and completed ledger row",
                            "status": "pass"
                            if initiations == 1 and len(ledger) == 1
                            else "fail"
                            if initiations > 1
                            else "unknown",
                            "evidence": {
                                "command_id": cid,
                                "initiations": initiations,
                                "completed_rows": len(ledger),
                            },
                        }
                    )
            except Exception as exc:
                report["capture_errors"].append("ledger: " + type(exc).__name__)
            report["ended_at"] = datetime.now(UTC).isoformat()
            resources = (
                [json.loads(line) for line in (output / "resources.jsonl").read_text().splitlines()]
                if (output / "resources.jsonl").exists()
                else []
            )
            report["assessment"] = assess(report, resources, profile.model_dump())
            report["status"] = report["assessment"]["status"]
            save(output, report)
    return report


def render_report(report: dict, destination: Path) -> str:
    assessment = report["assessment"]
    lines = [
        "# D3 pilot",
        "",
        "Scope: " + report["scope"],
        "",
        "Functional: "
        + assessment["functional"]
        + "; measurement validity: "
        + assessment["measurement"]
        + "; selected pilot status: "
        + report["status"]
        + ".",
        "",
        "## Selected budgets",
        "",
        "| Budget | Observed | Verdict |",
        "| --- | --- | --- |",
    ]
    for name, result in assessment["budgets"].items():
        lines.append(f"| {name} | {result['value']} | {result['status']} |")
    lines += [
        "",
        "A valid measurement can miss a budget. A pilot pass does not mean every budget passed.",
        "Descriptive p95 only; observation count is retained in report.json.",
        "",
        "Evidence copy destination (verify export receipt): " + str(destination),
        "",
        "Whole-study conformance and formal E1/E2 comparisons were not evaluated.",
        "",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["plan", "run"])
    parser.add_argument("--profile", type=Path, default=PROFILE)
    parser.add_argument(
        "--local-rehearsal",
        action="store_true",
        help="Only the fixed owned two-kind-cluster fixture; never cloud evidence",
    )
    parser.add_argument("--output", type=Path)
    parser.add_argument("--export-dir", type=Path)
    parser.add_argument("--driver-prefix", type=Path)
    parser.add_argument(
        "--state-dir",
        type=Path,
        help="Existing private scenario trust directory; never generated by this runner",
    )
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    lock = ROOT / "results/d3-pilot-active.lock"
    owned = False
    try:
        profile = Profile.model_validate_json(args.profile.read_text())
        cfg = configuration(args.local_rehearsal)
        plan = {
            "scope": cfg["scope"],
            "bindings": cfg["bindings"],
            "profile": profile.model_dump(),
            "scheduled_commands": math.ceil(profile.workload_seconds * profile.command_rate_hz),
            "does_not_provision_or_destroy": True,
        }
        if args.command == "plan" or not args.execute:
            print(
                json.dumps(
                    {"status": "planned" if args.command == "plan" else "NOT EXECUTED", **plan},
                    indent=2,
                )
            )
            return 0
        observer_password = None
        if not args.local_rehearsal:
            import platform

            from driver_setup import validate_host, verify

            if sys.platform != "linux" or args.driver_prefix is None:
                raise ValueError("D3 runs require the prepared Linux driver and --driver-prefix")
            validate_host(
                json.loads(Path("/etc/eirvah-infrastructure.json").read_text()),
                platform.freedesktop_os_release(),
                platform.machine(),
            )
            cfg["driver_verification"] = verify(args.driver_prefix.resolve())
            if args.state_dir is None:
                raise ValueError("Select the existing scenario trust directory")
            from scenario_deployment import validate_trust

            trust_path = args.state_dir / "trust.json"
            if trust_path.stat().st_mode & 0o077:
                raise ValueError("Scenario trust must remain private")
            trust = json.loads(trust_path.read_text())
            validate_trust(cfg, trust)
            observer_password = trust["zones"]["cloud"]["mqtt"]["observer"]
        if args.output is None or args.export_dir is None:
            raise ValueError("Choose a new private output and separate external export directory")
        output = args.output.resolve()
        export = args.export_dir.resolve()
        if (
            output.exists()
            or export == ROOT
            or ROOT in export.parents
            or output == export
            or output in export.parents
        ):
            raise ValueError("Use a new output and an export outside the checkout/run directory")
        lock.parent.mkdir(parents=True, exist_ok=True)
        with lock.open("x") as held:
            held.write(str(os.getpid()))
        owned = True
        if sys.platform == "win32":
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        report = asyncio.run(execute(cfg, profile, output, observer_password))
        files = [
            ROOT / "scripts" / name
            for name in (
                "d3_pilot.py",
                "d3_pilot_checks.py",
                "d3_pilot_resources.py",
                "driver_setup.py",
                "control.py",
                "e0_capture.py",
                "deployment_timing.py",
                "study_resources.py",
                "observation_freshness.py",
                "two_cluster_rehearsal.py",
                "deployment_topology.py",
            )
        ]
        files += [
            args.profile.resolve(),
            ROOT / "uv.lock",
            ROOT / "config/deployments/azure/d3.json",
            ROOT / "deploy/bootstrap/versions.json",
        ]
        report["source_hashes"] = {
            (
                str(path.relative_to(ROOT)) if path.is_relative_to(ROOT) else "selected_profile"
            ): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in files
        }
        try:
            report["source_commit"] = subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True, timeout=10
            ).strip()
            report["working_tree"] = subprocess.check_output(
                ["git", "status", "--porcelain"], cwd=ROOT, text=True, timeout=10
            ).splitlines()
        except (OSError, subprocess.SubprocessError) as exc:
            report["source_provenance_error"] = type(exc).__name__
        save(output, report)
        (output / "report.md").write_text(render_report(report, export / output.name))
        destination = export / output.name
        receipt = export_bundle(output, destination)
        (output / "export-receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
        print(
            json.dumps(
                {
                    "scope": report["scope"],
                    "functional": report["assessment"]["functional"],
                    "measurement": report["assessment"]["measurement"],
                    "status": report["status"],
                    "budgets": report["assessment"]["budgets"],
                    "output": str(output),
                    "export": receipt["status"],
                },
                indent=2,
            )
        )
        return 0 if report["status"] == "pass" else 1 if report["status"] == "fail" else 2
    except (ValueError, OSError, RuntimeError) as exc:
        print(
            "D3 pilot stopped: "
            + type(exc).__name__
            + "; preserve partial evidence and inspect ownership/inputs",
            file=sys.stderr,
        )
        return 2
    finally:
        if owned:
            lock.unlink(missing_ok=True)


if __name__ == "__main__":
    raise SystemExit(main())

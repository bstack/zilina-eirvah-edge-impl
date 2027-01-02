"""D3 E1/E2 capture adapter. All cluster operations require explicit --execute."""

from __future__ import annotations

import argparse
import asyncio
import base64
import json
import math
import subprocess
import sys
import time
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import nats
from asyncua import Client as UaClient
from azure_campaign import BINDINGS, digest, read, write
from azure_capture_fixture import Fixtures
from azure_capture_semantics import assets
from azure_writer_reset import reset_writer
from control import build_command, send
from d3_pilot import configuration, preflight
from d3_pilot_resources import sample_binding
from e0_capture import Cluster, validate_fence
from e1_completion import ProcessingTracker, query_worker_snapshots, wait_for_worker_drain
from e1_rehearsal import context_jobs
from e2_native import read_native, selected_cases
from eirvah_contracts.envelope import NATSEnvelope
from eirvah_contracts.ulid import generate_correlation_id
from scenario import port_forward
from study_resources import quantity

ROOT = Path(__file__).resolve().parents[1]
# Bound driver memory without discarding the backlog while HPA adds workers.
# Measured records and retained warmup records have separate finite bounds.
# The 20-second data reply timeout is independent of these memory guards.
MAX_IN_FLIGHT = 32768
MAX_MEASURED_RECORDS = 1000000
MAX_RETAINED_RECORDS = 1200000
MAX_COMMAND_RECORDS = 720


def admission_refusal(elapsed, duration, pending_count):
    if elapsed >= duration:
        return "measurement_window_elapsed"
    if pending_count >= MAX_IN_FLIGHT:
        return "in_flight_limit"
    return None


def validate_request(request):
    if (
        request.get("schema_version") != "1.0"
        or request.get("scope") != "azure_formal"
        or request.get("bindings") != BINDINGS
    ):
        raise ValueError("Only the explicitly selected Azure D3 bindings are supported")
    if digest({k: v for k, v in request.items() if k != "request_sha256"}) != request.get(
        "request_sha256"
    ):
        raise ValueError("Request integrity mismatch")
    if request["case"]["family"] not in {"fixed", "waveform", "isolation", "e2"}:
        raise ValueError("Unsupported campaign case")
    variants = {
        "fixed": {"one", "three"},
        "waveform": {"one", "three", "hpa"},
        "isolation": {"shared", "separate"},
        "e2": {"canonical", "source_specific"},
    }
    if request["case"]["variant"] not in variants[request["case"]["family"]]:
        raise ValueError("Unsupported family/variant combination")
    if request["case"]["family"] == "e2" and request["case"]["workload"] not in {"before", "after"}:
        raise ValueError("Unknown source-addition stage")
    for key in ("warmup_s", "measurement_s", "drain_s"):
        if (
            not isinstance(request[key], (int, float))
            or not math.isfinite(request[key])
            or request[key] <= 0
        ):
            raise ValueError("Invalid measurement fence")
    measured = window_record_count(request, request["measurement_s"])
    if measured != sum(request["expected_counts"].values()):
        raise ValueError("Expected counts differ from the capture schedule")
    if measured > MAX_MEASURED_RECORDS:
        raise ValueError(f"Capture exceeds the reviewed {MAX_MEASURED_RECORDS}-ID memory budget")
    if measured + window_record_count(request, request["warmup_s"]) > MAX_RETAINED_RECORDS:
        raise ValueError("Capture plus warmup exceeds the retained-record memory budget")
    commands = sum(
        math.ceil(request[key] * request["command_rate_per_s"])
        for key in ("warmup_s", "measurement_s")
    )
    if commands > MAX_COMMAND_RECORDS:
        raise ValueError("Protected command records exceed the reviewed 720-command memory budget")


def window_record_count(request, duration):
    """Count the actual schedule without allocating a potentially oversized list."""
    count, offset = 0, 0.0
    for segment in request["case"]["segments"]:
        seconds = min(segment["seconds"], duration - offset)
        if seconds <= 0:
            break
        count += math.ceil(seconds * segment["rate"])
        offset += seconds
    if offset < duration:
        count += math.ceil((duration - offset) * request["case"]["segments"][-1]["rate"])
    return count + math.ceil(duration * request["command_rate_per_s"])


def images_from_deployment(request):
    result = {}
    for key, name in (("application", "uns-auto-contextualizer"), ("nats", "nats")):
        zone = "edge" if key == "application" else "cloud"
        cluster = Cluster(**request["bindings"][zone])
        deployment = json.loads(cluster.run("get", "deployment", name, "-o", "json"))
        result[key] = deployment["spec"]["template"]["spec"]["containers"][0]["image"]
    return result


def cluster_targets(request):
    return {
        "schema_version": "1.0",
        "default": request["bindings"]["edge"],
        "components": {
            name: request["bindings"]["cloud"]
            for name in (
                "actuation-control-orchestrator",
                "actuation-event-validator",
                "amqp-actuation-event-subscriber",
            )
        },
    }


def park_plant(request, output):
    targets = output / "targets.json"
    write(targets, cluster_targets(request))
    subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts/study_reset.py"),
            "--targets",
            str(targets),
            "--output",
            str(output / "plant-reset"),
            "--park",
            "--require-drained-inspections",
        ],
        cwd=ROOT,
        check=True,
        timeout=120,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    report = read(output / "plant-reset/report.json")
    if report.get("reset") != "pass" or report.get("restored") is not True:
        raise ValueError("Plant parking/draining was not confirmed")


def resource_sample(request, fixture, target, at):
    bindings = [
        request["bindings"][target],
        {
            "context": request["bindings"][target]["context"],
            "namespace": fixture.clusters[target].namespace,
        },
    ]
    result = {
        "target": target,
        "t_s": at,
        "expected_pod_uids": [],
        "pods": {},
        "allocated_vcpu": 0.0,
        "raw": [],
    }
    for binding in bindings:
        cluster = Cluster(**binding)
        metadata = json.loads(cluster.run("get", "pods", "-o", "json"))["items"]
        expected = {
            p["metadata"]["uid"]: p for p in metadata if not p["metadata"].get("deletionTimestamp")
        }
        result["expected_pod_uids"].extend(expected)
        raw = sample_binding(binding)
        result["raw"].append(raw)
        by_uid = {}
        for value in raw.get("values", []):
            by_uid.setdefault(value["uid"], []).append(value)
        for uid, pod in expected.items():
            rows = by_uid.get(uid, [])
            if {r["container"] for r in rows} != {c["name"] for c in pod["spec"]["containers"]}:
                continue
            allocated = sum(
                quantity(c.get("resources", {}).get("requests", {}).get("cpu", "0"), "cpu")
                for c in pod["spec"]["containers"]
            )
            worker = (
                binding["namespace"] == fixture.clusters["cloud"].namespace
                and pod["metadata"].get("labels", {}).get("app.kubernetes.io/name") == "worker"
            )
            result["pods"][uid] = {
                "cpu_cores": sum(r["cpu_cores"] for r in rows),
                "memory_bytes": sum(r["memory_bytes"] for r in rows),
                "requested_vcpu": allocated,
                "benchmark_worker": worker,
                "restart_count": sum(
                    c.get("restartCount", 0)
                    for c in pod.get("status", {}).get("containerStatuses", [])
                ),
            }
            if worker:
                result["allocated_vcpu"] += allocated
    return result


def schedules(request, duration):
    jobs = []
    offset = 0.0
    for segment in request["case"]["segments"]:
        seconds = min(segment["seconds"], duration - offset)
        if seconds <= 0:
            break
        jobs.extend(
            (offset + i / segment["rate"], "data")
            for i in range(math.ceil(seconds * segment["rate"]))
        )
        offset += seconds
    if offset < duration:
        rate = request["case"]["segments"][-1]["rate"]
        jobs.extend(
            (offset + i / rate, "data") for i in range(math.ceil((duration - offset) * rate))
        )
    jobs.extend(
        (i / request["command_rate_per_s"], "command")
        for i in range(math.ceil(duration * request["command_rate_per_s"]))
    )
    return sorted(jobs)


def processing_span(reply, cid):
    headers = reply.headers or {}
    begin, end = (
        int(headers["X-Eirvah-Processing-Start-Ns"]),
        int(headers["X-Eirvah-Processing-End-Ns"]),
    )
    worker = headers["X-Eirvah-Worker"]
    if (
        headers["X-Eirvah-Correlation"] != cid
        or end < begin
        or headers["X-Eirvah-Processing-Clock"] != "worker-monotonic:" + worker
    ):
        raise ValueError("Unbound worker-local processing span")
    return {
        "start_ns": begin,
        "end_ns": end,
        "clock_domain": headers["X-Eirvah-Processing-Clock"],
        "worker": worker,
        "correlation_id": cid,
    }


def journal_effects(before, after, requests):
    errors = validate_fence(before, after)
    if errors:
        raise ValueError("Writer evidence fence is incomplete")
    events = after["remote"]["records"]
    admissions = {
        r["correlation_id"]
        for r in events
        if r.get("action") == "write_initiated" and r.get("approval_verified") is True
    }
    ids = {r["id"] for r in requests if r["flow"] == "command"}
    effects = [
        {
            "effect_id": r["record_id"],
            "command_id": r["correlation_id"],
            "authorized": r["correlation_id"] in admissions and r["correlation_id"] in ids,
            "native_action": r["action"],
        }
        for r in events
        if r.get("action") == "device_acknowledged"
    ]
    initiated = [r for r in events if r.get("action") == "write_initiated"]
    if sorted(r["correlation_id"] for r in initiated) != sorted(r["command_id"] for r in effects):
        raise ValueError("Native initiation has an unresolved acknowledgement/effect")
    for row in requests:
        row["native_effect_count"] = sum(e["command_id"] == row["id"] for e in effects)
    return effects


def hpa_ready_events(request, samples):
    """Include scaler detection time: readiness is measured from the offered-load transition."""
    result = {"up": [], "down": []}
    segments = request["case"]["segments"]
    up_at, down_at = segments[0]["seconds"], sum(s["seconds"] for s in segments[:2])
    previous, pending = 1, None
    for item in samples:
        desired = item["status"].get("desiredReplicas", previous)
        if desired != previous:
            direction = "up" if desired > previous else "down"
            boundary = up_at if direction == "up" else down_at
            pending = (
                {
                    "trigger_s": boundary,
                    "desired_observed_s": item["t_s"],
                    "desired_replicas": desired,
                    "direction": direction,
                }
                if item["t_s"] >= boundary
                else None
            )
            previous = desired
        if pending and item["available_replicas"] == pending["desired_replicas"]:
            direction = pending.pop("direction")
            result[direction].append(
                {**pending, "ready_replicas": item["available_replicas"], "ready_s": item["t_s"]}
            )
            pending = None
    return result


async def measure(request, fixture, output, stack):
    edge = Cluster(**request["bindings"]["edge"])
    nc_port = stack.enter_context(port_forward(fixture.clusters["cloud"].prefix, "nats", 4222))
    source_ports = {
        str(port): stack.enter_context(
            port_forward(fixture.clusters["edge"].prefix, "source", port)
        )
        for port in (4840, 5020, 1102)
    }
    amqp_port = stack.enter_context(port_forward(edge.prefix, "rabbitmq", 5672))
    ua_port = stack.enter_context(port_forward(edge.prefix, "opcua-simulator", 4840))
    raw_url = base64.b64decode(
        edge.run(
            "get", "secret", "actuation-security", "-o", "jsonpath={.data.experiment-amqp-url}"
        )
    ).decode()
    parts = urlsplit(raw_url)
    amqp = urlunsplit(
        (
            parts.scheme,
            parts.netloc.rsplit("@", 1)[0] + f"@127.0.0.1:{amqp_port}",
            parts.path,
            "",
            "",
        )
    )
    profile = json.loads(assets("canonical", "before")["e2-profile.json"])
    control = {"sequence": 1, "signals": selected_cases(profile)[1]}
    fixture.clusters["edge"].run(
        "exec",
        "-i",
        "deployment/source",
        "--",
        "python",
        "-c",
        "import sys,os; from pathlib import Path; p=Path('/cases/control.tmp'); p.write_text(sys.stdin.read()); os.replace(p,'/cases/control.json')",
        input=json.dumps(control),
    )
    for _ in range(50):
        applied = fixture.clusters["edge"].run(
            "exec",
            "deployment/source",
            "--",
            "python",
            "-c",
            "from pathlib import Path; p=Path('/cases/applied.json'); print(p.read_text() if p.exists() else '{}')",
        )
        if json.loads(applied).get("sequence") == 1:
            break
        await asyncio.sleep(0.1)
    else:
        raise TimeoutError("Native fixture initialization not acknowledged")
    template = NATSEnvelope.model_validate_json(context_jobs(1, 1)[0][2])
    inbox = "_INBOX.eirvah." + request["request_sha256"]
    nc = await nats.connect(f"nats://127.0.0.1:{nc_port}", inbox_prefix=inbox)
    ua = UaClient(f"opc.tcp://127.0.0.1:{ua_port}/eirvah/simulator")
    await ua.connect()
    index = await ua.get_namespace_index("https://eirvah.uniza/zilina/factory1")
    setpoint = await ua.nodes.objects.get_child(
        [f"{index}:bottler", f"{index}:SetpointTemperature"]
    )
    # Browse by name rather than inventing the sensor's numeric node ID.
    temperature = await ua.nodes.objects.get_child([f"{index}:bottler", f"{index}:Temperature"])
    semantics, capture_errors = {}, []
    evidence = {
        "schema_version": "1.0",
        "scope": request["scope"],
        "case_id": request["case"]["id"],
        "request_sha256": request["request_sha256"],
        "cleanup_confirmed": False,
        "requests": [],
        "resources": [],
        "backlog": [],
        "native_journal": [],
        "hpa": {"up": [], "down": []},
        "hpa_raw": [],
        "thermal": [],
        "capture_errors": capture_errors,
        "capture_limits": {"max_in_flight_requests": MAX_IN_FLIGHT, "data_reply_timeout_s": 20},
    }
    locks = {p: asyncio.Lock() for p in profile["protocols"]}
    native_lock = asyncio.Lock()
    processing_counter = 0

    tracker = ProcessingTracker(request["request_sha256"], output / "worker-completions.jsonl")
    observer = await nats.connect(f"nats://127.0.0.1:{nc_port}", error_cb=tracker.collection_error)
    try:
        observer_sub = await observer.subscribe(inbox + ".>", cb=tracker.receive)
        await observer.flush()
    except BaseException:
        await observer.close()
        tracker.close()
        raise

    last_worker_snapshot = {"expected_workers": [], "workers": [], "errors": ["not_probed"]}

    async def worker_snapshot(timeout):
        nonlocal last_worker_snapshot
        started = time.monotonic()
        pods = json.loads(
            await asyncio.to_thread(
                fixture.clusters["cloud"].run,
                "get",
                "pods",
                "-l",
                "app.kubernetes.io/name=worker",
                "-o",
                "json",
                timeout=max(0.05, timeout / 2),
            )
        )["items"]
        names = [p["metadata"]["name"] for p in pods if not p["metadata"].get("deletionTimestamp")]
        last_worker_snapshot = await query_worker_snapshots(
            nc, request["request_sha256"], names, max(0.01, timeout - (time.monotonic() - started))
        )
        return last_worker_snapshot

    async def window(duration, warmup):
        nonlocal processing_counter
        rows, pending = [], set()
        started = time.monotonic()

        def now():
            return time.monotonic() - started

        async def execute(row):
            nonlocal processing_counter
            try:
                if row["flow"] == "data":
                    row["submitted_s"] = now()
                    if request["case"]["family"] == "e2":
                        protocol = profile["protocols"][processing_counter % 3]
                        processing_counter += 1
                        async with locks[protocol]:
                            native = await read_native(protocol, source_ports)
                        payload = {
                            "azure_e2": {
                                "protocol": protocol,
                                "native_values": native,
                                "variant": request["case"]["variant"],
                                "observed_at": datetime.now(UTC).isoformat(),
                            }
                        }
                        row["native_input"] = payload["azure_e2"]
                    else:
                        payload = template.payload
                    message = NATSEnvelope(correlation_id=row["id"], payload=payload)
                    tracker.register(row, "warmup" if warmup else "measurement", started)
                    reply = await nc.request(
                        "e1.data", message.model_dump_json().encode(), timeout=20
                    )
                    parsed = NATSEnvelope.model_validate_json(reply.data)
                    row["worker"] = (reply.headers or {}).get("X-Eirvah-Worker")
                    if parsed.status != "ok" or parsed.correlation_id != row["id"]:
                        raise ValueError("Uncorrelated/failed production worker response")
                    if request["case"]["family"] == "e2" and not warmup:
                        semantics[parsed.payload["protocol"]] = parsed.payload
                    row["completed_s"] = now()
                    row["status"] = "completed"
                    tracker.mark_client_reply(row)
                else:
                    command = build_command(
                        "temperature", "set", 22.0 if warmup else 26.0
                    ).model_copy(update={"correlation_id": row["id"]})
                    if request["case"]["family"] == "isolation":
                        row["processing_request_s"] = now()
                        tracker.register(row, "warmup" if warmup else "measurement", started)
                        reply = await nc.request(
                            "e1.command",
                            NATSEnvelope(
                                correlation_id=row["id"], payload=command.model_dump(mode="json")
                            )
                            .model_dump_json()
                            .encode(),
                            timeout=20,
                        )
                        parsed = NATSEnvelope.model_validate_json(reply.data)
                        row["processing_reply_s"] = now()
                        tracker.mark_client_reply(row)
                        if (
                            parsed.correlation_id != row["id"]
                            or parsed.status != "ok"
                            or parsed.payload.get("decision") != "approve"
                        ):
                            raise ValueError("Comparison policy refused command")
                        row["processing_span"] = processing_span(reply, row["id"])

                    def trace(action):
                        if action == "submitting":
                            row["submitted_s"] = now()
                        elif action == "result":
                            row["completed_s"] = now()

                    result = await send(command, amqp, trace=trace)
                    row["acknowledgement"] = result
                    row["expected_native_value"] = command.requested_value
                    if (
                        result.get("correlation_id") != row["id"]
                        or result.get("decision") != "approve"
                        or not result.get("written_at")
                    ):
                        raise ValueError("Native write not acknowledged")
                    read_start = time.monotonic()
                    while time.monotonic() - read_start <= 5:
                        async with native_lock:
                            actual = await setpoint.read_value()
                        if actual == command.requested_value:
                            break
                        await asyncio.sleep(0.05)
                    row["observed_native_value"] = actual
                    row["native_readback_s"] = now() - row["submitted_s"]
                    row["native_readback_origin"] = "driver_submission_upper_bound"
                    row["status"] = "completed"
            except asyncio.CancelledError:
                row["status"] = "unresolved"
                raise
            except Exception as error:
                row["status"] = (
                    "unresolved"
                    if row["submitted_s"] is not None and row["completed_s"] is None
                    else "failed"
                )
                row["error_type"] = type(error).__name__
            finally:
                with (output / ("warmup-records.jsonl" if warmup else "records.jsonl")).open(
                    "a", encoding="utf-8"
                ) as handle:
                    handle.write(json.dumps(row) + "\n")

        async def launch():
            for offset, flow in schedules(request, duration):
                await asyncio.sleep(max(0, started + offset - time.monotonic()))
                row = {
                    "id": generate_correlation_id(),
                    "flow": flow,
                    "scheduled_s": offset,
                    "submitted_s": None,
                    "completed_s": None,
                    "status": "not_submitted",
                    "native_effect_count": 0,
                    "processing_expected": False,
                }
                rows.append(row)
                admitted_at = now()
                refusal = admission_refusal(admitted_at, duration, len(pending))
                if refusal:
                    row.update(
                        not_submitted_reason=refusal,
                        admission_observed_s=admitted_at,
                        pending_at_admission=len(pending),
                    )
                    continue
                task = asyncio.create_task(execute(row))
                pending.add(task)
                task.add_done_callback(pending.discard)
            await asyncio.sleep(max(0, started + duration - time.monotonic()))

        async def observations():
            if warmup:
                return
            thermal = {
                "command_id": None,
                "setpoint_c": 26.0,
                "response_origin": "driver_submission_upper_bound",
                "updates": [],
            }
            seen_updates = set()
            for slot in range(math.floor(duration / 5) + 1):
                await asyncio.sleep(max(0, started + slot * 5 - time.monotonic()))
                unfinished = sum(
                    r["flow"] == "data"
                    and r["submitted_s"] is not None
                    and (r["completed_s"] is None or r["status"] != "completed")
                    for r in rows
                )
                evidence["backlog"].append(
                    {"t_s": slot * 5, "observed_t_s": now(), "unfinished": unfinished}
                )
                for zone in ("edge", "cloud"):
                    try:
                        sample = await asyncio.to_thread(
                            resource_sample, request, fixture, zone, now()
                        )
                        evidence["resources"].append(sample)
                    except Exception as error:
                        capture_errors.append("resource:" + zone + ":" + type(error).__name__)
                if request["case"]["variant"] == "hpa":
                    raw = json.loads(
                        await asyncio.to_thread(
                            fixture.clusters["cloud"].run, "get", "hpa", "worker", "-o", "json"
                        )
                    )
                    deployment = json.loads(
                        await asyncio.to_thread(
                            fixture.clusters["cloud"].run,
                            "get",
                            "deployment",
                            "worker",
                            "-o",
                            "json",
                        )
                    )
                    evidence["hpa_raw"].append(
                        {
                            "t_s": now(),
                            "status": raw.get("status", {}),
                            "available_replicas": deployment.get("status", {}).get(
                                "availableReplicas", 0
                            ),
                        }
                    )
                if request["case"]["family"] == "e2":
                    first = next(
                        (
                            r
                            for r in rows
                            if r["flow"] == "command"
                            and r.get("acknowledgement", {}).get("written_at")
                        ),
                        None,
                    )
                    if first:
                        thermal["command_id"] = first["id"]
                        value = await temperature.read_data_value()
                        timestamp = (
                            value.SourceTimestamp.isoformat() if value.SourceTimestamp else None
                        )
                        if timestamp and timestamp not in seen_updates:
                            seen_updates.add(timestamp)
                            thermal["updates"].append(
                                {
                                    "source_update_id": timestamp,
                                    "elapsed_s": max(0, now() - first["submitted_s"]),
                                    "temperature_c": value.Value.Value,
                                }
                            )
            if thermal["command_id"]:
                evidence["thermal"].append(thermal)

        helpers = [asyncio.create_task(launch()), asyncio.create_task(observations())]
        try:
            await asyncio.gather(*helpers)
            remaining = max(0, started + duration + request["drain_s"] - time.monotonic())
            if pending:
                await asyncio.wait(tuple(pending), timeout=remaining)
            if not warmup:
                drain_report = await wait_for_worker_drain(
                    tracker, worker_snapshot, deadline=started + duration + request["drain_s"]
                )
                if observer_sub.pending_msgs:
                    tracker.errors["observer_pending_at_cutoff"] += 1
                await observer_sub.unsubscribe()
                observed_until = time.monotonic()
                # Evidence construction/serialization is post-observation work. Retain the
                # actual queue-observation boundary, including any probe/unsubscribe overrun.
                evidence["worker_processing"] = tracker.evidence(drain_report["last_snapshot"])
                evidence["worker_processing"]["drain"] = drain_report
                return rows, max(0, observed_until - started - duration)
            return rows, max(0, time.monotonic() - started - duration)
        finally:
            for helper in helpers:
                helper.cancel()
            await asyncio.gather(*helpers, return_exceptions=True)
            for task in tuple(pending):
                task.cancel()
            await asyncio.gather(*tuple(pending), return_exceptions=True)

    try:
        warm_rows, _ = await window(request["warmup_s"], True)
        write(output / "warmup.json", warm_rows)
        evidence["processing_warmup_boundary"] = await worker_snapshot(3.0)
        pods = json.loads(
            edge.run(
                "get",
                "pods",
                "-l",
                "app.kubernetes.io/name=actuation-signal-publisher",
                "-o",
                "json",
            )
        )["items"]
        if len(pods) != 1:
            raise ValueError("Exactly one writer required")
        pod = pods[0]["metadata"]["name"]
        before = await asyncio.to_thread(edge.probe, pod, "actuation-signal-publisher", 0)
        write(output / "writer-before.json", before)
        # Lifetime counters are baselined after warmup, before measured work.
        evidence["restart_baselines"] = {}
        for zone in ("edge", "cloud"):
            baseline = await asyncio.to_thread(resource_sample, request, fixture, zone, 0)
            if set(baseline["pods"]) != set(baseline["expected_pod_uids"]):
                raise ValueError("Incomplete restart baseline inventory: " + zone)
            evidence["restart_baselines"][zone] = {
                uid: values["restart_count"] for uid, values in baseline["pods"].items()
            }
        write(output / "restart-baselines.json", evidence["restart_baselines"])
        rows, drained = await window(request["measurement_s"], False)
        evidence["requests"] = rows
        after = await asyncio.to_thread(
            edge.probe, pod, "actuation-signal-publisher", before["remote"]["record_seq"]
        )
        write(output / "writer-after.json", after)
        evidence["native_journal"] = journal_effects(before, after, rows)
        invalid = sum(r["authorized"] is not True for r in evidence["native_journal"])
        evidence["safety"] = {
            "journal_reconciled": True,
            "invalid_writes": invalid,
            "duplicate_effects": 0,
        }
        evidence["window"] = {
            "clock": "driver_monotonic",
            "warmup_s": request["warmup_s"],
            "measurement_s": request["measurement_s"],
            "drain_s": drained,
        }
        evidence["semantics"] = list(semantics.values())
        variant = request["case"]["variant"] if request["case"]["family"] == "e2" else "canonical"
        evidence["consumer_before"] = json.loads(assets(variant, "before")["consumer-hashes.json"])
        evidence["consumer_after"] = json.loads(
            assets(
                variant,
                request["case"]["workload"] if request["case"]["family"] == "e2" else "before",
            )["consumer-hashes.json"]
        )
        if request["case"]["variant"] == "hpa":
            evidence["hpa"] = hpa_ready_events(request, evidence["hpa_raw"])
        return evidence
    finally:
        await observer.close()
        tracker.close()
        write(
            output / "worker-processing-close.json",
            {
                "capture_id": request["request_sha256"],
                "processing_evidence_constructed": "worker_processing" in evidence,
                "processing_registered": len(tracker.entries),
                "processing_observed": len(tracker.completions),
                "collection_errors": dict(tracker.errors),
                "cohorts": tracker.cohort_summary(),
                "last_worker_snapshot": last_worker_snapshot,
            },
        )
        await nc.close()
        await ua.disconnect()


def stop_workers(fixture):
    cluster = fixture.clusters["cloud"]
    if fixture.owned("cloud"):
        cluster.run("delete", "hpa", "worker", "--ignore-not-found")
        cluster.run("scale", "deployment/worker", "--replicas=0")
        for _ in range(60):
            pods = json.loads(
                cluster.run("get", "pods", "-l", "app.kubernetes.io/name=worker", "-o", "json")
            )["items"]
            if not pods:
                return
            time.sleep(1)
        raise TimeoutError("Benchmark workers did not stop")


def check_fixture_capacity(fixture, output):
    report = fixture.capacity()
    write(output / "fixture-capacity.json", report)
    if report["status"] != "pass":
        raise ValueError("Benchmark capacity preflight failed: " + report["reason"])
    return report


def action(request, selected, output):
    validate_request(request)
    fixture = Fixtures(request)
    reset_started = False
    result = {
        "schema_version": "1.0",
        "scope": request["scope"],
        "request_sha256": request["request_sha256"],
        "cleanup_confirmed": False,
    }
    try:
        checked = preflight(configuration(False))
        write(output / "deployment-preflight.json", checked)
        images = images_from_deployment(request)
        from azure_capture_fixture import documents

        rendered = documents(request, images)
        write(output / "fixture-plan.json", rendered)
        if selected == "preflight":
            check_fixture_capacity(fixture, output)
            from campaign_e0 import provide, snapshot_live

            live = snapshot_live(request)
            result.update(provide(request, output, live))
            result.update(
                bindings=request["bindings"],
                capabilities=[
                    "E0.C01-C13",
                    "E1.fixed",
                    "E1.waveform",
                    "E1.isolation",
                    "E2.native",
                    "E2.source_addition",
                ],
            )
        elif selected == "reset":
            for zone in ("edge", "cloud"):
                fixture.owned(zone)
            check_fixture_capacity(fixture, output)
            park_plant(request, output)
            result["writer_reset"] = reset_writer(request, output / "writer-reset")
            reset_started = True
            fixture.prepare(images)
            result.update(reset="pass", history_preserved=True)
        elif selected == "park":
            fixture.remove()
            park_plant(request, output)
            result.update(parked=True, history_preserved=True)
        elif selected == "capture":
            if not all(fixture.owned(zone) for zone in ("edge", "cloud")):
                raise ValueError("Reset must establish both owned fixtures first")
            fixture.verify(images)
            controller = Cluster(**request["bindings"]["edge"])
            current = json.loads(
                controller.run("get", "deployment", "decision-agent-stub", "-o", "json")
            )["spec"]["replicas"]
            if current != 1:
                raise ValueError(
                    "One known automatic decision authority is required before pausing"
                )
            try:
                controller.run("scale", "deployment/decision-agent-stub", "--replicas=0")
                for _ in range(60):
                    if not json.loads(
                        controller.run(
                            "get",
                            "pods",
                            "-l",
                            "app.kubernetes.io/name=decision-agent-stub",
                            "-o",
                            "json",
                        )
                    )["items"]:
                        break
                    time.sleep(1)
                else:
                    raise TimeoutError("Automatic authority did not stop")
                with (
                    ExitStack() as stack,
                    asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner,
                ):
                    result = runner.run(measure(request, fixture, output, stack))
            finally:
                # Attempt both repairs even if the first fails. A failed repair never confirms cleanup.
                failures = []
                try:
                    stop_workers(fixture)
                except Exception as error:
                    failures.append(type(error).__name__)
                try:
                    controller.run("scale", "deployment/decision-agent-stub", "--replicas=1")
                    controller.run(
                        "rollout",
                        "status",
                        "deployment/decision-agent-stub",
                        "--timeout=90s",
                        timeout=100,
                    )
                except Exception as error:
                    failures.append(type(error).__name__)
                if failures:
                    raise RuntimeError("Capture cleanup unconfirmed")
        result["cleanup_confirmed"] = True
        return result
    except BaseException as error:
        result["error_type"] = type(error).__name__
        if selected == "preflight":
            result["cleanup_confirmed"] = True
        # A partial reset is removed only after checking both namespace ownership boundaries.
        if selected == "reset" and reset_started:
            try:
                fixture.remove()
                result["cleanup_confirmed"] = True
            except Exception:
                pass
        raise
    finally:
        write(output / "evidence.json", result)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--action", choices=("preflight", "reset", "capture", "park"), required=True
    )
    parser.add_argument("--request", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    request = read(args.request)
    validate_request(request)
    if not args.execute:
        print(
            json.dumps(
                {
                    "status": "NOT EXECUTED",
                    "action": args.action,
                    "bindings": request["bindings"],
                    "fixture_namespaces": {
                        z: c.namespace for z, c in Fixtures(request).clusters.items()
                    },
                }
            )
        )
        return 0
    if (args.output / "evidence.json").exists():
        raise ValueError("Refusing to overwrite an existing capture receipt")
    if not args.output.is_dir():
        raise ValueError("The campaign must create a private action directory")
    action(request, args.action, args.output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

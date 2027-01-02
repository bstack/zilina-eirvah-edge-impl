"""Opt-in local container integration: native wire protocols and real NATS worker pools."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import nats
import pytest
from azure_capture import processing_span
from azure_capture_capacity import WORKER_RESOURCES
from azure_capture_semantics import assets
from control import build_command
from e1_rehearsal import context_jobs
from e2_native import read_native, selected_cases
from eirvah_contracts.envelope import NATSEnvelope
from eirvah_contracts.ulid import generate_correlation_id
from study_resources import quantity

pytestmark = pytest.mark.skipif(
    os.environ.get("EIRVAH_CAPTURE_LIVE") != "1", reason="Opt-in local Docker integration"
)
ROOT = Path(__file__).resolve().parents[2]


def docker(*args, check=True):
    attempts = 2 if args[0] in {"inspect", "logs"} or args[:2] == ("image", "inspect") else 1
    for attempt in range(attempts):
        try:
            return subprocess.run(
                ["docker", *args], check=check, capture_output=True, text=True, timeout=45
            )
        except subprocess.TimeoutExpired:
            if attempt + 1 == attempts:
                raise


def cleanup(containers, owner, output):
    failures = []
    for identifier in reversed(containers):
        try:
            info = json.loads(docker("inspect", identifier).stdout)[0]
            assert info["Config"]["Labels"]["eirvah.capture.local"] == owner
            try:
                logs = docker("logs", identifier, check=False)
                (output / (info["Name"].lstrip("/") + ".log")).write_text(logs.stdout + logs.stderr)
            except subprocess.SubprocessError as error:
                (output / (identifier + "-logs-unavailable.txt")).write_text(type(error).__name__)
            docker("rm", "-f", identifier)
            assert docker("inspect", identifier, check=False).returncode != 0
        except Exception as error:
            failures.append({"container": identifier, "error_type": type(error).__name__})
    (output / "cleanup.json").write_text(
        json.dumps({"confirmed": not failures, "failures": failures}, indent=2)
    )
    assert not failures, failures


@pytest.mark.parametrize("variant,mode", [("canonical", "shared"), ("source_specific", "separate")])
def test_native_protocols_and_worker_pools_over_real_nats(tmp_path, variant, mode):
    owner = "azure-capture-local-" + uuid.uuid4().hex[:12]
    image = os.environ.get("EIRVAH_CAPTURE_IMAGE", "eirvah-study:ghcr-b96c719")
    for selected in (image, "nats:2.10-alpine"):
        docker("image", "inspect", selected)
    code = str((ROOT / "scripts").resolve())
    config, cases = tmp_path / "config", tmp_path / "cases"
    config.mkdir()
    cases.mkdir()
    for name, value in assets(variant, "after").items():
        (config / name).write_text(value)
    (config / "policy.yaml").write_bytes(
        (ROOT / "deploy/k3s/base/actuation-event-validator/actuation-policy.yaml").read_bytes()
    )
    profile = json.loads((config / "e2-profile.json").read_text())
    (cases / "control.json").write_text(
        json.dumps({"sequence": 1, "signals": selected_cases(profile)[1]})
    )
    containers = []
    replies = []

    def start(name, selected_image, arguments):
        identifier = docker(
            "run",
            "--pull=never",
            "-d",
            "--name",
            owner + "-" + name,
            "--label",
            "eirvah.capture.local=" + owner,
            *arguments,
            selected_image,
            *(
                []
                if name == "nats"
                else [
                    "/workspace/scripts/"
                    + ("e2_native_fixture.py" if name == "source" else "azure_capture_worker.py")
                ]
            ),
        ).stdout.strip()
        containers.append(identifier)
        return identifier

    try:
        published = [
            value for port in (4222, 4840, 5020, 1102) for value in ("-p", f"127.0.0.1::{port}")
        ]
        broker = start("nats", "nats:2.10-alpine", published)
        info = json.loads(docker("inspect", broker).stdout)[0]
        ports = {
            str(port): int(info["NetworkSettings"]["Ports"][str(port) + "/tcp"][0]["HostPort"])
            for port in (4222, 4840, 5020, 1102)
        }
        common = [
            "--network",
            "container:" + broker,
            "--entrypoint",
            "python",
            "--mount",
            f"type=bind,source={code},target=/workspace/scripts,readonly",
        ]
        start(
            "source",
            image,
            [
                *common,
                "--cpus",
                "1",
                "--memory",
                "1g",
                "--memory-swap",
                "1g",
                "--mount",
                f"type=bind,source={cases.resolve()},target=/cases",
            ],
        )
        worker = start(
            "worker",
            image,
            [
                *common,
                "--cpus",
                str(quantity(WORKER_RESOURCES["limits"]["cpu"], "cpu")),
                "--memory",
                str(int(quantity(WORKER_RESOURCES["limits"]["memory"], "memory"))),
                "--memory-swap",
                str(int(quantity(WORKER_RESOURCES["limits"]["memory"], "memory"))),
                "--env",
                "E1_MODE=" + mode,
                "--env",
                "E1_EAGER_START=1",
                "--env",
                "NATS_URL=nats://127.0.0.1:4222",
                "--mount",
                f"type=bind,source={config.resolve()},target=/etc/e1,readonly",
            ],
        )
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            if (cases / "applied.json").exists() and json.loads(
                (cases / "applied.json").read_text()
            ).get("sequence") == 1:
                break
            time.sleep(0.1)
        else:
            raise AssertionError("Native servers failed to start")

        async def exercise():
            nc = await nats.connect(f"nats://127.0.0.1:{ports['4222']}")
            try:

                async def request(subject, envelope):
                    until = time.monotonic() + 90
                    while True:
                        try:
                            reply = await nc.request(
                                subject, envelope.model_dump_json().encode(), timeout=20
                            )
                            parsed = NATSEnvelope.model_validate_json(reply.data)
                            assert parsed.correlation_id == envelope.correlation_id
                            assert parsed.status == "ok", parsed
                            return reply, parsed
                        except nats.errors.NoRespondersError:
                            if time.monotonic() >= until:
                                raise
                            await asyncio.sleep(0.1)

                # Establish readiness with harmless data before creating a ten-second command deadline.
                await request("e1.data", NATSEnvelope.model_validate_json(context_jobs(1, 1)[0][2]))
                command = build_command("temperature", "set", 26.0)
                reply, parsed = await request(
                    "e1.command",
                    NATSEnvelope(
                        correlation_id=command.correlation_id,
                        payload=command.model_dump(mode="json"),
                    ),
                )
                assert parsed.payload["decision"] == "approve"
                span = processing_span(reply, command.correlation_id)
                assert span["end_ns"] >= span["start_ns"]
                _, contextual = await request(
                    "e1.data", NATSEnvelope.model_validate_json(context_jobs(1, 1)[0][2])
                )
                assert contextual.payload
                for protocol in ("opcua", "modbus", "s7"):
                    native = await read_native(protocol, ports)
                    envelope = NATSEnvelope(
                        correlation_id=generate_correlation_id(),
                        payload={
                            "azure_e2": {
                                "protocol": protocol,
                                "native_values": native,
                                "variant": variant,
                                "observed_at": datetime.now(UTC).isoformat(),
                            }
                        },
                    )
                    _, result = await request("e1.data", envelope)
                    for key in ("identity", "unit", "type", "behaviour"):
                        assert (
                            result.payload[key + "_expected"] == result.payload[key + "_observed"]
                        )
                    replies.append(
                        {
                            "native": native,
                            "result": result.model_dump(mode="json"),
                            "scope": "local_container_integration",
                        }
                    )
            finally:
                await nc.close()

        asyncio.run(exercise())
        assert len(replies) == 3
        runtime = json.loads(docker("inspect", worker).stdout)[0]
        memory = docker(
            "exec",
            worker,
            "sh",
            "-c",
            "cat /sys/fs/cgroup/memory.peak; cat /sys/fs/cgroup/memory.events",
        ).stdout
        receipt = {
            "mode": mode,
            "memory_observation": memory,
            "cpu_nanocpus": runtime["HostConfig"]["NanoCpus"],
            "memory_limit": runtime["HostConfig"]["Memory"],
            "swap_limit": runtime["HostConfig"]["MemorySwap"],
            "state": runtime["State"],
        }
        (tmp_path / "runtime-budget.json").write_text(json.dumps(receipt, indent=2))
        assert runtime["State"]["Running"] and not runtime["State"]["OOMKilled"]
        assert runtime["HostConfig"]["NanoCpus"] == 1_000_000_000
        assert runtime["HostConfig"]["Memory"] == runtime["HostConfig"]["MemorySwap"] == 2 * 1024**3
        assert "oom_kill 0" in memory
    finally:
        (tmp_path / "raw-results.json").write_text(json.dumps(replies, indent=2))
        cleanup(containers, owner, tmp_path)


def test_bounded_overload_recovery_tracks_late_completions_over_real_nats(tmp_path):
    from e1_completion import (
        ProcessingTracker,
        assess_processing,
        query_worker_snapshots,
        wait_for_worker_drain,
    )

    owner = "worker-drain-local-" + uuid.uuid4().hex[:12]
    output = Path(os.environ.get("EIRVAH_COMPLETION_OUTPUT", str(tmp_path))) / owner
    output.mkdir(parents=True)
    config = output / "config"
    config.mkdir()
    for name, value in assets("canonical", "before").items():
        (config / name).write_text(value)
    (config / "policy.yaml").write_bytes(
        (ROOT / "deploy/k3s/base/actuation-event-validator/actuation-policy.yaml").read_bytes()
    )
    image = os.environ.get("EIRVAH_CAPTURE_IMAGE", "eirvah-study:ghcr-b96c719")
    for selected in (image, "nats:2.10-alpine"):
        docker("image", "inspect", selected)
    containers = []
    capture_id = uuid.uuid4().hex
    rows = []
    result = {}

    try:
        broker = docker(
            "run",
            "--pull=never",
            "-d",
            "--name",
            owner + "-nats",
            "--label",
            "eirvah.capture.local=" + owner,
            "-p",
            "127.0.0.1::4222",
            "nats:2.10-alpine",
        ).stdout.strip()
        containers.append(broker)
        port = int(
            json.loads(docker("inspect", broker).stdout)[0]["NetworkSettings"]["Ports"]["4222/tcp"][
                0
            ]["HostPort"]
        )
        worker = docker(
            "run",
            "--pull=never",
            "-d",
            "--name",
            owner + "-worker",
            "--label",
            "eirvah.capture.local=" + owner,
            "--network",
            "container:" + broker,
            "--entrypoint",
            "python",
            "--cpus",
            "1",
            "--memory",
            "2g",
            "--memory-swap",
            "2g",
            "-e",
            "HOSTNAME=worker-1",
            "-e",
            "NATS_URL=nats://127.0.0.1:4222",
            "-e",
            "E1_EAGER_START=1",
            "-e",
            "E1_CAPTURE_ID=" + capture_id,
            "--mount",
            f"type=bind,source={(ROOT / 'scripts').resolve()},target=/workspace/scripts,readonly",
            "--mount",
            f"type=bind,source={config.resolve()},target=/etc/e1,readonly",
            image,
            "/workspace/scripts/azure_capture_worker.py",
        ).stdout.strip()
        containers.append(worker)

        async def exercise():
            inbox = "_INBOX.eirvah." + capture_id
            tracker = ProcessingTracker(capture_id, output / "worker-completions.jsonl")
            observer = await nats.connect(
                f"nats://127.0.0.1:{port}", error_cb=tracker.collection_error
            )
            client = await nats.connect(f"nats://127.0.0.1:{port}", inbox_prefix=inbox)
            subscription = await observer.subscribe(inbox + ".>", cb=tracker.receive)
            await observer.flush()
            template = NATSEnvelope.model_validate_json(context_jobs(1, 1)[0][2])

            async def probe(timeout):
                return await query_worker_snapshots(client, capture_id, ["worker-1"], timeout)

            async def emit(row, started):
                try:
                    response = await client.request(
                        "e1.data",
                        NATSEnvelope(correlation_id=row["id"], payload=template.payload)
                        .model_dump_json()
                        .encode(),
                        timeout=20,
                    )
                    parsed = NATSEnvelope.model_validate_json(response.data)
                    if parsed.status != "ok" or parsed.correlation_id != row["id"]:
                        raise ValueError("Bad production reply")
                    row.update(status="completed", completed_s=time.monotonic() - started)
                    tracker.mark_client_reply(row)
                except TimeoutError:
                    row["status"] = "unresolved"
                except Exception as error:
                    row.update(status="error", error_type=type(error).__name__)

            async def launch(cohort, rate, duration):
                started = time.monotonic()
                tasks = []
                for index in range(rate * duration):
                    await asyncio.sleep(max(0, started + index / rate - time.monotonic()))
                    row = {
                        "id": generate_correlation_id(),
                        "flow": "data",
                        "cohort": cohort,
                        "scheduled_s": index / rate,
                        "submitted_s": time.monotonic() - started,
                        "completed_s": None,
                        "status": "pending",
                    }
                    rows.append(row)
                    tracker.register(row, cohort, started)
                    tasks.append(asyncio.create_task(emit(row, started)))
                await asyncio.sleep(max(0, started + duration - time.monotonic()))
                return started, tasks

            try:
                until = time.monotonic() + 120
                while time.monotonic() < until:
                    ready = await probe(1.0)
                    if not ready["errors"] and ready["workers"]:
                        break
                    await asyncio.sleep(0.25)
                else:
                    raise RuntimeError("Tracked worker not ready")
                warm_start, warm_tasks = await launch("warmup", 125, 5)
                await asyncio.gather(*warm_tasks)
                result["control"] = await wait_for_worker_drain(
                    tracker, probe, deadline=warm_start + 15
                )
                burst_start, tasks = await launch("measurement", 1600, 20)
                result["short_cutoff"] = await wait_for_worker_drain(
                    tracker, probe, deadline=time.monotonic() + 0.25, poll_interval=0.05
                )
                await asyncio.gather(*tasks)
                result["recovery"] = await wait_for_worker_drain(
                    tracker, probe, deadline=burst_start + 20 + 180
                )
                result["independent_evidence"] = tracker.evidence(
                    result["recovery"]["last_snapshot"]
                )
                checks, cohorts = assess_processing(
                    result["independent_evidence"],
                    [r for r in rows if r["cohort"] == "measurement"],
                    capture_id,
                )
                result.update(
                    checks=checks,
                    cohorts=cohorts,
                    scope="local_bounded_overload_recovery",
                    publication_mode="existing_worker_replies",
                    reply_timeout_s=20,
                    offered_rate=1600,
                    burst_s=20,
                    drain_limit_s=180,
                )
            finally:
                await subscription.unsubscribe()
                await observer.close()
                await client.close()
                tracker.close()

        asyncio.run(exercise())

        assert result["control"]["status"] == "drained"
        assert result["short_cutoff"]["status"] != "drained"
        assert result["recovery"]["status"] == "drained", result["recovery"]
        assert result["checks"]["worker_queue_drained"] is True
        assert result["cohorts"]["measurement"]["processing_successful"] == 32000
        assert result["cohorts"]["measurement"]["unconfirmed_processing"] == 0
        assert result["cohorts"]["measurement"]["processing_confirmed_without_timely_reply"] > 0
        assert any(r["status"] == "unresolved" for r in rows)
    finally:
        (output / "result.json").write_text(json.dumps(result, indent=2))
        with (output / "requests.jsonl").open("w") as f:
            for row in rows:
                f.write(json.dumps(row) + "\n")
        cleanup(containers, owner, output)

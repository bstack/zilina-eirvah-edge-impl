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

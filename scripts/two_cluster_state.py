"""Capture remaining C05 cases without modifying application code or live SQLite state."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import time
import traceback
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiomqtt
import azure_e0_targets as azure_targets
from e0_capture import Cluster, save
from recovery_case import RecoveryRun
from scenario import port_forward
from two_cluster_contracts import actor, log_rows
from two_cluster_deployment import deb64, kube
from two_cluster_recovery import prepare
from two_cluster_rehearsal import scale
from two_cluster_state_checks import PROFILE, check_case, profile

ROOT = Path(__file__).resolve().parents[1]
PROBE = ROOT / "scripts/c05_state_probe.py"
ROLES = ("decision-agent-stub", "modbus-data-subscriber")


def probe(
    config: dict[str, Any],
    pod: str,
    mode: str,
    initial: dict[str, Any] | None = None,
    *,
    publisher: dict[str, str] | None = None,
) -> dict[str, Any]:
    args = dict(mode=mode, profile=profile(), initial=initial)
    if mode == "live":
        if publisher is None:
            raise ValueError("Live state capture requires publisher credentials")
        args["publisher"] = publisher
    result: dict[str, Any] = json.loads(
        kube(
            config["edge"],
            "exec",
            "-i",
            pod,
            "--",
            "python",
            "-c",
            PROBE.read_text(),
            payload=args,
            timeout=100,
        )
    )
    return result


def publisher_credentials(config: dict[str, Any]) -> dict[str, str]:
    """Use the deployed publisher account; never grant write access to the consumer."""
    return json.loads(
        kube(
            config["edge"],
            "exec",
            "deployment/mqtt-uns-publisher",
            "--",
            "python",
            "-c",
            "import json;from mqtt_uns_publisher.config import MqttPublisherSettings;"
            "s=MqttPublisherSettings();print(json.dumps(dict(username=s.mqtt_username,password=s.mqtt_password)))",
        )
    )


async def capture_live(
    config: dict[str, Any],
    port: int,
    password: str,
    pod: str,
    initial: dict[str, Any],
    data: dict[str, Any],
) -> None:
    ready = asyncio.Event()

    async def observe() -> None:
        async with aiomqtt.Client(
            "127.0.0.1", port=port, username="observer", password=password
        ) as client:
            for topic in profile()["topics"].values():
                await client.subscribe(topic, qos=1)
            ready.set()
            async for message in client.messages:
                if len(data["cloud_observations"]) >= 200:
                    raise RuntimeError("Cloud capture capacity exceeded")
                data["cloud_observations"].append(
                    dict(topic=str(message.topic), payload=json.loads(message.payload))
                )

    task = asyncio.create_task(observe())
    try:
        await asyncio.wait_for(ready.wait(), 10)
        publisher = await asyncio.to_thread(publisher_credentials, config)
        data["live"] = await asyncio.to_thread(
            probe, config, pod, "live", initial, publisher=publisher
        )
        ids = {
            r["input"]["eirvah:correlationId"]
            for r in data["live"]["cases"] + data["live"].get("preconditions", [])
        }
        end = time.monotonic() + 15
        while time.monotonic() < end:
            if task.done():
                await task
            seen = {r["payload"].get("eirvah:correlationId") for r in data["cloud_observations"]}
            if ids <= seen:
                break
            await asyncio.sleep(0.1)
        if data["live"]["errors"]:
            raise RuntimeError("Incomplete deployed live-state probe")
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deployment", type=Path, required=True)
    azure_targets.arguments(parser)
    args = parser.parse_args()
    azure_targets.validate_arguments(args)
    deployment, routing = prepare(args.deployment, azure_session=args.azure_session)
    config = deployment["config"]
    output = azure_targets.output_path(
        args, args.deployment / ("state-" + datetime.now(UTC).strftime("%Y-%m-%dT%H-%M-%S-%fZ"))
    )
    output.mkdir()
    cluster = Cluster(config["edge"]["context"], config["edge"]["namespace"], routing["components"])
    inspect = RecoveryRun(cluster, output, "", 0, 0, profile())
    originals = {
        r: json.loads(cluster.target(r).run("get", "deployment", r, "-o", "json"))["spec"][
            "replicas"
        ]
        for r in ROLES
    }
    if set(originals.values()) != {1}:
        parser.error("One source adapter and one consumer required")
    sources = [Path(__file__), PROBE, PROFILE, ROOT / "scripts/two_cluster_state_checks.py"]
    data: dict[str, Any] = dict(
        profile_sha256=hashlib.sha256(PROFILE.read_bytes()).hexdigest(),
        deployment=deployment,
        manifest=json.loads((args.deployment / "architecture.json").read_text()),
        source_hashes={
            p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sources
        },
        errors=[],
        cloud_observations=[],
        restored=False,
        original_replicas=originals,
    )
    for p in sources:
        dest = output / "sources" / p.relative_to(ROOT)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(p.read_bytes())
    data["actors_before"] = {r: inspect.deployment(r) for r in ROLES}
    data["cloud_before"] = actor(config, "cloud", "mosquitto")
    with ExitStack() as stack:
        prefix = [
            "kubectl",
            "--context",
            config["cloud"]["context"],
            "-n",
            config["cloud"]["namespace"],
        ]
        port = stack.enter_context(port_forward(prefix, "mosquitto", 1883))
        secret = azure_targets.security(config["cloud"], args.azure_session)
        assert secret is not None
        try:
            print(
                "Pausing the owned Modbus adapter; retaining its volume and source history",
                flush=True,
            )
            scale(config, "edge", "modbus-data-subscriber", 0)
            time.sleep(profile()["settle_s"])
            before = inspect.deployment("decision-agent-stub")
            data["initial"] = probe(config, before["pod"], "inventory")
            if data["initial"]["errors"] or set(data["initial"]["inventory"]["templates"]) != set(
                profile()["topics"]
            ):
                raise RuntimeError("Current positioned state templates unavailable")
            print("Restarting the consumer with its existing inbox and position guards", flush=True)
            since = datetime.now(UTC).isoformat()
            scale(config, "edge", "decision-agent-stub", 0)
            scale(config, "edge", "decision-agent-stub", 1)
            consumer = inspect.deployment("decision-agent-stub")
            data["consumer_under_test"] = consumer
            ready_started = time.monotonic()
            ready_until = ready_started + 90
            while True:
                receipts = [
                    r
                    for r in log_rows(config, "edge", consumer["pod"], since)
                    if r.get("event") == "decision_agent_ready"
                ]
                if receipts:
                    data["consumer_ready"] = dict(
                        source=consumer,
                        receipt=receipts[-1],
                        wait_s=time.monotonic() - ready_started,
                    )
                    break
                if time.monotonic() > ready_until:
                    raise TimeoutError("Actual consumer subscriptions not confirmed")
                time.sleep(0.2)
            data["restarted"] = probe(config, consumer["pod"], "inventory")
            print("Running live MQTT state cases and observing the cloud broker", flush=True)
            with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runtime:
                runtime.run(
                    capture_live(
                        config,
                        port,
                        deb64(secret["data"]["mqtt-observer-password"]),
                        consumer["pod"],
                        data["initial"]["inventory"],
                        data,
                    )
                )
            save(output / "evidence.json", data)
            print("Checking exact boundaries in private in-container databases", flush=True)
            data["component"] = probe(config, consumer["pod"], "component")
            if data["component"]["errors"]:
                raise RuntimeError("Incomplete isolated boundary probe")
        except (Exception, KeyboardInterrupt) as exc:
            data["errors"].append(type(exc).__name__)
            data["error_location"] = [
                dict(file=Path(f.filename).name, line=f.lineno, function=f.name)
                for f in traceback.extract_tb(exc.__traceback__)
            ]
            print("C05 capture incomplete: " + type(exc).__name__, flush=True)
        finally:
            try:
                for role in ROLES:
                    scale(config, "edge", role, originals[role])
                data["actors_after"] = {r: inspect.deployment(r) for r in ROLES}
                data["cloud_after"] = actor(config, "cloud", "mosquitto")
                if "initial" in data and not data["initial"]["errors"]:
                    old = {r["topic"]: r for r in data["initial"]["inventory"]["positions"]}
                    end = time.monotonic() + 60
                    while time.monotonic() < end:
                        restored = probe(
                            config, data["actors_after"]["decision-agent-stub"]["pod"], "inventory"
                        )
                        data["restoration"] = restored
                        current = {
                            r["topic"]: r
                            for r in restored.get("inventory", {}).get("positions", [])
                        }
                        if not restored["errors"] and all(
                            t in current
                            and current[t]["producer"] == old[t]["producer"]
                            and current[t]["epoch"] > old[t]["epoch"]
                            and restored["inventory"]["templates"]
                            .get(s, {})
                            .get("eirvah:position", {})
                            .get("epoch")
                            == current[t]["epoch"]
                            and 0
                            <= restored["after"]["clock"]["wall"]
                            - datetime.fromisoformat(
                                restored["inventory"]["templates"][s]["sosa:resultTime"]
                            ).timestamp()
                            <= profile()["max_age_s"]
                            for s, t in profile()["topics"].items()
                        ):
                            data["restored"] = True
                            break
                        time.sleep(0.5)
                    if not data["restored"]:
                        data["errors"].append("Fresh source epochs not confirmed")
            except (Exception, KeyboardInterrupt) as exc:
                data["errors"].append("Restoration: " + type(exc).__name__)
            save(output / "evidence.json", data)
    checks = check_case(
        data,
        deployment,
        data["manifest"],
        **azure_targets.oracle_options(args, deployment["config"]),
    )
    status = (
        "fail"
        if any(r["status"] == "fail" for r in checks)
        else "unknown"
        if any(r["status"] != "pass" for r in checks)
        else "pass"
    )
    save(
        output / "report.json",
        dict(
            kind="two_cluster_state",
            state=data,
            outcome=status,
            profile=profile()["id"],
            whole_study="unknown",
            checks=checks,
        ),
    )
    (output / "report.md").write_text(
        "# Two-cluster C05 state checks\n\nSelected verdict: **"
        + status
        + "**. Whole study: **unknown**.\n\n"
        + profile()["scope"]
        + "\n\n| Check | Verdict |\n| --- | --- |\n"
        + "\n".join("| " + r["check"] + " | " + r["status"] + " |" for r in checks)
        + "\n"
    )
    print(json.dumps(dict(outcome=status, report=str(output / "report.md")), indent=2))
    raise SystemExit(0 if status == "pass" else 1 if status == "fail" else 2)


if __name__ == "__main__":
    main()

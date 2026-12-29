"""Replay verified native E2 inputs across the owned two-cluster deployment."""

from __future__ import annotations

import argparse
import asyncio
import copy
import hashlib
import json
import traceback
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import aiomqtt
import azure_e0_targets as azure_targets
import nats
from decision_agent_stub.service import ProductionModeRule  # type: ignore[import-untyped]
from e0_capture import Cluster, save
from e2_command_response import SOURCES as COMMAND_SOURCES
from e2_command_response import exercise, select_commands
from e2_native import evaluate as evaluate_native
from e2_semantics import capture_quality
from eirvah_contracts.envelope import NATSEnvelope
from eirvah_contracts.observation import load_bindings, validate_observation
from eirvah_contracts.signals import RawSignalEnvelope
from eirvah_contracts.ulid import generate_correlation_id
from interoperability import (
    PROFILE as GOLDEN,
)
from interoperability import (
    ROOT,
    command_meaning,
    digest,
    load_profile,
    run_case,
    settings,
)
from scenario import port_forward
from two_cluster_deployment import deb64, set_host
from two_cluster_e2_checks import PROFILE, check_case, profile
from two_cluster_recovery import prepare, setup

PROBE = r"""
import json,sys,hashlib,os
from pathlib import Path
paths=json.load(sys.stdin)
root=Path('/workspace')
print(json.dumps(dict(host=os.environ.get('HOSTNAME'),hashes={p:hashlib.sha256((root/p).read_bytes()).hexdigest() for p in paths})))
"""
COMMAND_ACTORS = profile()["actors"][:5]


def code_probes(cluster: Cluster, inventory: dict[str, Any]) -> list[dict[str, Any]]:
    probes = []
    for source in inventory["pods"].values():
        role = source["component"]
        directory = "actuation-control-orchestrator" if role == "broker-link" else role
        files = list((ROOT / "services" / directory / "src").glob("**/*.py"))
        files.extend((ROOT / "libs/eirvah-contracts/src/eirvah_contracts").glob("*.py"))
        paths = sorted(p.relative_to(ROOT).as_posix() for p in files)
        packet = json.loads(
            cluster.target(role).run(
                "exec", "-i", source["pod"], "--", "python", "-c", PROBE, input=json.dumps(paths)
            )
        )
        if packet["host"] != source["pod"] or any(
            digest(ROOT / p) != h for p, h in packet["hashes"].items()
        ):
            raise RuntimeError("Deployed E2 code differs from pinned checkout: " + role)
        probes.append(dict(source=source, **packet))
    return probes


class Replay:
    def __init__(
        self,
        data: dict[str, Any],
        r: Cluster,
        ports: dict[str, int],
        credentials: dict[str, Any],
        cloud: dict[str, Any],
        output: Path,
    ) -> None:
        self.data, self.cluster, self.ports, self.credentials, self.cloud, self.output = (
            data,
            r,
            ports,
            credentials,
            cloud,
            output,
        )
        self.tasks: list[asyncio.Task[Any]] = []

    async def observe(self, zone: str, ready: asyncio.Event) -> None:
        user = self.credentials["mqtt_username"] if zone == "edge" else "observer"
        password = (
            self.credentials["mqtt_password"]
            if zone == "edge"
            else deb64(self.cloud["data"]["mqtt-observer-password"])
        )
        async with aiomqtt.Client(
            "127.0.0.1", self.ports[zone + "-mqtt"], username=user, password=password
        ) as client:
            for signal in load_profile(GOLDEN)["signals"].values():
                await client.subscribe(signal["topic"], qos=1)
            ready.set()
            async for message in client.messages:
                rows = self.data["observations"][zone]
                if len(rows) > 20000:
                    raise RuntimeError("E2 observation capacity exceeded")
                rows.append(dict(topic=str(message.topic), payload=json.loads(message.payload)))

    async def run(self) -> None:
        events = [asyncio.Event(), asyncio.Event()]
        self.tasks = [
            asyncio.create_task(self.observe(z, e))
            for z, e in zip(("edge", "cloud"), events, strict=True)
        ]
        try:
            await asyncio.wait_for(asyncio.gather(*(e.wait() for e in events)), 20)
            nc = await nats.connect(f"nats://127.0.0.1:{self.ports['nats']}")

            async def deadletter(message: Any) -> None:
                self.data["dlq"].append(json.loads(message.data))

            await nc.subscribe("uns.dlq.telemetry", cb=deadletter)
            await nc.flush()
            golden = load_profile(GOLDEN)
            canonical = {p: ProductionModeRule(settings(golden)) for p in golden["protocols"]}
            baseline = {p: ProductionModeRule(settings(golden)) for p in golden["protocols"]}
            try:
                for original in self.data["native"]["rows"]:
                    at = datetime.now(UTC)
                    packet = copy.deepcopy(original["raw"])
                    packet["correlation_id"] = generate_correlation_id()
                    for key in profile()["replay_rebased_fields"]:
                        packet["payload"][key] = at.isoformat()
                    RawSignalEnvelope.model_validate(packet["payload"])
                    entry = dict(
                        protocol=original["protocol"],
                        case=original["case"],
                        signal=original["signal"],
                        source_observation=original["raw"]["correlation_id"],
                        input=packet,
                    )
                    self.data["replay_rows"].append(entry)
                    await nc.publish(
                        "uns.ingress.raw",
                        NATSEnvelope.model_validate(packet).model_dump_json().encode(),
                    )
                    await nc.flush()
                    cid = packet["correlation_id"]

                    async def wait_reply(
                        selected: dict[str, Any] = original, identifier: str = cid
                    ) -> None:
                        while True:
                            if selected["sample"].get("expected_error"):
                                if any(d["correlation_id"] == identifier for d in self.data["dlq"]):
                                    return
                            elif all(
                                any(
                                    r["payload"].get("eirvah:correlationId") == identifier
                                    for r in self.data["observations"][z]
                                )
                                for z in ("edge", "cloud")
                            ):
                                return
                            for task in self.tasks:
                                if task.done():
                                    task.result()
                            await asyncio.sleep(0.05)

                    await asyncio.wait_for(wait_reply(), profile()["data_drain_s"])
                    if original["signal"] == "speed" and not original["sample"].get(
                        "expected_error"
                    ):
                        observed = next(
                            r
                            for r in self.data["observations"]["cloud"]
                            if r["payload"].get("eirvah:correlationId") == cid
                        )
                        observation = validate_observation(
                            observed["topic"],
                            observed["payload"],
                            load_bindings(ROOT / "config/eirvah-line-a.jsonld"),
                        )
                        now = at + timedelta(milliseconds=100)
                        entry["command"] = command_meaning(
                            canonical[original["protocol"]].update(
                                speed=float(observation.has_simple_result), observed_at=at, now=now
                            )
                        )
                        entry["baseline_command"] = command_meaning(
                            baseline[original["protocol"]].update(
                                speed=float(original["baseline"]["value"]), observed_at=at, now=now
                            )
                        )
                    save(self.output / "evidence.json", self.data)
                    print(
                        f"E2 deployed replay: {original['protocol']}/{original['case']}/{original['signal']}",
                        flush=True,
                    )
            finally:
                await nc.close()
        finally:
            for task in self.tasks:
                task.cancel()
            await asyncio.gather(*self.tasks, return_exceptions=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deployment", type=Path, required=True)
    parser.add_argument("--native-run", type=Path, required=True)
    azure_targets.arguments(parser)
    args = parser.parse_args()
    azure_targets.validate_arguments(args)
    deployment, routing = prepare(args.deployment, azure_session=args.azure_session)
    native_path = args.native_run / "evidence.json"
    native = json.loads(native_path.read_text())
    if evaluate_native(native)["native_case"] != "pass" or not native.get(
        "source_addition_requested"
    ):
        parser.error("A current independently passing native run with source addition is required")
    output = azure_targets.output_path(
        args, args.deployment / ("e2-" + datetime.now(UTC).strftime("%Y-%m-%dT%H-%M-%S-%fZ"))
    )
    output.mkdir(parents=True)
    command_output = output / "commands"
    command_output.mkdir()
    (output / "native-input.json").write_bytes(native_path.read_bytes())
    save(output / "profile.json", profile())
    sources = [Path(__file__), ROOT / "scripts/two_cluster_e2_checks.py", PROFILE, *COMMAND_SOURCES]
    for p in sources:
        dst = output / "sources" / p.relative_to(ROOT)
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(p.read_bytes())
    data: dict[str, Any] = dict(
        kind="two_cluster_e2",
        profile_sha256=digest(PROFILE),
        deployment=deployment,
        manifest=json.loads((args.deployment / "architecture.json").read_text()),
        native=native,
        native_content_sha256=hashlib.sha256(
            json.dumps(native, sort_keys=True).encode()
        ).hexdigest(),
        golden=run_case(load_profile(GOLDEN)),
        quality=capture_quality(),
        replay_rows=[],
        observations={"edge": [], "cloud": []},
        dlq=[],
        errors=[],
        restored=False,
    )
    commands: dict[str, Any] = dict(
        mode="paired_replay_to_simulated_process",
        errors=[],
        controller_restored=False,
        rows=[],
        native_input=str((output / "native-input.json").resolve()),
        native_sha256=digest(native_path),
        source_hashes={p.relative_to(ROOT).as_posix(): digest(p) for p in COMMAND_SOURCES},
    )
    data["commands"] = commands
    cfg = deployment["config"]
    cluster = Cluster(cfg["edge"]["context"], cfg["edge"]["namespace"], routing["components"])
    consumer = cluster.target("decision-agent-stub")
    replicas = json.loads(consumer.run("get", "deployment", "decision-agent-stub", "-o", "json"))[
        "spec"
    ]["replicas"]
    if replicas != 1:
        parser.error("One active owned consumer required")
    with ExitStack() as stack:
        ports = {}
        for zone, service, port, key in [
            ("edge", "rabbitmq", 5672, "amqp"),
            ("edge", "nats", 4222, "nats"),
            ("edge", "opcua-simulator", 4840, "opcua"),
            ("edge", "mosquitto", 1883, "edge-mqtt"),
            ("cloud", "mosquitto", 1883, "cloud-mqtt"),
        ]:
            prefix = ["kubectl", "--context", cfg[zone]["context"], "-n", cfg[zone]["namespace"]]
            ports[key] = stack.enter_context(port_forward(prefix, service, port))
        edge = azure_targets.security(cfg["edge"], args.azure_session)
        cloud = azure_targets.security(cfg["cloud"], args.azure_session)
        assert edge is not None and cloud is not None
        amqp = deb64(set_host(edge["data"]["experiment-amqp-url"], "127.0.0.1", ports["amqp"]))
        replay = Replay(data, cluster, ports, setup(cluster), cloud, output)
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runtime:
            try:
                consumer.run("scale", "deployment/decision-agent-stub", "--replicas=0")
                consumer.run(
                    "wait",
                    "--for=delete",
                    "pod",
                    "-l",
                    "app.kubernetes.io/name=decision-agent-stub",
                    "--timeout=90s",
                    timeout=100,
                )
                data["inventory_before"] = cluster.inventory(profile()["actors"])
                data["code_probes"] = code_probes(cluster, data["inventory_before"])
                runtime.run(replay.run())
                commands["inventory_before"] = cluster.inventory(COMMAND_ACTORS)
                runtime.run(
                    exercise(
                        cluster,
                        amqp,
                        ports["opcua"],
                        select_commands(native),
                        commands,
                        command_output,
                    )
                )
                from deployment_evidence import capture_link

                data["cloud_receipts"] = capture_link(cfg, "cloud")
                commands["inventory_after"] = cluster.inventory(COMMAND_ACTORS)
                data["inventory_after"] = cluster.inventory(profile()["actors"])
            except (Exception, KeyboardInterrupt) as exc:
                data["errors"].append(type(exc).__name__)
                data["error_location"] = [
                    dict(file=Path(f.filename).name, line=f.lineno, function=f.name)
                    for f in traceback.extract_tb(exc.__traceback__)
                ]
                commands["errors"].append(type(exc).__name__)
                print("E2 capture incomplete: " + type(exc).__name__, flush=True)
            finally:
                try:
                    consumer.run(
                        "scale", "deployment/decision-agent-stub", "--replicas=" + str(replicas)
                    )
                    consumer.run(
                        "rollout",
                        "status",
                        "deployment/decision-agent-stub",
                        "--timeout=180s",
                        timeout=190,
                    )
                    commands["controller_restored"] = True
                except (Exception, KeyboardInterrupt):
                    data["errors"].append("Consumer restoration not confirmed")
                data["restored"] = commands["controller_restored"] and (
                    not commands.get("original_setpoint")
                    or commands.get("setpoint_restoration", {}).get("confirmed", False)
                )
                save(output / "evidence.json", data)
                save(
                    output / "restoration.json",
                    dict(
                        restored=data["restored"],
                        errors=data["errors"],
                        consumer_replicas=replicas,
                        setpoint=commands.get("setpoint_restoration"),
                    ),
                )
    checks = check_case(
        data,
        deployment,
        data["manifest"],
        **azure_targets.oracle_options(args, deployment["config"]),
    )
    status = (
        "fail"
        if any(c["status"] == "fail" for c in checks)
        else "unknown"
        if any(c["status"] != "pass" for c in checks)
        else "pass"
    )
    report = dict(
        kind="two_cluster_e2",
        e2=data,
        outcome=status,
        profile="two-cluster-e2-staged",
        whole_study="unknown",
        checks=checks,
    )
    save(output / "report.json", report)
    (output / "report.md").write_text(
        "# Staged two-cluster E2\n\nSelected verdict: **"
        + status
        + "**. Whole study: **unknown**.\n\n"
        + profile()["scope"]
        + "\n\n| Check | Verdict |\n| --- | --- |\n"
        + "\n".join("| " + c["check"] + " | " + c["status"] + " |" for c in checks)
        + "\n",
        encoding="utf-8",
    )
    print(json.dumps(dict(outcome=status, report=str(output / "report.md")), indent=2))
    raise SystemExit(0 if status == "pass" else 1 if status == "fail" else 2)


if __name__ == "__main__":
    main()

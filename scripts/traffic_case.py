"""Bounded C11 rehearsal on the owned two-cluster fixture; restores controls and services."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import time
import traceback
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import aio_pika
import aiomqtt
import azure_e0_targets as azure_targets
import nats
from control import build_command, send
from e0_capture import Cluster, save
from eirvah_contracts.envelope import NATSEnvelope
from eirvah_contracts.signals import RawSignalEnvelope
from eirvah_contracts.ulid import generate_correlation_id
from fault_case import FaultRun
from recovery_case import READ_DATABASE, RecoveryRun
from scenario import port_forward
from traffic_checks import PROFILE, ROLES, ROOT, check_case, profile
from two_cluster_deployment import deb64
from two_cluster_recovery import prepare, setup
from two_cluster_rehearsal import scale


def local_url(encoded: str, port: int) -> str:
    p = urlsplit(deb64(encoded))
    return urlunsplit((p.scheme, p.netloc.split("@")[0] + f"@127.0.0.1:{port}", p.path, "", ""))


class TrafficRun:
    def __init__(
        self,
        r: RecoveryRun,
        deployment: dict[str, Any],
        folder: Path,
        ports: dict[str, int],
        cloud_secret: dict[str, Any],
        credentials: dict[str, Any],
    ) -> None:
        self.r, self.output, self.config = r, r.output, deployment["config"]
        self.ports, self.secret, self.credentials = ports, cloud_secret, credentials
        self.p = profile()
        self.data: dict[str, Any] = dict(
            kind="two_cluster_traffic",
            profile_sha256=hashlib.sha256(PROFILE.read_bytes()).hexdigest(),
            deployment=deployment,
            manifest=json.loads((folder / "architecture.json").read_text()),
            data_inputs=[],
            mixed_commands=[],
            expired_commands=[],
            observations={"edge": [], "cloud": []},
            results=[],
            errors=[],
            restored=False,
        )
        self.tasks: list[asyncio.Task[Any]] = []
        self.load_ready = asyncio.Event()

    def persist(self) -> None:
        save(self.output / "evidence.json", self.data)

    def actor(self, role: str) -> dict[str, Any]:
        zone = ROLES[role]
        c = self.config[zone]
        cluster = Cluster(c["context"], c["namespace"])
        if role not in {"uns-contextualizer-orchestrator", "uns-auto-contextualizer"}:
            return RecoveryRun(cluster, self.output, "", 0, 0, self.p).deployment(role)
        pods = json.loads(
            cluster.run("get", "pods", "-l", "app.kubernetes.io/name=" + role, "-o", "json")
        )["items"]
        pods = [pod for pod in pods if not pod["metadata"].get("deletionTimestamp")]
        if not pods:
            raise RuntimeError("No active pipeline replicas")
        return dict(
            component=role,
            context=c["context"],
            namespace=c["namespace"],
            uid=",".join(sorted(pod["metadata"]["uid"] for pod in pods)),
            images=sorted(
                {v["imageID"] for pod in pods for v in pod["status"].get("containerStatuses", [])}
            ),
            volumes={},
            ready=all(
                v.get("ready", False)
                for pod in pods
                for v in pod["status"].get("containerStatuses", [])
            ),
            instances=[
                dict(pod=pod["metadata"]["name"], uid=pod["metadata"]["uid"]) for pod in pods
            ],
        )

    def pipeline_sources(self, role: str) -> None:
        actor = self.data["actors_before"][role]
        for instance in actor["instances"]:
            packet = json.loads(
                self.r.cluster.run(
                    "exec",
                    "-i",
                    instance["pod"],
                    "--",
                    "python",
                    "-c",
                    READ_DATABASE,
                    input=json.dumps(dict(role=role, kind="metadata")),
                )
            )
            if packet["host"] != instance["pod"]:
                raise RuntimeError("Pipeline probe attribution mismatch")
            if any(
                hashlib.sha256((ROOT / path).read_bytes()).hexdigest() != h
                for path, h in packet["hashes"].items()
            ):
                raise RuntimeError("Deployed pipeline source differs from checkout")
            self.r.data.setdefault("actor_samples", []).append(
                dict(actor=actor, hashes=packet["hashes"], clock=packet["clock"], instance=instance)
            )

    def queues(self, zone: str) -> list[dict[str, Any]]:
        c = self.config[zone]
        raw = Cluster(c["context"], c["namespace"]).run(
            "exec",
            "deployment/rabbitmq",
            "--",
            "rabbitmqctl",
            "list_queues",
            "name",
            "messages_ready",
            "messages_unacknowledged",
            "arguments",
            "--formatter",
            "json",
            timeout=45,
        )
        return [
            r
            for r in json.loads(raw)
            if r["name"]
            in (
                "eirvah.actuation.requests",
                "eirvah.link.requests",
                "eirvah.link.writes",
                "eirvah.link.replies",
                "eirvah.link.results",
            )
        ]

    async def watch(self, zone: str, ready: asyncio.Event) -> None:
        password = (
            self.credentials["mqtt_password"]
            if zone == "edge"
            else deb64(self.secret["data"]["mqtt-observer-password"])
        )
        username = self.credentials["mqtt_username"] if zone == "edge" else "observer"
        async with aiomqtt.Client(
            "127.0.0.1", self.ports[zone + "-mqtt"], username=username, password=password
        ) as client:
            await client.subscribe(self.p["topic"], qos=1)
            await client.subscribe(
                "uniza/zilina/factory1/line_a/inspector/inspector_01/bottle_inspection", qos=1
            )
            ready.set()
            async for message in client.messages:
                rows = self.data["observations"][zone]
                if len(rows) >= 20000:
                    raise RuntimeError("MQTT capture capacity exceeded")
                rows.append(
                    dict(
                        topic=str(message.topic),
                        payload=json.loads(message.payload),
                        received_ns=time.perf_counter_ns(),
                    )
                )

    async def replies(self, ready: asyncio.Event) -> None:
        async with await aio_pika.connect_robust(self.r.amqp) as connection:
            channel = await connection.channel()
            exchange = await channel.get_exchange("eirvah.actuation.results")
            queue = await channel.declare_queue(exclusive=True, auto_delete=True)
            await queue.bind(exchange, routing_key="actuation.result")
            ready.set()
            async with queue.iterator() as iterator:
                async for message in iterator:
                    async with message.process():
                        if len(self.data["results"]) >= 2000:
                            raise RuntimeError("Result capture capacity exceeded")
                        self.data["results"].append(json.loads(message.body))

    async def capacity(self) -> None:
        print("C11: isolated queue capacity", flush=True)
        queues = await asyncio.to_thread(self.queues, "cloud")
        args = {
            a[0]: a[2]
            for a in next(q for q in queues if q["name"] == "eirvah.link.requests")["arguments"]
        }
        self.data["deployed_policy"] = args
        c: dict[str, Any] = dict(arguments=args, attempts=[], drained=[], deleted=False)
        self.data["capacity"] = c
        name = "eirvah.link.c11." + generate_correlation_id().lower()
        c["name"] = name
        async with await aio_pika.connect_robust(
            local_url(self.secret["data"]["link-amqp-url"], self.ports["cloud-rabbit"])
        ) as connection:
            channel = await connection.channel(publisher_confirms=True)
            queue = await channel.declare_queue(
                name, durable=False, auto_delete=False, arguments=args
            )
            exchange = await channel.declare_exchange(name, aio_pika.ExchangeType.DIRECT)
            await queue.bind(exchange, routing_key=name)
            try:
                for i in range(args["x-max-length"] + self.p["capacity_extra"]):
                    identifier = str(i)
                    try:
                        confirmation = await exchange.publish(
                            aio_pika.Message(identifier.encode(), user_id="broker-link"),
                            routing_key=name,
                        )
                        status = "ack" if confirmation is not None else "unknown"
                    except aio_pika.exceptions.DeliveryError:
                        status = "nack"
                    c["attempts"].append(dict(id=identifier, status=status))
                # RobustChannel returns a cached object for passive declarations.
                # Queue.declare() performs a fresh broker round trip with unchanged arguments.
                c["ready_before_drain"] = (await queue.declare()).message_count
                while True:
                    message = await queue.get(fail=False)
                    if message is None:
                        break
                    c["drained"].append(message.body.decode())
                    await message.ack()
                c["ready_after_drain"] = (await queue.declare()).message_count
            finally:
                await queue.delete(if_unused=False, if_empty=False)
                await exchange.delete(if_unused=False)
                c["deleted"] = True
        self.persist()

    async def load(self) -> None:
        async with await nats.connect(f"nats://127.0.0.1:{self.ports['nats']}") as nc:
            self.data["load_started_ns"] = time.perf_counter_ns()
            self.load_ready.set()
            started = time.perf_counter()
            for i in range(self.p["data_count"]):
                now = datetime.now(UTC)
                signal = RawSignalEnvelope(
                    source_endpoint="experiment://c11",
                    node_id=self.p["node"],
                    value=i,
                    value_type="int64",
                    quality="good",
                    source_timestamp=now,
                    server_timestamp=now,
                    received_at=now,
                )
                envelope = NATSEnvelope(
                    correlation_id=generate_correlation_id(), payload=signal.model_dump(mode="json")
                )
                self.data["data_inputs"].append(envelope.model_dump(mode="json"))
                await nc.publish("uns.ingress.raw", envelope.model_dump_json().encode())
                await asyncio.sleep(
                    max(0, (i + 1) / self.p["data_rate"] - (time.perf_counter() - started))
                )
            await nc.flush()
            self.data["load_finished_ns"] = time.perf_counter_ns()
        self.persist()

    async def commands(self) -> None:
        await self.load_ready.wait()
        scheduled = time.perf_counter()
        for i in range(self.p["command_count"]):
            await asyncio.sleep(
                max(0, scheduled + i * self.p["command_interval_s"] - time.perf_counter())
            )
            command = build_command("conveyor", "speed", 0.4 if i % 2 == 0 else 0.6)
            start = time.perf_counter_ns()
            entry = dict(command=command.model_dump(mode="json"), started_ns=start)
            self.data["mixed_commands"].append(entry)
            entry["result"] = await send(command, self.r.amqp)
            entry["elapsed_s"] = (time.perf_counter_ns() - start) / 1e9
            entry["native"] = await asyncio.to_thread(self.r.source)
            self.persist()

    async def run(self) -> None:
        self.data["actors_before"] = {r: self.actor(r) for r in ROLES}
        self.data["queues_before"] = {z: self.queues(z) for z in ("edge", "cloud")}
        if any(
            q["messages_ready"] + q["messages_unacknowledged"]
            for rows in self.data["queues_before"].values()
            for q in rows
        ):
            raise RuntimeError("Existing command backlog must drain before this bounded capture")
        for role in (
            "uns-contextualizer-orchestrator",
            "uns-auto-contextualizer",
            "data-converter",
            "mqtt-uns-publisher",
        ):
            if role in {"uns-contextualizer-orchestrator", "uns-auto-contextualizer"}:
                self.pipeline_sources(role)
            else:
                self.r.read(role, "metadata")
        initial = self.r.source()
        self.r.data["original_controls"] = initial["state"]["block"]["conveyor"]
        self.r.source_since = initial["last_serial"]
        self.r.effect_since = initial["last_effect"]
        self.persist()
        await self.r.wait(self.r.source, lambda s: s["pending"] == 0)
        await self.r.scale("decision-agent-stub", 0)
        if initial["state"]["block"]["conveyor"]["faulted"]:
            await self.r.control("reset")
        await self.r.control("stop")
        events = [asyncio.Event() for _ in range(3)]
        self.tasks = [
            asyncio.create_task(self.watch("edge", events[0])),
            asyncio.create_task(self.watch("cloud", events[1])),
            asyncio.create_task(self.replies(events[2])),
        ]
        await asyncio.wait_for(asyncio.gather(*(e.wait() for e in events)), 20)
        await self.capacity()
        print("C11: mixed industrial data, events and commands", flush=True)
        await self.r.control("start")
        await asyncio.gather(self.load(), self.commands())
        await self.r.control("stop")
        source = await asyncio.to_thread(self.r.source)
        self.data["mixed_source"] = source
        self.data["inspection_overlap"] = [
            row["id"]
            for row in source["events"]
            if any(
                p["topic"].endswith("/bottle_inspection")
                and json.loads(p["payload"]["sosa:hasSimpleResult"])["inspection_id"] == row["id"]
                for p in self.data["observations"]["cloud"]
            )
        ]
        end = time.monotonic() + self.p["drain_s"]
        expected = {r["correlation_id"] for r in self.data["data_inputs"]}
        while time.monotonic() < end:
            if all(
                expected
                <= {r["payload"].get("eirvah:correlationId") for r in self.data["observations"][z]}
                for z in ("edge", "cloud")
            ):
                break
            await asyncio.sleep(0.2)
        self.persist()
        print("C11: cloud command broker outage", flush=True)
        await asyncio.to_thread(scale, self.config, "cloud", "rabbitmq", 0)
        before = await asyncio.to_thread(self.r.source)
        self.data["outage"] = dict(zone="cloud", replicas=0, source_before=before)
        async with await aio_pika.connect_robust(self.r.amqp) as connection:
            channel = await connection.channel()
            exchange = await channel.get_exchange("eirvah.actuation.commands")
            for _i in range(self.p["expired_count"]):
                now = datetime.fromtimestamp(before["clock"]["wall"], UTC)
                command = build_command("conveyor", "speed", 0.5).model_copy(
                    update=dict(requested_at=now, deadline=now + timedelta(seconds=10))
                )
                self.data["expired_commands"].append(dict(command=command.model_dump(mode="json")))
                await exchange.publish(
                    aio_pika.Message(
                        command.model_dump_json().encode(),
                        user_id="experiment-driver",
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    ),
                    routing_key="eirvah.actuation.requests",
                )
        self.data["outage"]["edge_pending"] = sum(
            q["messages_ready"] + q["messages_unacknowledged"]
            for q in await asyncio.to_thread(self.queues, "edge")
            if q["name"] == "eirvah.actuation.requests"
        )
        await asyncio.sleep(self.p["outage_hold_s"])
        self.data["outage"]["held_clock"] = (await asyncio.to_thread(self.r.source))["clock"]
        self.persist()
        await asyncio.to_thread(scale, self.config, "cloud", "rabbitmq", 1)
        started = time.perf_counter()
        ids = {c["command"]["correlation_id"] for c in self.data["expired_commands"]}
        while time.perf_counter() - started < self.p["drain_s"]:
            if ids <= {r.get("correlation_id") for r in self.data["results"]}:
                break
            await asyncio.sleep(0.5)
        self.data["outage"]["elapsed_after_ready_s"] = time.perf_counter() - started
        self.data["outage"]["source_after"] = await asyncio.to_thread(self.r.source)
        self.data["queues_after"] = {
            z: await asyncio.to_thread(self.queues, z) for z in ("edge", "cloud")
        }
        all_ids = [
            c["command"]["correlation_id"]
            for c in self.data["mixed_commands"] + self.data["expired_commands"]
        ]
        self.data["writer"] = await asyncio.to_thread(
            self.r.read, "actuation-signal-publisher", "writer", ids=all_ids
        )
        self.data["writer_journal"] = await asyncio.to_thread(FaultRun(self.r).journal)
        for task in self.tasks:
            if task.done():
                task.result()
        self.persist()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deployment", type=Path, required=True)
    azure_targets.arguments(parser)
    args = parser.parse_args()
    azure_targets.validate_arguments(args)
    deployment, routing = prepare(args.deployment, azure_session=args.azure_session)
    cfg = deployment["config"]
    output = azure_targets.output_path(
        args, args.deployment / ("traffic-" + datetime.now(UTC).strftime("%Y-%m-%dT%H-%M-%S-%fZ"))
    )
    output.mkdir(parents=True)
    save(output / "profile.json", profile())
    save(
        output / "sources.json",
        {
            p: hashlib.sha256((ROOT / p).read_bytes()).hexdigest()
            for p in (
                "scripts/traffic_case.py",
                "scripts/traffic_checks.py",
                "config/architecture/two-cluster-traffic.json",
            )
        },
    )
    cluster = Cluster(cfg["edge"]["context"], cfg["edge"]["namespace"], routing["components"])
    with ExitStack() as stack:
        ports = {}
        for zone, service, port, name in [
            ("edge", "rabbitmq", 5672, "rabbit"),
            ("cloud", "rabbitmq", 5672, "rabbit"),
            ("edge", "mosquitto", 1883, "mqtt"),
            ("cloud", "mosquitto", 1883, "mqtt"),
            ("edge", "nats", 4222, "nats"),
            ("edge", "modbus-simulator", 5020, "native"),
        ]:
            prefix = ["kubectl", "--context", cfg[zone]["context"], "-n", cfg[zone]["namespace"]]
            ports[zone + "-" + name] = stack.enter_context(port_forward(prefix, service, port))
        ports["nats"] = ports["edge-nats"]
        edge = azure_targets.security(cfg["edge"], args.azure_session)
        cloud = azure_targets.security(cfg["cloud"], args.azure_session)
        assert edge is not None and cloud is not None
        r = RecoveryRun(
            cluster,
            output,
            local_url(edge["data"]["experiment-amqp-url"], ports["edge-rabbit"]),
            0,
            ports["edge-native"],
            profile(),
            command_gate="broker-link",
            bind_build=True,
        )
        runner = TrafficRun(
            r, deployment, args.deployment, ports, cloud, setup(cluster, args.azure_session)
        )
        counts = {}
        for role, zone in [("decision-agent-stub", "edge"), ("rabbitmq", "cloud")]:
            binding = cfg[zone]
            dep = json.loads(
                Cluster(binding["context"], binding["namespace"]).run(
                    "get", "deployment", role, "-o", "json"
                )
            )
            counts[role] = dep["spec"]["replicas"]
            if counts[role] != 1:
                raise ValueError("One active owned broker and consumer required")
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runtime:
            try:
                runtime.run(runner.run())
            except (Exception, KeyboardInterrupt) as exc:
                runner.data["error_location"] = dict(
                    type=type(exc).__name__,
                    frames=[
                        dict(file=Path(f.filename).name, line=f.lineno, function=f.name)
                        for f in traceback.extract_tb(exc.__traceback__)
                    ],
                )
                runner.data["errors"].append(type(exc).__name__)
                print("C11 capture incomplete: " + type(exc).__name__, flush=True)
            finally:
                for task in runner.tasks:
                    task.cancel()

                async def close_tasks() -> None:
                    await asyncio.gather(*runner.tasks, return_exceptions=True)

                runtime.run(close_tasks())
                errors = []
                try:
                    scale(cfg, "cloud", "rabbitmq", counts["rabbitmq"])
                except (Exception, KeyboardInterrupt):
                    errors.append("cloud broker restoration not confirmed")
                try:
                    runtime.run(r.restore_controls())
                except (Exception, KeyboardInterrupt):
                    errors.append("controls restoration not confirmed")
                try:
                    runtime.run(r.scale("decision-agent-stub", counts["decision-agent-stub"]))
                except (Exception, KeyboardInterrupt):
                    errors.append("consumer restoration not confirmed")
                runner.data["errors"].extend(errors)
                runner.data["restored"] = not errors
        try:
            runner.data["actors_after"] = {role: runner.actor(role) for role in ROLES}
        except (Exception, KeyboardInterrupt):
            runner.data["errors"].append("final inventory unavailable")
        runner.data["actor_samples"] = r.data.get("actor_samples", [])
        runner.persist()
        save(
            output / "restoration.json",
            dict(restored=runner.data["restored"], errors=runner.data["errors"], replicas=counts),
        )
    checks = check_case(
        runner.data,
        deployment,
        runner.data["manifest"],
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
        kind="two_cluster_traffic",
        traffic=runner.data,
        outcome=status,
        profile="two-cluster-traffic",
        whole_study="unknown",
        checks=checks,
    )
    save(output / "report.json", report)
    (output / "report.md").write_text(
        "# Bounded C11 mixed traffic\n\nSelected verdict: **"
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

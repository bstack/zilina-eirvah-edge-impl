"""Bounded command-negative capture on the explicitly owned two-cluster fixture.

Approvals come from the deployed cloud validator. Administrative fault injection
uses loopback NATS forwards; approved-write probes still cross the RabbitMQ link.
Keys and operative signatures are never written to retained evidence.
"""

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

import azure_e0_targets as azure_targets
import nats
from control import build_command, send
from deployment_evidence import capture_link
from deployment_timing import ClockCapture
from e0_capture import Cluster, save
from eirvah_contracts.actuation import ActuationRequest, SignedEvidence
from eirvah_contracts.authorization import (
    AuthenticatedRequest,
    evidence_fingerprint,
    sign_approval,
    sign_ingress,
)
from eirvah_contracts.envelope import NATSEnvelope
from eirvah_contracts.ulid import generate_correlation_id
from scenario import port_forward
from two_cluster_command_negative_checks import PROFILE, check_case, profile
from two_cluster_contracts import native_writes, redacted
from two_cluster_deployment import deb64, set_host
from two_cluster_e2 import code_probes
from two_cluster_recovery import prepare
from two_cluster_rehearsal import scale

ROOT = Path(__file__).resolve().parents[1]


def envelope(command: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
    return NATSEnvelope(correlation_id=command["correlation_id"], payload=payload).model_dump(
        mode="json"
    )


def changed_frame(name: str, original: dict[str, Any], approval: dict[str, Any]) -> dict[str, Any]:
    """Change exactly the declared field, retaining the original signed binding."""
    command, evidence = copy.deepcopy(original), copy.deepcopy(approval)
    if name == "tampered_id":
        command["correlation_id"] = generate_correlation_id()
    elif name == "tampered_target":
        command["target_uns_topic"] = build_command("filler", "open").target_uns_topic
    elif name == "tampered_payload":
        command["requested_value"] = float(original["requested_value"]) + 1.0
    elif name == "tampered_deadline":
        command["deadline"] = (
            datetime.fromisoformat(command["deadline"]) + timedelta(seconds=60)
        ).isoformat()
    elif name == "tampered_requester":
        command["requester"] = "decision-agent-stub"
    elif name == "wrong_writer":
        evidence["writer"] = "unselected-writer"
    if name.startswith("missing_approval"):
        return envelope(command, {"command": command})
    return envelope(command, {"command": command, "approval": evidence})


class Capture:
    def __init__(
        self,
        data: dict[str, Any],
        cluster: Cluster,
        ports: dict[str, int],
        key: str,
        amqp: str,
        config: dict[str, Any],
    ) -> None:
        self.data, self.cluster, self.ports, self.key, self.amqp, self.config = (
            data,
            cluster,
            ports,
            key,
            amqp,
            config,
        )
        self.writer = next(
            p
            for p in data["inventory_before"]["pods"].values()
            if p["component"] == "actuation-signal-publisher"
        )

    def probe(self, component: str, after: int = 0) -> dict[str, Any]:
        source = next(
            p for p in self.data["inventory_before"]["pods"].values() if p["component"] == component
        )
        return self.cluster.probe(source["pod"], component, after)

    def begin(self) -> dict[str, Any]:
        return dict(
            writer_start=self.probe("actuation-signal-publisher"),
            native_before=self.cluster.native("temperature"),
            writes_before=native_writes(self.config),
        )

    def finish(self, row: dict[str, Any]) -> None:
        row["writer_end"] = self.probe(
            "actuation-signal-publisher", row["writer_start"]["remote"]["record_seq"]
        )
        row["native_after"] = self.cluster.native("temperature")
        row["writes_after"] = native_writes(self.config)
        commands = [row["original"], row["attempt"]]
        row["ledger"] = self.cluster.ledger(list({c["correlation_id"] for c in commands}))
        self.data["cases"].append(row)
        print("Captured " + row["id"], flush=True)

    async def request(self, port: str, subject: str, frame: dict[str, Any]) -> dict[str, Any]:
        client = await nats.connect(f"nats://127.0.0.1:{self.ports[port]}")
        try:
            reply = await client.request(subject, json.dumps(frame).encode(), timeout=8)
            result: dict[str, Any] = json.loads(reply.data)
            return result
        finally:
            await client.drain()

    async def validate(self, command: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
        req = ActuationRequest.model_validate(command)
        auth = AuthenticatedRequest(command=req, identity=sign_ingress(req, self.key))
        reply = await self.request(
            "cloud-nats", "act.work.validate", envelope(command, auth.model_dump(mode="json"))
        )
        if reply.get("status") != "ok" or reply.get("payload", {}).get("decision") != "approve":
            raise RuntimeError("deployed validator did not approve the fresh control command")
        approval = reply["payload"]["approval"]
        return approval, dict(
            command=command,
            reply=redacted(reply),
            fingerprint=evidence_fingerprint(SignedEvidence.model_validate(approval)),
        )

    async def approval_case(self, name: str) -> None:
        row = await asyncio.to_thread(self.begin)
        ttl = (
            profile()["expiry_deadline_s"]
            if name == "expired_after_approval"
            else profile()["deadline_s"]
        )
        req = build_command("temperature", "set", 27.0)
        req = req.model_copy(update={"deadline": req.requested_at + timedelta(seconds=ttl)})
        original = req.model_dump(mode="json")
        approval, admission = await self.validate(original)
        frame = changed_frame(name, original, approval)
        if name == "wrong_key":
            frame["payload"]["approval"] = sign_approval(
                req, "deliberately-wrong-approval-key-32-bytes", "actuation-signal-publisher"
            ).model_dump(mode="json")
        if name == "expired_after_approval":
            assert req.deadline is not None
            wait = (req.deadline - datetime.now(UTC)).total_seconds() + profile()[
                "expiry_wait_margin_s"
            ]
            await asyncio.sleep(max(0, wait))
        row.update(
            id=name,
            original=original,
            attempt=frame["payload"]["command"],
            admission=admission,
            frame=redacted(frame),
            route="edge-nats" if name == "missing_approval_edge" else "cloud-nats",
            sent_at=datetime.now(UTC).isoformat(),
        )
        reply = await self.request(row["route"], "act.work.write_signal", frame)
        row["reply"] = redacted(reply)
        row["received_at"] = datetime.now(UTC).isoformat()
        await asyncio.to_thread(self.finish, row)

    async def ingress_case(self, name: str) -> None:
        row = await asyncio.to_thread(self.begin)
        req = build_command("temperature", "set", 27.0)
        key = self.key if name == "altered_requester" else "deliberately-wrong-ingress-key-32-bytes"
        auth = AuthenticatedRequest(command=req, identity=sign_ingress(req, key)).model_dump(
            mode="json"
        )
        original = req.model_dump(mode="json")
        if name == "altered_requester":
            auth["command"]["requester"] = "decision-agent-stub"
        frame = envelope(auth["command"], auth)
        row.update(
            id=name,
            original=original,
            attempt=auth["command"],
            frame=redacted(frame),
            route="cloud-validator",
            sent_at=datetime.now(UTC).isoformat(),
        )
        row["reply"] = redacted(await self.request("cloud-nats", "act.work.validate", frame))
        row["received_at"] = datetime.now(UTC).isoformat()
        await asyncio.to_thread(self.finish, row)

    async def identity_case(self) -> None:
        row = await asyncio.to_thread(self.begin)
        req = build_command("temperature", "set", 24.0)
        req = req.model_copy(update={"deadline": req.requested_at + timedelta(seconds=30)})
        row.update(
            id="changed_payload_same_id", original=req.model_dump(mode="json"), route="edge-amqp"
        )
        row["first_result"] = await send(req, self.amqp)
        row["first_native"] = await asyncio.to_thread(self.cluster.native, "temperature")
        row["first_writes"] = await asyncio.to_thread(native_writes, self.config)
        row["first_ledger"] = await asyncio.to_thread(self.cluster.ledger, [req.correlation_id])
        altered = req.model_copy(update={"requested_value": 25.0})
        row["attempt"] = altered.model_dump(mode="json")
        row["sent_at"] = datetime.now(UTC).isoformat()
        row["reply"] = await send(altered, self.amqp)
        row["received_at"] = datetime.now(UTC).isoformat()
        row["original_replay"] = await send(req, self.amqp)
        await asyncio.to_thread(self.finish, row)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deployment", type=Path, required=True)
    azure_targets.arguments(parser)
    args = parser.parse_args()
    azure_targets.validate_arguments(args)
    deployment, routing = prepare(args.deployment, azure_session=args.azure_session)
    output = azure_targets.output_path(
        args,
        args.deployment
        / ("command-negatives-" + datetime.now(UTC).strftime("%Y-%m-%dT%H-%M-%S-%fZ")),
    )
    output.mkdir()
    config = deployment["config"]
    cluster = Cluster(config["edge"]["context"], config["edge"]["namespace"], routing["components"])
    data: dict[str, Any] = dict(
        profile_sha256=hashlib.sha256(PROFILE.read_bytes()).hexdigest(),
        deployment=deployment,
        manifest=json.loads((args.deployment / "architecture.json").read_text()),
        cases=[],
        errors=[],
        restored=False,
    )
    sources = [Path(__file__), PROFILE, ROOT / "scripts/two_cluster_command_negative_checks.py"]
    data["source_hashes"] = {
        p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in sources
    }
    for p in sources:
        dest = output / "sources" / p.relative_to(ROOT)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(p.read_bytes())
    consumer = cluster.target("decision-agent-stub")
    replicas = json.loads(consumer.run("get", "deployment", "decision-agent-stub", "-o", "json"))[
        "spec"
    ]["replicas"]
    if replicas != 1:
        parser.error("One active owned consumer required")
    clock = None
    original_setpoint = None
    with ExitStack() as stack:
        ports = {}
        for zone, service, port, name in [
            ("cloud", "nats", 4222, "cloud-nats"),
            ("edge", "nats", 4222, "edge-nats"),
            ("edge", "rabbitmq", 5672, "amqp"),
            ("edge", "opcua-simulator", 4840, "opcua"),
        ]:
            prefix = [
                "kubectl",
                "--context",
                config[zone]["context"],
                "-n",
                config[zone]["namespace"],
            ]
            ports[name] = stack.enter_context(port_forward(prefix, service, port))
        cluster.native_ports = {"opcua-simulator": ports["opcua"]}
        edge, cloud = (
            azure_targets.security(config["edge"], args.azure_session),
            azure_targets.security(config["cloud"], args.azure_session),
        )
        assert edge is not None and cloud is not None
        amqp = deb64(set_host(edge["data"]["experiment-amqp-url"], "127.0.0.1", ports["amqp"]))
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runtime:
            try:
                scale(config, "edge", "decision-agent-stub", 0)
                data["inventory_before"] = cluster.inventory(profile()["actors"])
                data["code_probes"] = code_probes(cluster, data["inventory_before"])
                capture = Capture(
                    data, cluster, ports, deb64(cloud["data"]["ingress-key"]), amqp, config
                )
                original_setpoint = cluster.native("temperature")["setpoint"]
                data["original_setpoint"] = original_setpoint
                data["journal_starts"] = {
                    r: capture.probe(r)
                    for r in ["actuation-signal-publisher", "actuation-event-validator"]
                }
                clock = ClockCapture(capture.writer)
                clock.start()
                for name in profile()["approval_cases"]:
                    runtime.run(capture.approval_case(name))
                    save(output / "evidence.json", data)
                for name in profile()["ingress_cases"]:
                    runtime.run(capture.ingress_case(name))
                    save(output / "evidence.json", data)
                runtime.run(capture.identity_case())
            except (Exception, KeyboardInterrupt) as exc:
                data["errors"].append(type(exc).__name__)
                data["error_location"] = [
                    dict(file=Path(f.filename).name, line=f.lineno, function=f.name)
                    for f in traceback.extract_tb(exc.__traceback__)
                ]
                print("Capture incomplete: " + type(exc).__name__, flush=True)
            finally:
                try:
                    if original_setpoint is not None:
                        req = build_command("temperature", "set", original_setpoint)
                        result = runtime.run(send(req, amqp))
                        native = cluster.native("temperature")
                        data["setpoint_restoration"] = dict(
                            command=req.model_dump(mode="json"),
                            result=result,
                            native=native,
                            confirmed=result.get("decision") == "approve"
                            and native["setpoint"] == original_setpoint,
                        )
                    if "journal_starts" in data:
                        data["journal_ends"] = {
                            r: capture.probe(r, s["remote"]["record_seq"])
                            for r, s in data["journal_starts"].items()
                        }
                        data["cloud_link"] = capture_link(config, "cloud")
                        data["edge_link"] = capture_link(config, "edge")
                        data["inventory_after"] = cluster.inventory(profile()["actors"])
                except (Exception, KeyboardInterrupt) as exc:
                    data["errors"].append("Final evidence/restoration: " + type(exc).__name__)
                finally:
                    if clock is not None:
                        data["timing"] = clock.stop()
                    try:
                        scale(config, "edge", "decision-agent-stub", replicas)
                        data["consumer_restored"] = True
                    except (Exception, KeyboardInterrupt) as exc:
                        data["consumer_restored"] = False
                        data["errors"].append("Consumer restoration: " + type(exc).__name__)
                data["restored"] = data.get("consumer_restored", False) and data.get(
                    "setpoint_restoration", {}
                ).get("confirmed", False)
                save(output / "evidence.json", data)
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
    save(
        output / "report.json",
        dict(
            kind="two_cluster_command_negatives",
            negatives=data,
            outcome=status,
            profile=profile()["id"],
            whole_study="unknown",
            checks=checks,
        ),
    )
    (output / "report.md").write_text(
        "# Two-cluster command-negative cases\n\nSelected verdict: **"
        + status
        + "**. Whole study: **unknown**.\n\n"
        + profile()["scope"]
        + "\n\n| Check | Verdict |\n| --- | --- |\n"
        + "\n".join("| " + c["check"] + " | " + c["status"] + " |" for c in checks)
        + "\n"
    )
    print(json.dumps(dict(outcome=status, report=str(output / "report.md")), indent=2))
    raise SystemExit(0 if status == "pass" else 1 if status == "fail" else 2)


if __name__ == "__main__":
    main()

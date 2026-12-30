"""Capture remaining motor operations on the explicitly owned edge/cloud fixture.

Fault injection is simulator-only administrative setup through native loopback
forwards. Evaluated commands and replays use the normal RabbitMQ/cloud/edge route.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import struct
import time
import traceback
from collections.abc import Callable
from contextlib import ExitStack
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any

import azure_e0_targets as azure_targets
from control import build_command, send
from deployment_evidence import capture_link
from e0_capture import Cluster, save, validate_fence
from eirvah_contracts.actuation import ActuationRequest
from eirvah_contracts.authorization import command_digest
from pymodbus.client import AsyncModbusTcpClient
from recovery_case import RecoveryRun
from scenario import port_forward
from snap7.client import Client as S7Client
from two_cluster_deployment import DEFAULT_CONFIG, deb64, load, set_host
from two_cluster_e2 import PROBE as CODE_PROBE
from two_cluster_e2 import code_probes
from two_cluster_recovery import prepare

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "config/architecture/two-cluster-operations.json"
SOURCE = ROOT / "scripts/two_cluster_operations.py"
GATEWAY = (
    "services/actuation-control-orchestrator/src/actuation_control_orchestrator/broker_link.py"
)


def profile() -> dict[str, Any]:
    return dict(json.loads(PROFILE.read_text()))


def state(target: str, native: dict[str, Any]) -> dict[str, Any]:
    f = native["feedback"]
    return dict(
        running=bool(f[0] if target == "capper" else f[9]),
        faulted=bool(f[1] if target == "capper" else f[4]),
        setpoint=f[2] if target == "capper" else f[10],
        speed=f[3],
    )


async def stopped_feedback(cluster: Cluster, target: str) -> dict[str, Any]:
    """Retain the observed endpoint, allowing the simulator's feedback publication lag."""
    until = time.monotonic() + 8
    while True:
        native = await asyncio.to_thread(cluster.native, target)
        current = state(target, native)
        if (
            not current["running"] and not current["faulted"] and current["speed"] == 0
        ) or time.monotonic() >= until:
            return native
        await asyncio.sleep(0.1)


async def inject_fault(cluster: Cluster, target: str) -> dict[str, Any]:
    before = await asyncio.to_thread(cluster.native, target)
    if target == "capper":

        def write() -> tuple[int, list[int]]:
            client = S7Client()
            try:
                client.connect("127.0.0.1", 0, 1, tcp_port=cluster.native_ports["s7-simulator"])
                previous = struct.unpack(">H", client.db_read(3, 6, 2))[0]
                seq = previous % 65535 + 1
                client.db_write(3, 2, bytearray(struct.pack(">HH", 4, 1)))
                client.db_write(3, 0, bytearray(struct.pack(">H", seq)))
                for _ in range(80):
                    ack = list(struct.unpack(">HH", client.db_read(3, 6, 4)))
                    if ack == [seq, 1]:
                        return seq, ack
                    time.sleep(0.1)
                raise TimeoutError("S7 fault injection not acknowledged")
            finally:
                client.disconnect()
                client.destroy()

        sequence, ack = await asyncio.to_thread(write)
    else:
        async with AsyncModbusTcpClient(
            "127.0.0.1", port=cluster.native_ports["modbus-simulator"]
        ) as client:
            previous = await client.read_holding_registers(50, count=2, slave=1)
            if previous.isError():
                raise RuntimeError("Cannot read fault mailbox")
            sequence = previous.registers[0] % 65535 + 1
            for result in (
                await client.write_registers(21, values=[4, 1], slave=1),
                await client.write_register(20, value=sequence, slave=1),
            ):
                if result.isError():
                    raise RuntimeError("Fault mailbox write refused")
            for _ in range(80):
                result = await client.read_holding_registers(50, count=2, slave=1)
                if not result.isError() and result.registers == [sequence, 1]:
                    ack = result.registers
                    break
                await asyncio.sleep(0.1)
            else:
                raise TimeoutError("Modbus fault injection not acknowledged")
    # The mailbox ack precedes the next feedback-register publication.
    until = time.monotonic() + 8
    while True:
        after = await asyncio.to_thread(cluster.native, target)
        feedback = state(target, after)
        if feedback["faulted"] and not feedback["running"]:
            break
        if time.monotonic() >= until:
            raise RuntimeError("Fault setup feedback missing")
        await asyncio.sleep(0.1)
    return dict(
        before=before,
        after=after,
        sequence=sequence,
        ack=ack,
        operation=4,
        value=1,
        scope="simulator_only_administrative_setup",
    )


def packet_rows(packet: dict[str, Any], cid: str, action: str) -> list[dict[str, Any]]:
    return [
        r
        for r in packet["remote"]["records"]
        if r.get("correlation_id") == cid and r["action"] == action
    ]


def operation_ok(row: dict[str, Any]) -> bool:
    target, action = profile()["cases"][row["id"]]
    req = ActuationRequest.model_validate(row["command"])
    expected = build_command(target, action)
    if any(
        getattr(req, k) != getattr(expected, k)
        for k in ("target_uns_topic", "requested_value", "value_type")
    ):
        return False
    if req.requester != "experiment-driver" or req.deadline is None:
        return False
    a, b = state(target, row["native_before"]), state(target, row["native_after"])
    if a["setpoint"] != b["setpoint"] or b["running"] or b["speed"] != 0:
        return False
    if action == "reset":
        fault = row["fault"]
        if (
            not a["faulted"]
            or b["faulted"]
            or fault["ack"] != [fault["sequence"], 1]
            or fault["operation"] != 4
            or fault["value"] != 1
            or state(target, fault["after"]) != a
        ):
            return False
    elif not a["running"] or a["faulted"] or a["speed"] <= 0 or b["faulted"]:
        return False
    for key in ("result", "replay_result"):
        reply = row[key]
        if reply["decision"] != "approve" or not reply.get("written_at"):
            return False
        echo = ActuationRequest.model_validate(reply)
        if any(getattr(echo, k) != getattr(req, k) for k in ActuationRequest.model_fields):
            return False
    if (
        not row["replay_result"].get("replayed")
        or row["replay_result"]["written_at"] != row["result"]["written_at"]
    ):
        return False
    if state(target, row["native_after"]) != state(target, row["native_replay"]) or (
        row["native_after"].get("mailbox", row["native_after"].get("ack"))
        != row["native_replay"].get("mailbox", row["native_replay"].get("ack"))
    ):
        return False
    ledger = row["ledger"]
    if (
        len(ledger) != 1
        or ledger[0]["command_id"] != req.correlation_id
        or ledger[0]["state"] != "completed"
        or ledger[0]["digest"] != command_digest(req)
    ):
        return False
    if validate_fence(row["writer_start"], row["writer_end"]):
        raise ValueError("Incomplete writer sequence fence")
    execution = []
    for event in ("executor_admitted", "write_initiated", "device_acknowledged"):
        records = packet_rows(row["writer_end"], req.correlation_id, event)
        if len(records) != 1:
            return False
        record = records[0]
        if any(
            record[k] != getattr(req, field)
            for k, field in (
                ("target", "target_uns_topic"),
                ("requester", "requester"),
                ("requested_value", "requested_value"),
                ("value_type", "value_type"),
            )
        ):
            return False
        if event != "device_acknowledged" and record["command_digest"] != command_digest(req):
            return False
        execution.append(record)
    if (
        not execution[0]["attempt_id"]
        or len({r["attempt_id"] for r in execution}) != 1
        or not execution[0]["record_seq"] < execution[1]["record_seq"] < execution[2]["record_seq"]
        or not execution[0].get("approval_fingerprint")
        or execution[0]["approval_fingerprint"] != execution[1].get("approval_fingerprint")
    ):
        return False
    protocol = "s7" if target == "capper" else "modbus"
    if (
        packet_rows(row["writer_end"], req.correlation_id, "device_acknowledged")[0]["protocol"]
        != protocol
    ):
        return False
    if target == "capper":
        mb = bytes.fromhex(row["native_after"]["mailbox"])
        seq, op, value, ack_seq, status = struct.unpack(">HHHHH", mb)
        if not seq or [op, value, ack_seq, status] != [
            3 if action == "reset" else 1,
            1 if action == "reset" else 0,
            seq,
            1,
        ]:
            return False
        old = struct.unpack(">H", bytes.fromhex(row["native_before"]["mailbox"])[6:8])[0]
        return bool(seq != old)
    effects = row["source_after"]["effects"]
    relevant = [e for e in effects if e["payload"]["target"] == 20]
    ack = row["native_after"]["ack"][:2]
    return bool(
        len(effects) == row["source_after"]["last_effect"] - row["effect_start"]
        and len(relevant) == 1
        and relevant[0]["payload"]["operation"] == 3
        and relevant[0]["payload"]["value"] == 1
        and relevant[0]["payload"]["status"] == 1
        and ack == [relevant[0]["payload"]["sequence"], 1]
        and row["source_after"]["meta"]["db_id"] == row["source_db"]
    )


def attribution(
    data: dict[str, Any],
    deployment: dict[str, Any],
    manifest: dict[str, Any],
    *,
    expected_config: dict[str, Any] | None = None,
) -> bool:
    if (
        data["errors"]
        or not data["restored"]
        or data["deployment"] != deployment
        or data["manifest"] != manifest
        or deployment["config"]
        != (load(DEFAULT_CONFIG) if expected_config is None else expected_config)
    ):
        return False
    if data["source_hashes"] != {
        p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in (SOURCE, PROFILE)
    }:
        return False
    before = data["inventory_before"]
    if before != data["inventory_after"] or not before["ledger_volume"]["uid"]:
        return False
    pods = before["pods"]
    if len(pods) != len(profile()["actors"]) or {p["component"] for p in pods.values()} != set(
        profile()["actors"]
    ):
        return False
    for p in pods.values():
        zone = (
            "cloud"
            if p["component"]
            in ("broker-link", "actuation-event-validator", "actuation-control-orchestrator")
            else "edge"
        )
        if (
            any(p[k] != deployment["config"][zone][k] for k in ("context", "namespace"))
            or not p["uid"]
            or not all(c["imageID"] for c in p["containers"])
        ):
            return False
    probes = data["code_probes"]
    if {p["source"]["component"] for p in probes} != set(profile()["actors"]):
        return False
    for p in probes:
        if p["source"] not in pods.values() or p["host"] != p["source"]["pod"] or not p["hashes"]:
            return False
        if any(
            hashlib.sha256((ROOT / path).read_bytes()).hexdigest() != h
            for path, h in p["hashes"].items()
        ):
            return False
    for row in data["cases"]:
        source = row["source_after"]
        pod = next(p for p in pods.values() if p["component"] == "modbus-simulator")
        if source["host"] != pod["pod"] or source["actor"]["uid"] != pod["uid"]:
            return False
        if not source["hashes"] or any(
            hashlib.sha256((ROOT / path).read_bytes()).hexdigest() != h
            for path, h in source["hashes"].items()
        ):
            return False
    return all(
        data["original_controls"][target] == data["restored_controls"][target]
        for target in ("conveyor", "capper")
    )


def routes_ok(data: dict[str, Any]) -> bool:
    link = data["cloud_link"]
    if link["source"]["component"] != "broker-link-cloud" or any(
        link["source"][k] != data["deployment"]["config"]["cloud"][k]
        for k in ("context", "namespace")
    ):
        return False
    remote = link["probe"]["remote"]
    if (
        remote["overflow"]
        or remote["source_hashes"][GATEWAY]
        != hashlib.sha256((ROOT / GATEWAY).read_bytes()).hexdigest()
    ):
        return False
    if [r["record_seq"] for r in remote["records"]] != list(range(1, remote["record_seq"] + 1)):
        raise ValueError("Incomplete cloud journal")
    for role in profile()["journal_actors"]:
        if validate_fence(data["journal_starts"][role], data["journal_ends"][role]):
            raise ValueError("Incomplete actor journal")
        pod = next(
            p["pod"] for p in data["inventory_before"]["pods"].values() if p["component"] == role
        )
        if any(r["host"] != pod for r in data["journal_ends"][role]["remote"]["records"]):
            return False
    for row in data["cases"]:
        req = ActuationRequest.model_validate(row["command"])
        cid = req.correlation_id
        receipts = [
            r
            for r in remote["records"]
            if r.get("correlation_id") == cid and r["action"] == "request_received"
        ]
        if len(receipts) < 2 or any(
            r["host"] != link["source"]["pod"]
            or r["target"] != req.target_uns_topic
            or r["requested_value"] != req.requested_value
            for r in receipts
        ):
            return False
        coordinator = data["journal_ends"]["actuation-control-orchestrator"]
        if (
            len(packet_rows(coordinator, cid, "pipeline_received")) < 2
            or len(
                [
                    r
                    for r in packet_rows(coordinator, cid, "outcome_published")
                    if r.get("outcome") == "approve"
                ]
            )
            < 2
        ):
            return False
        validations = packet_rows(
            data["journal_ends"]["actuation-event-validator"], cid, "validation_decided"
        )
        if not validations or any(
            r["decision"] != "approve"
            or r["command_digest"] != command_digest(req)
            or not r.get("ingress_verified")
            for r in validations
        ):
            return False
    return True


def check_case(
    data: dict[str, Any],
    deployment: dict[str, Any],
    manifest: dict[str, Any],
    *,
    expected_config: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    checks = []

    def selected_operation(name: str) -> bool:
        return operation_ok(next(r for r in data["cases"] if r["id"] == name))

    predicates: list[tuple[str, Callable[[], bool]]] = [
        (
            "C12.motor_operations_attribution",
            lambda: attribution(data, deployment, manifest, expected_config=expected_config),
        ),
        ("C07.motor_operations_route", lambda: routes_ok(data)),
    ]
    for name in profile()["cases"]:
        predicates.append(
            (
                "C07.operation." + name,
                partial(selected_operation, name),
            )
        )
    for name, predicate in predicates:
        try:
            status = "unknown" if data.get("errors") else "pass" if predicate() else "fail"
        except (KeyError, ValueError, TypeError, StopIteration, OSError):
            status = "unknown"
        checks.append(
            dict(
                rule=name.split(".")[0],
                check=name,
                status=status,
                reason=profile()["scope"],
                scope="selected_two_cluster_motor_operations",
                execution="executed",
                evidence=[],
            )
        )
    if checks[0]["status"] != "pass" or data.get("errors"):
        for c in checks:
            if c["status"] == "pass":
                c["status"] = "unknown"
    if sorted(r.get("id", "") for r in data.get("cases", [])) != sorted(profile()["cases"]):
        for c in checks[1:]:
            c["status"] = "unknown"
    return checks


class Capture:
    def __init__(
        self, cluster: Cluster, r: RecoveryRun, data: dict[str, Any], amqp: str, output: Path
    ):
        self.cluster, self.r, self.data, self.amqp, self.output = cluster, r, data, amqp, output

    def probe(self, role: str, after: int = 0) -> dict[str, Any]:
        p = next(
            p for p in self.data["inventory_before"]["pods"].values() if p["component"] == role
        )
        return self.cluster.probe(p["pod"], role, after)

    async def command(
        self, target: str, action: str, value: Any = None, request: ActuationRequest | None = None
    ) -> dict[str, Any]:
        req = request or build_command(target, action, value)
        self.data["attempts"].append(req.model_dump(mode="json"))
        save(self.output / "evidence.json", self.data)
        result = await send(req, self.amqp)
        self.data["responses"].append(result)
        if result.get("decision") != "approve":
            raise RuntimeError("Control outcome not approved: " + target + "/" + action)
        return dict(command=req.model_dump(mode="json"), result=result)

    async def run_case(self, name: str, target: str, action: str) -> None:
        row: dict[str, Any] = dict(id=name)
        if action == "reset":
            row["fault"] = await inject_fault(self.cluster, target)
        row["native_before"] = await asyncio.to_thread(self.cluster.native, target)
        row["writer_start"] = await asyncio.to_thread(self.probe, "actuation-signal-publisher")
        source = await asyncio.to_thread(
            self.r.read, "modbus-simulator", "source", since=2**63 - 1, effect_since=2**63 - 1
        )
        row.update(effect_start=source["last_effect"], source_db=source["meta"]["db_id"])
        req = build_command(target, action)
        self.data["cases"].append(row)
        row.update(await self.command(target, action, request=req))
        row["native_after"] = await stopped_feedback(self.cluster, target)
        row["replay_result"] = (await self.command(target, action, request=req))["result"]
        row["native_replay"] = await asyncio.to_thread(self.cluster.native, target)
        row["ledger"] = await asyncio.to_thread(self.cluster.ledger, [req.correlation_id])
        row["writer_end"] = await asyncio.to_thread(
            self.probe, "actuation-signal-publisher", row["writer_start"]["remote"]["record_seq"]
        )
        row["source_after"] = await asyncio.to_thread(
            self.r.read,
            "modbus-simulator",
            "source",
            since=2**63 - 1,
            effect_since=row["effect_start"],
        )
        save(self.output / "evidence.json", self.data)
        print("Captured " + name, flush=True)

    async def restore(self) -> None:
        for target, original in self.data["original_controls"].items():
            current = state(target, await asyncio.to_thread(self.cluster.native, target))
            if current["faulted"] and not original["faulted"]:
                await self.command(target, "reset")
            if current["setpoint"] != original["setpoint"]:
                await self.command(
                    target,
                    "speed",
                    original["setpoint"] if target == "capper" else original["setpoint"] / 100,
                )
            if original["faulted"]:
                await inject_fault(self.cluster, target)
            else:
                await self.command(target, "start" if original["running"] else "stop")
        until = time.monotonic() + 8
        while True:
            self.data["restored_controls"] = {
                t: state(t, await asyncio.to_thread(self.cluster.native, t))
                for t in ("conveyor", "capper")
            }
            if self.data["original_controls"] == self.data["restored_controls"]:
                break
            if time.monotonic() >= until:
                break
            await asyncio.sleep(0.1)
        self.data["restored"] = self.data["original_controls"] == self.data["restored_controls"]
        if not self.data["restored"]:
            raise RuntimeError("Motor controls not restored")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deployment", type=Path, required=True)
    azure_targets.arguments(parser)
    args = parser.parse_args()
    azure_targets.validate_arguments(args)
    deployment, routing = prepare(args.deployment, azure_session=args.azure_session)
    config = deployment["config"]
    cluster = Cluster(config["edge"]["context"], config["edge"]["namespace"], routing["components"])
    output = azure_targets.output_path(
        args,
        args.deployment / ("operations-" + datetime.now(UTC).strftime("%Y-%m-%dT%H-%M-%S-%fZ")),
    )
    output.mkdir()
    data: dict[str, Any] = dict(
        deployment=deployment,
        manifest=json.loads((args.deployment / "architecture.json").read_text()),
        cases=[],
        attempts=[],
        responses=[],
        errors=[],
        restored=False,
    )
    data["source_hashes"] = {
        p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in (SOURCE, PROFILE)
    }
    for p in (SOURCE, PROFILE):
        dest = output / "sources" / p.relative_to(ROOT)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(p.read_bytes())
    with ExitStack() as stack:
        ports = {}
        for service, port in (
            ("rabbitmq", 5672),
            ("modbus-simulator", 5020),
            ("s7-simulator", 102),
        ):
            prefix = [
                "kubectl",
                "--context",
                config["edge"]["context"],
                "-n",
                config["edge"]["namespace"],
            ]
            ports[service] = stack.enter_context(port_forward(prefix, service, port))
        cluster.native_ports = ports
        secret = azure_targets.security(config["edge"], args.azure_session)
        assert secret
        amqp = deb64(
            set_host(secret["data"]["experiment-amqp-url"], "127.0.0.1", ports["rabbitmq"])
        )
        r = RecoveryRun(
            cluster,
            output,
            amqp,
            0,
            ports["modbus-simulator"],
            profile(),
            bind_build=True,
            command_gate="broker-link",
        )
        capture = Capture(cluster, r, data, amqp, output)
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runtime:
            try:
                data["inventory_before"] = cluster.inventory(profile()["actors"])
                data["code_probes"] = code_probes(cluster, data["inventory_before"])
                for packet in data["code_probes"]:
                    actor = packet["source"]
                    if actor["component"] in ("s7-simulator", "modbus-simulator"):
                        controls = json.loads(
                            cluster.target(actor["component"]).run(
                                "exec",
                                "-i",
                                actor["pod"],
                                "--",
                                "python",
                                "-c",
                                CODE_PROBE,
                                input=json.dumps(
                                    ["libs/eirvah-controls/src/eirvah_controls/__init__.py"]
                                ),
                            )
                        )
                        if controls["host"] != actor["pod"] or any(
                            hashlib.sha256((ROOT / path).read_bytes()).hexdigest() != h
                            for path, h in controls["hashes"].items()
                        ):
                            raise RuntimeError("Deployed motor implementation differs")
                        packet["hashes"].update(controls["hashes"])
                data["original_controls"] = {
                    t: state(t, cluster.native(t)) for t in ("conveyor", "capper")
                }
                data["journal_starts"] = {
                    role: capture.probe(role) for role in profile()["journal_actors"]
                }
                for target in ("conveyor", "capper"):
                    if state(target, cluster.native(target))["faulted"]:
                        runtime.run(capture.command(target, "reset"))
                    runtime.run(
                        capture.command(target, "speed", 0.4 if target == "conveyor" else 1200)
                    )
                    runtime.run(capture.command(target, "start"))
                    if target == "conveyor":
                        runtime.run(capture.run_case("conveyor_reset", target, "reset"))
                    else:
                        runtime.run(capture.run_case("capper_stop", target, "stop"))
                        runtime.run(capture.run_case("capper_reset", target, "reset"))
            except (Exception, KeyboardInterrupt) as exc:
                data["errors"].append(type(exc).__name__ + ": " + str(exc))
                traceback.print_exc()
            finally:
                try:
                    if data.get("original_controls"):
                        runtime.run(capture.restore())
                except (Exception, KeyboardInterrupt) as exc:
                    data["errors"].append("Restoration: " + type(exc).__name__)
                try:
                    data["journal_ends"] = {
                        role: capture.probe(
                            role, data["journal_starts"][role]["remote"]["record_seq"]
                        )
                        for role in profile()["journal_actors"]
                    }
                    data["cloud_link"] = capture_link(config, "cloud")
                    data["inventory_after"] = cluster.inventory(profile()["actors"])
                except (Exception, KeyboardInterrupt) as exc:
                    data["errors"].append("Final capture: " + type(exc).__name__)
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
            kind="two_cluster_operations",
            operations=data,
            outcome=status,
            whole_study="unknown",
            profile=profile()["id"],
            checks=checks,
        ),
    )
    (output / "report.md").write_text(
        "# Two-cluster motor operations\n\nSelected verdict: **"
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

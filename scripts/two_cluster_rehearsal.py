"""Bounded live rehearsal of two independent local clusters.

This does not certify every architectural predicate or measure cloud/WAN capacity.
All writes and interruptions are restricted to the owned two-cluster fixture.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import socket
import ssl
import sys
import time
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import aiomqtt
import azure_e0_targets as azure_targets
import nats
from asyncua import Client
from control import build_command, send
from deployment_evidence import capture_link, runtime_inventory
from deployment_timing import ClockCapture
from e0_capture import Cluster, native_matches
from eirvah_contracts.authorization import ApprovedWriteRequest, sign_approval
from eirvah_contracts.envelope import NATSEnvelope
from observation_freshness import capture as capture_freshness
from scenario import port_forward
from two_cluster_deployment import DEFAULT_CONFIG, deb64, kube, load


def binding(config: dict[str, Any], zone: str) -> dict[str, str]:
    return {k: config[zone][k] for k in ("context", "namespace")}


def scale(config: dict[str, Any], zone: str, name: str, replicas: int) -> None:
    kube(config[zone], "scale", "deployment/" + name, "--replicas=" + str(replicas))
    if replicas:
        kube(config[zone], "rollout", "status", "deployment/" + name, "--timeout=180s", timeout=190)
    else:
        kube(
            config[zone],
            "wait",
            "--for=delete",
            "pod",
            "-l",
            "app.kubernetes.io/name=" + name,
            "--timeout=90s",
            timeout=100,
        )


def tls_check(port: int, host: str, ca: str) -> dict[str, Any]:
    rejected = False
    try:
        with (
            socket.create_connection(("127.0.0.1", port), timeout=5) as raw,
            ssl.create_default_context().wrap_socket(raw, server_hostname=host),
        ):
            pass
    except ssl.SSLCertVerificationError:
        rejected = True
    with (
        socket.create_connection(("127.0.0.1", port), timeout=5) as raw,
        ssl.create_default_context(cadata=ca).wrap_socket(raw, server_hostname=host) as connection,
    ):
        return {"untrusted_ca_refused": rejected, "verified_tls_version": connection.version()}


async def mqtt_sample(port: int, password: str) -> dict[str, Any]:
    topic = "uniza/zilina/factory1/line_a/#"
    async with aiomqtt.Client(
        "127.0.0.1", port=port, username="observer", password=password
    ) as client:
        await client.subscribe(topic)
        async with asyncio.timeout(20):
            async for message in client.messages:
                return {"topic": str(message.topic), "payload": json.loads(message.payload)}
    raise RuntimeError("cloud MQTT observation absent")


async def warmer(
    port: int, expected: float, *, samples: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    async with Client(f"opc.tcp://127.0.0.1:{port}/eirvah/simulator") as client:
        ns = await client.get_namespace_index("https://eirvah.uniza/zilina/factory1")
        sp = await client.nodes.objects.get_child([f"{ns}:bottler", f"{ns}:SetpointTemperature"])
        pv = await client.nodes.objects.get_child([f"{ns}:bottler", f"{ns}:Temperature"])
        end = time.monotonic() + 60
        stable = 0
        while time.monotonic() < end:
            value = float(await pv.read_value())
            setpoint = float(await sp.read_value())
            samples.append(
                {"at": datetime.now(UTC).isoformat(), "temperature": value, "setpoint": setpoint}
            )
            stable = stable + 1 if abs(value - expected) <= 0.75 and setpoint == expected else 0
            if stable >= 3:
                return samples
            await asyncio.sleep(0.5)
    raise RuntimeError("automatic warmer response did not settle")


async def invalid_approval(port: int) -> dict[str, Any]:
    command = build_command("temperature", "set", 27.0)
    ticket = ApprovedWriteRequest(
        command=command,
        approval=sign_approval(
            command, "deliberately-wrong-approval-key-32-bytes", "actuation-signal-publisher"
        ),
    )
    envelope = NATSEnvelope(
        correlation_id=command.correlation_id, payload=ticket.model_dump(mode="json")
    )
    nc = await nats.connect(f"nats://127.0.0.1:{port}")
    try:
        reply = await nc.request(
            "act.work.write_signal", envelope.model_dump_json().encode(), timeout=7
        )
        result = NATSEnvelope.model_validate_json(reply.data)
        return {"command": command.model_dump(mode="json"), "writer_result": result.payload}
    finally:
        await nc.drain()


def check(report: dict[str, Any], name: str, passed: bool, evidence: Any) -> None:
    report["checks"].append(
        {"check": name, "status": "pass" if passed else "fail", "evidence": evidence}
    )
    print(name + ": " + ("pass" if passed else "FAIL"), flush=True)
    if not passed:
        raise RuntimeError("rehearsal check failed: " + name)


def main() -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deployment", required=True, type=Path)
    parser.add_argument(
        "--command-timing-only",
        action="store_true",
        help="Selected command/timing checks only; automatic process checks are explicitly not run",
    )
    parser.add_argument(
        "--contracts",
        action="store_true",
        help="Capture selected deployed contract/version and no-actuation cases",
    )
    parser.add_argument(
        "--interrupt-clock-probe",
        action="store_true",
        help="Terminate only this capture's kubectl clock stream and verify recovery",
    )
    parser.add_argument(
        "--assurance",
        action="store_true",
        help="Include current C03 all-binding semantics and C09 isolated retention assurance",
    )
    parser.add_argument(
        "--coverage-commands",
        type=int,
        default=0,
        help="Additional distinct valid E0 commands (0-100); not a throughput experiment",
    )
    azure_targets.arguments(parser)
    args = parser.parse_args()
    azure_targets.validate_arguments(args)
    if not 0 <= args.coverage_commands <= 100:
        parser.error("Coverage cohort must contain 0-100 additional commands")
    if args.assurance:
        if args.command_timing_only:
            parser.error(
                "assurance requires the full functional profile with live inspection delivery"
            )
        args.contracts = True
    deployment = json.loads((args.deployment / "deployment.json").read_text())
    if args.azure_session:
        deployment = azure_targets.prepare(args.deployment, args.azure_session)
        config = deployment["config"]
    else:
        config = load(DEFAULT_CONFIG)
        if deployment["config"] != config:
            raise ValueError("deployment does not match the owned local fixture")
    output = azure_targets.output_path(
        args, args.deployment / ("rehearsal-" + datetime.now(UTC).strftime("%Y-%m-%dT%H-%M-%S-%fZ"))
    )
    output.mkdir()
    report: dict[str, Any] = {
        "scope": "azure_d3_e0"
        if args.azure_session
        else "bounded functional tests across two local kind clusters on one physical Docker host",
        "outcome": "unknown",
        "profile": "command-timing-only" if args.command_timing_only else "full-functional",
        "not_run": ["automatic warmer response", "automatic bottle rejection"]
        if args.command_timing_only
        else [],
        "checks": [],
        "commands": [],
        "started_at": datetime.now(UTC).isoformat(),
    }
    edge = Cluster(config["edge"]["context"], config["edge"]["namespace"])
    actors = {
        "actuation-event-validator": binding(config, "cloud"),
        "actuation-control-orchestrator": binding(config, "cloud"),
    }
    capture = Cluster(**binding(config, "edge"), components=actors)
    controlled = [
        "actuation-signal-publisher",
        "actuation-event-validator",
        "actuation-control-orchestrator",
        "decision-agent-stub",
    ]
    edge_secret = azure_targets.security(config["edge"], args.azure_session)
    cloud_secret = azure_targets.security(config["cloud"], args.azure_session)
    assert edge_secret and cloud_secret
    original_decision = None
    clock_capture: ClockCapture | None = None
    gateway_starts: dict[str, Any] = {}
    report["gateway_segments"] = []
    try:
        # Save selected configuration/build provenance and private journal evidence,
        # but never include credentials or certificate private keys.
        inventory = capture.inventory(controlled)
        report["inventory"] = inventory
        starts = {
            pod: capture.probe(pod, info["component"], 0) for pod, info in inventory["pods"].items()
        }
        report["journal_starts"] = starts
        report["runtime_inventory"] = {"start": runtime_inventory(config)}
        gateway_starts = {zone: capture_link(config, zone) for zone in ("edge", "cloud")}
        writer_source = next(
            info
            for info in inventory["pods"].values()
            if info["component"] == "actuation-signal-publisher"
        )
        clock_capture = ClockCapture(writer_source)
        clock_capture.start()
        with ExitStack() as stack:
            ports = {
                name: stack.enter_context(port_forward(edge.prefix, name, port))
                for name, port in [
                    ("rabbitmq", 5672),
                    ("opcua-simulator", 4840),
                    ("modbus-simulator", 5020),
                    ("s7-simulator", 102),
                    *([("nats", 4222), ("mosquitto", 1883)] if args.contracts else []),
                ]
            }
            edge.native_ports.update(ports)
            cloud_prefix = [
                "kubectl",
                "--context",
                config["cloud"]["context"],
                "-n",
                config["cloud"]["namespace"],
            ]
            mqtt = stack.enter_context(port_forward(cloud_prefix, "mosquitto", 1883))
            amqps = stack.enter_context(port_forward(cloud_prefix, "rabbitmq-link", 5671))
            cloud_nats = stack.enter_context(port_forward(cloud_prefix, "nats", 4222))
            parts = urlsplit(deb64(edge_secret["data"]["experiment-amqp-url"]))
            amqp = urlunsplit(
                (
                    parts.scheme,
                    parts.netloc.rsplit("@", 1)[0] + f"@127.0.0.1:{ports['rabbitmq']}",
                    parts.path,
                    "",
                    "",
                )
            )
            tls = tls_check(
                amqps, deployment["nodes"]["cloud"], deb64(cloud_secret["data"]["ca.crt"])
            )
            check(report, "TLS verified and unknown CA refused", tls["untrusted_ca_refused"], tls)
            sample = asyncio.run(
                mqtt_sample(mqtt, deb64(cloud_secret["data"]["mqtt-observer-password"]))
            )
            check(
                report,
                "Selected MQTT information reaches cloud",
                sample["topic"].startswith("uniza/zilina/factory1/line_a/"),
                sample,
            )
            report["freshness_before"] = asyncio.run(
                capture_freshness(mqtt, deb64(cloud_secret["data"]["mqtt-observer-password"]))
            )
            check(
                report,
                "Initial observation freshness",
                report["freshness_before"]["status"] == "pass",
                report["freshness_before"],
            )
            original_decision = int(
                json.loads(
                    kube(config["edge"], "get", "deployment", "decision-agent-stub", "-o", "json")
                )["spec"]["replicas"]
            )
            # Park production before pausing the consumer; allow outstanding
            # inspections to be receipted instead of creating a stale backlog.
            initial_park = build_command("conveyor", "stop")
            report.setdefault("submitted_commands", []).append(initial_park.model_dump(mode="json"))
            parked = asyncio.run(send(initial_park, amqp))
            report["initial_park"] = {
                "command": initial_park.model_dump(mode="json"),
                "result": parked,
                "native": edge.native("conveyor"),
            }
            check(report, "Initial fixture park", parked.get("decision") == "approve", parked)
            time.sleep(2)
            scale(config, "edge", "decision-agent-stub", 0)

            def command(
                target: str,
                action: str,
                value: Any = None,
                *,
                expected: str = "approve",
                request: Any = None,
                verify_native: bool = True,
                recovery_retry: bool = False,
            ) -> dict[str, Any]:
                req = request if request is not None else build_command(target, action, value)
                report.setdefault("submitted_commands", []).append(req.model_dump(mode="json"))
                try:
                    # Observe recovery without changing the saved identity/deadline.
                    result = asyncio.run(
                        send(req, amqp, response_timeout_s=45 if recovery_retry else 12)
                    )
                except TimeoutError:
                    report.setdefault("unresolved_transport_attempts", []).append(
                        {
                            "command": req.model_dump(mode="json"),
                            "attempt": 1,
                            "outcome": "unknown",
                            "reason": "no reply within client window",
                        }
                    )
                    raise
                native = edge.native(target)
                row = {"command": req.model_dump(mode="json"), "result": result, "native": native}
                report["commands"].append(row)
                check(
                    report,
                    f"{target} {action} {req.correlation_id}",
                    result.get("decision") == expected
                    and (
                        expected != "approve"
                        or not verify_native
                        or native_matches(row["command"], native)
                    ),
                    row,
                )
                return row

            short = build_command("temperature", "set", 23.0)
            short = short.model_copy(update={"deadline": short.requested_at + timedelta(seconds=2)})
            report["short_deadline_command"] = short.correlation_id
            command("temperature", "set", request=short)
            first = command("temperature", "set", 24.0)
            replay = build_command("temperature", "set", 24.0).model_validate(first["command"])
            command("temperature", "set", request=replay)
            ledger = edge.ledger([replay.correlation_id])
            check(
                report,
                "Exact replay retains one completed ledger row",
                len(ledger) == 1 and ledger[0]["state"] == "completed",
                ledger,
            )
            command("filler", "close")
            command("filler", "open")
            command("capper", "speed", 1200)
            command("capper", "start")
            command("capper", "speed", 2000, expected="reject")
            command("conveyor", "speed", 0.4)
            command("conveyor", "start")
            time.sleep(2)
            command("conveyor", "stop")
            bottle = edge.native("conveyor")["feedback"][5]
            rejected = command("reject", "reject", int(bottle))
            # This is a new ID for the same business action, not an ID replay.
            # Native refusal after initiation remains conservatively unknown in
            # the existing writer policy. Check the actual effect separately.
            duplicate = command("reject", "reject", int(bottle), expected="unknown")
            check(
                report,
                "Repeated bottle action has no second rejection",
                duplicate["native"]["feedback"][6] == rejected["native"]["feedback"][6]
                and duplicate["native"]["feedback"][11] == int(bottle)
                and duplicate["native"]["ack"][5] == 4,
                {"first": rejected, "second": duplicate},
            )
            # A bounded, explicit cohort supplies evidence coverage without depending on
            # how many automatic commands happen to arrive during this rehearsal.
            report["coverage_commands"] = args.coverage_commands
            for index in range(args.coverage_commands):
                command("temperature", "set", 24.0 if index % 2 == 0 else 25.0)
            # Wrong approvals traverse the real cloud gateway and RabbitMQ link.
            before = edge.native("temperature")
            bad = asyncio.run(invalid_approval(cloud_nats))
            report["invalid_approval"] = {
                **bad,
                "native_before": before,
                "native_after": edge.native("temperature"),
            }

            check(
                report,
                "Invalid approval cannot initiate a native write",
                bad["writer_result"].get("outcome") == "not_executed"
                and edge.native("temperature") == before
                and not edge.ledger([bad["command"]["correlation_id"]]),
                bad,
            )

            # A cloud-broker service interruption exercises a real cross-cluster
            # transport loss; it is not labelled a calibrated WAN partition.
            pending = build_command("temperature", "set", 27.0).model_copy(
                update={"deadline": datetime.now(UTC) + timedelta(seconds=2)}
            )
            before = edge.native("temperature")
            report.setdefault("submitted_commands", []).append(pending.model_dump(mode="json"))
            try:
                scale(config, "cloud", "rabbitmq", 0)
                try:
                    result = asyncio.run(send(pending, amqp))
                except TimeoutError:
                    result = {
                        "decision": "unknown",
                        "reason": "no outcome before observation timeout",
                    }
                report["interruption"] = {
                    "command": pending.model_dump(mode="json"),
                    "observed_result": result,
                    "before": before,
                }
                check(
                    report,
                    "Local state remains available during cloud broker outage",
                    edge.native("temperature") == before,
                    before,
                )
            finally:
                scale(config, "cloud", "rabbitmq", 1)
            # Replaying the same expired identity after reconnection must refuse.
            command("temperature", "set", request=pending, expected="reject", recovery_retry=True)
            check(
                report,
                "Buffered expired command produced no native effect",
                edge.native("temperature") == before and not edge.ledger([pending.correlation_id]),
                report["interruption"],
            )
            command("temperature", "set", 25.0)
            # Gateway restart retains writer-side deduplication.
            previous = gateway_starts["cloud"]
            ended = capture_link(config, "cloud", previous["probe"]["remote"]["record_seq"])
            report["gateway_segments"].append(
                {
                    "kind": "gateway",
                    "source": previous["source"],
                    "start": previous["probe"],
                    "end": ended["probe"],
                }
            )
            gateway_starts.pop("cloud")
            scale(config, "cloud", "broker-link", 0)
            scale(config, "cloud", "broker-link", 1)
            gateway_starts["cloud"] = capture_link(config, "cloud")
            command("temperature", "set", request=replay, verify_native=False)
            check(
                report,
                "Gateway restart retains command identity",
                edge.native("temperature")["setpoint"] == 25
                and len(edge.ledger([replay.correlation_id])) == 1,
                edge.ledger([replay.correlation_id]),
            )
            if args.interrupt_clock_probe:
                previous_process = clock_capture.process
                previous_count = len(clock_capture.samples)
                if previous_process is None or previous_process.poll() is not None:
                    raise RuntimeError("no active clock transport to interrupt")
                previous_process.terminate()
                until = time.monotonic() + 20
                while time.monotonic() < until:
                    current_process = clock_capture.process
                    if (
                        current_process is not None
                        and current_process is not previous_process
                        and len(clock_capture.samples) >= previous_count + 2
                    ):
                        break
                    time.sleep(0.1)
                recovered = (
                    clock_capture.process is not None
                    and clock_capture.process is not previous_process
                    and len(clock_capture.samples) >= previous_count + 2
                )
                report["clock_probe_fault"] = {
                    "kind": "terminate_owned_clock_exec",
                    "previous_pid": previous_process.pid,
                    "previous_sample_count": previous_count,
                    "current_sample_count": len(clock_capture.samples),
                    "recovered": recovered,
                }
                check(
                    report,
                    "Clock probe transport recovers after interruption",
                    recovered,
                    report["clock_probe_fault"],
                )
                command("temperature", "set", 24.0)
            if not args.command_timing_only:
                # Restore fixed decision logic and demonstrate both automatic paths.
                automatic_started_at = datetime.now(UTC).isoformat()
                report["automatic_started_at"] = automatic_started_at
                scale(config, "edge", "decision-agent-stub", original_decision)
                original_decision = None
                command("conveyor", "start")
                if args.assurance:
                    from two_cluster_assurance import live_capture

                    report["assurance"] = {"live": live_capture(config, ports["mosquitto"])}
                for speed, expected in ((0.7, 26.0), (0.4, 22.0)):
                    command("conveyor", "speed", speed)
                    trial: dict[str, Any] = {
                        "expected_setpoint": expected,
                        "timeout_s": 60,
                        "tolerance_c": 0.75,
                        "required_polls": 3,
                        "samples": [],
                        "outcome": "unknown",
                    }
                    report.setdefault("warmer_trials", []).append(trial)
                    try:
                        samples = asyncio.run(
                            warmer(ports["opcua-simulator"], expected, samples=trial["samples"])
                        )
                    except Exception as exc:
                        trial["outcome"] = "failed"
                        trial["error_type"] = type(exc).__name__
                        report["checks"].append(
                            {
                                "check": f"Automatic warmer {expected} C response",
                                "status": "fail",
                                "evidence": trial,
                            }
                        )
                        raise
                    trial["outcome"] = "pass"
                    check(report, f"Automatic warmer {expected} C response", bool(samples), samples)
                wait_until = time.monotonic() + 40
                confirmed = []
                while True:
                    logs = kube(
                        config["edge"],
                        "logs",
                        "deployment/decision-agent-stub",
                        "--since-time=" + automatic_started_at,
                    )
                    confirmed = [
                        json.loads(line)
                        for line in logs.splitlines()
                        if '"automatic_rejection_outcome"' in line and '"confirmed"' in line
                    ]
                    if confirmed or time.monotonic() >= wait_until:
                        break
                    time.sleep(1)
                report["automatic_decision_logs"] = logs
                check(
                    report,
                    "Automatic bottle rejection confirmed across clusters",
                    bool(confirmed),
                    confirmed,
                )
            # Read runtime settings to demonstrate separate local NATS addresses.
            for zone in ("edge", "cloud"):
                docs = json.loads(kube(config[zone], "get", "deployments", "-o", "json"))["items"]
                nats_settings = [
                    e["value"]
                    for d in docs
                    for c in d["spec"]["template"]["spec"]["containers"]
                    for e in c.get("env", [])
                    if e["name"].endswith("_NATS_SERVERS")
                ]
                check(
                    report,
                    zone + " NATS connections remain local",
                    bool(nats_settings)
                    and all(json.loads(v) == ["nats://nats:4222"] for v in nats_settings),
                    nats_settings,
                )
            report["freshness_after"] = asyncio.run(
                capture_freshness(mqtt, deb64(cloud_secret["data"]["mqtt-observer-password"]))
            )
            check(
                report,
                "Final observation freshness",
                report["freshness_after"]["status"] == "pass",
                report["freshness_after"],
            )
            # Leave this isolated fixture parked, with its decision consumer
            # running to receipt remaining inspections. Never purge history.
            command("conveyor", "stop")
            time.sleep(2)
            if args.contracts:
                from two_cluster_contracts import capture_contracts

                report["contracts"] = {}
                capture_contracts(
                    config,
                    edge,
                    ports,
                    cloud_nats,
                    amqp,
                    cloud_secret,
                    report["contracts"],
                    scale,
                    command,
                    semantics=args.assurance,
                )
                if args.assurance:
                    from two_cluster_assurance import component_capture

                    report["assurance"]["retention"] = component_capture(config, output)
                report["contract_restoration_freshness"] = asyncio.run(
                    capture_freshness(mqtt, deb64(cloud_secret["data"]["mqtt-observer-password"]))
                )
                check(
                    report,
                    "Observation streams restored after contract probes",
                    report["contract_restoration_freshness"]["status"] == "pass",
                    report["contract_restoration_freshness"],
                )
            report["gateway_metrics"] = {
                zone: kube(
                    config[zone],
                    "exec",
                    "deployment/broker-link",
                    "--",
                    "python",
                    "-c",
                    "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/metrics',timeout=5).read().decode())",
                )
                for zone in ("edge", "cloud")
            }
            check(
                report,
                "Gateway metrics available in both clusters",
                all(
                    "eirvah_broker_link_messages_total" in value
                    for value in report["gateway_metrics"].values()
                ),
                {zone: "broker_link_messages_total" for zone in report["gateway_metrics"]},
            )
            report["outcome"] = "pass"
    except Exception as exc:
        report["outcome"] = "failed"
        report["error_type"] = type(exc).__name__
        raise
    finally:
        if original_decision is not None:
            scale(config, "edge", "decision-agent-stub", original_decision)
        if report["outcome"] != "pass":
            try:
                with port_forward(edge.prefix, "rabbitmq", 5672) as cleanup_port:
                    parts = urlsplit(deb64(edge_secret["data"]["experiment-amqp-url"]))
                    cleanup_url = urlunsplit(
                        (
                            parts.scheme,
                            parts.netloc.rsplit("@", 1)[0] + f"@127.0.0.1:{cleanup_port}",
                            parts.path,
                            "",
                            "",
                        )
                    )
                    report["cleanup_park"] = asyncio.run(
                        send(build_command("conveyor", "stop"), cleanup_url, response_timeout_s=45)
                    )
                    if report["cleanup_park"].get("decision") != "approve":
                        raise RuntimeError("Cleanup park not acknowledged")
            except Exception as exc:
                report["cleanup_error_type"] = type(exc).__name__
        report["restored"] = "cleanup_error_type" not in report and (
            "contracts" not in report or report["contracts"].get("restored") is True
        )
        # Preserve controller diagnostics when settling fails, too.
        if "automatic_started_at" in report:
            try:
                report["automatic_decision_logs"] = kube(
                    config["edge"],
                    "logs",
                    "deployment/decision-agent-stub",
                    "--since-time=" + report["automatic_started_at"],
                )
            except Exception as exc:
                report["automatic_logs_error_type"] = type(exc).__name__
        # Preserve evidence even when a check fails or a process restarts.
        try:
            report["journal_ends"] = {
                pod: capture.probe(pod, info["component"], starts[pod]["remote"]["record_seq"])
                for pod, info in inventory["pods"].items()
                if info["component"] != "decision-agent-stub"
            }
            report["ledger_query_ids"] = list(
                dict.fromkeys(
                    [c["command"]["correlation_id"] for c in report["commands"]]
                    + [c["correlation_id"] for c in report.get("submitted_commands", [])]
                    + report.get("contracts", {}).get("ledger_ids", [])
                    + [
                        report[key]["command"]["correlation_id"]
                        for key in ("initial_park", "invalid_approval")
                        if key in report
                    ]
                )
            )
            report["ledger"] = edge.ledger(report["ledger_query_ids"])
            for zone, previous in gateway_starts.items():
                ended = capture_link(config, zone, previous["probe"]["remote"]["record_seq"])
                report["gateway_segments"].append(
                    {
                        "kind": "gateway",
                        "source": previous["source"],
                        "start": previous["probe"],
                        "end": ended["probe"],
                    }
                )
            report["runtime_inventory"]["end"] = runtime_inventory(config)
        except Exception as exc:
            report["capture_error_type"] = type(exc).__name__
            if report["outcome"] == "pass":
                report["outcome"] = "unknown"
        if clock_capture is not None:
            report["timing"] = clock_capture.stop()
            (output / "clock-probes.json").write_text(
                json.dumps(report["timing"], indent=2, allow_nan=False) + "\n"
            )
        report["ended_at"] = datetime.now(UTC).isoformat()
        (output / "report.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
        lines = [
            "# Two-cluster local rehearsal",
            "",
            f"Outcome: **{report['outcome']}**.",
            "",
            report["scope"],
            "",
            "| Check | Verdict |",
            "| --- | --- |",
        ]
        lines += [f"| {c['check']} | {c['status']} |" for c in report["checks"]]
        lines += [
            "",
            "Profile: " + report["profile"],
            "",
            "Not run: " + (", ".join(report["not_run"]) or "none"),
        ]
        (output / "report.md").write_text("\n".join(lines) + "\n")
        print(f"[two-cluster] outcome={report['outcome']} output={output}", flush=True)
    if args.contracts and report["outcome"] == "pass":
        from contract_checks import checks as contract_checks
        from deployment_evidence import read_package

        package, _ = read_package(output)
        verdicts = contract_checks(package)
        report["contract_checks"] = list(verdicts)
        if args.assurance:
            from deployment_evidence import check_package

            all_checks, _ = check_package(
                package, package["manifest"], **azure_targets.oracle_options(args, config)
            )
            assurance_verdicts = [
                v
                for v in all_checks
                if v["check"] in ("C03.full_semantics", "C09.complete_history")
            ]
            report["assurance_checks"] = assurance_verdicts
            verdicts = verdicts + assurance_verdicts
        missing_assurance = args.assurance and {
            v["check"] for v in report.get("assurance_checks", [])
        } != {"C03.full_semantics", "C09.complete_history"}
        if missing_assurance or not verdicts or any(v["status"] != "pass" for v in verdicts):
            report["outcome"] = (
                "failed" if any(v["status"] == "fail" for v in verdicts) else "unknown"
            )
        (output / "report.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
        markdown = (output / "report.md").read_text()
        markdown = markdown.replace("Outcome: **pass**.", f"Outcome: **{report['outcome']}**.")
        (output / "report.md").write_text(markdown)
        with (output / "report.md").open("a") as document:
            document.write("\n## Contract compatibility assessment\n\n")
            document.write(
                "\n".join("- " + v["check"] + ": " + v["status"] for v in verdicts) + "\n"
            )
        print(
            "[contracts] " + ", ".join(v["check"] + "=" + v["status"] for v in verdicts), flush=True
        )
    if report["outcome"] != "pass":
        raise SystemExit(1)


if __name__ == "__main__":
    main()

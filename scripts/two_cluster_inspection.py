"""Bounded C06 rehearsal on the owned edge/cloud fixture; histories are preserved."""

from __future__ import annotations

import argparse
import asyncio
import copy
import hashlib
import json
import secrets
import time
import traceback
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiomqtt
import azure_e0_targets as azure_targets
from deployment_evidence import capture_link
from e0_capture import Cluster, save
from recovery_case import RecoveryRun
from scenario import port_forward
from two_cluster_contracts import log_rows
from two_cluster_deployment import deb64, kube, set_host
from two_cluster_inspection_checks import PROFILE, assess_coverage, check_case, profile
from two_cluster_recovery import prepare
from two_cluster_rehearsal import scale

ROOT = Path(__file__).resolve().parents[1]
PROBE = ROOT / "scripts/c06_inspection_probe.py"
ROLES = (
    "modbus-simulator",
    "modbus-data-subscriber",
    "decision-agent-stub",
    "actuation-signal-publisher",
    "broker-link",
    "actuation-event-validator",
    "actuation-control-orchestrator",
)
BOOTSTRAP = "import io,json,sys; p=json.load(sys.stdin); sys.stdin=io.StringIO(json.dumps(p['args'])); exec(compile(p['source'],'<private-c06-probe>','exec'))"


def probe(
    config: dict[str, Any],
    pod: str,
    mode: str,
    role: str = "consumer",
    *,
    publisher: dict[str, str] | None = None,
) -> dict[str, Any]:
    result: dict[str, Any] = json.loads(
        kube(
            config["edge"],
            "exec",
            "-i",
            pod,
            "--",
            "python",
            "-c",
            BOOTSTRAP,
            payload={
                "source": PROBE.read_text(),
                "args": dict(mode=mode, role=role, profile=profile(), publisher=publisher),
            },
            timeout=240,
        )
    )
    return result


def create_component_pod(config: dict[str, Any], data: dict[str, Any]) -> dict[str, Any]:
    deployment = json.loads(
        kube(config["edge"], "get", "deployment", "decision-agent-stub", "-o", "json")
    )
    name = "eirvah-c06-probe-" + secrets.token_hex(6)
    env = [
        dict(name="DECISION_AGENT_STUB_" + key, value=value)
        for key, value in [
            ("REQUIRE_POSITIONS", "true"),
            ("INBOX_PATH", "/var/lib/eirvah/consumer.sqlite3"),
            ("INSPECTION_MAX_AGE_S", str(profile()["max_age_s"])),
        ]
    ]
    pod = dict(
        apiVersion="v1",
        kind="Pod",
        metadata=dict(
            name=name,
            namespace=config["edge"]["namespace"],
            labels={"eirvah.uniza/purpose": "c06-component-probe"},
        ),
        spec=dict(
            automountServiceAccountToken=False,
            restartPolicy="Never",
            containers=[
                dict(
                    name="probe",
                    image=deployment["spec"]["template"]["spec"]["containers"][0]["image"],
                    imagePullPolicy="IfNotPresent",
                    command=["python", "-c", "import time; time.sleep(1200)"],
                    env=env,
                    resources=dict(
                        requests=dict(cpu="100m", memory="128Mi"),
                        limits=dict(cpu="500m", memory="256Mi"),
                    ),
                )
            ],
        ),
    )
    data["component_pod"] = json.loads(
        kube(config["edge"], "create", "-f", "-", "-o", "json", payload=pod)
    )
    kube(config["edge"], "wait", "--for=condition=Ready", "pod/" + name, "--timeout=180s")
    return dict(json.loads(kube(config["edge"], "get", "pod", name, "-o", "json")))


async def live_probe(
    config: dict[str, Any],
    port: int,
    password: str,
    pod: str,
    data: dict[str, Any],
    publisher: dict[str, str] | None = None,
) -> None:
    ready = asyncio.Event()

    async def observe() -> None:
        async with aiomqtt.Client(
            "127.0.0.1", port=port, username="observer", password=password
        ) as client:
            await client.subscribe(profile()["inspection_topic"], qos=1)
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
        data["live"] = await asyncio.to_thread(probe, config, pod, "live", publisher=publisher)
        ids = {
            r["payload"]["eirvah:correlationId"]
            for r in data["live"]["cases"] + data["live"].get("barriers", [])
        }
        until = time.monotonic() + 15
        while time.monotonic() < until:
            if task.done():
                await task
            if ids <= {
                r["payload"].get("eirvah:correlationId") for r in data["cloud_observations"]
            }:
                break
            await asyncio.sleep(0.1)
        if data["live"]["errors"]:
            raise RuntimeError("Incomplete live inspection probe")
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def snapshot(runner: RecoveryRun, start: dict[str, Any]) -> dict[str, Any]:
    source = runner.source()
    consumer = runner.consumer()
    ids = {r["id"] for r in source["events"]}
    commands = [
        r["command_id"] for r in consumer["inspections"] if r["id"] in ids and r["command_id"]
    ]
    writer = runner.read("actuation-signal-publisher", "writer", ids=commands)
    return dict(start=start, source=source, consumer=consumer, writer=writer)


async def run_cohort(r: RecoveryRun, data: dict[str, Any], config: dict[str, Any]) -> None:
    start = r.source()
    r.source_since = start["last_serial"]
    r.effect_since = start["last_effect"]
    data["source_start"] = start
    await r.control("speed", 0.4)
    await r.control("start")
    end = time.monotonic() + profile()["cohort_timeout_s"]
    last_progress = time.monotonic()
    last_count = 0
    while time.monotonic() < end:
        source = await asyncio.to_thread(r.source)
        if len(source["events"]) > last_count:
            last_count = len(source["events"])
            last_progress = time.monotonic()
        if len(source["events"]) >= profile()["withhold_events"] and any(
            not e["payload"]["passed"] for e in source["events"]
        ):
            break
        if time.monotonic() - last_progress > 12:
            await r.control("reset")
            await r.control("start")
            last_progress = time.monotonic()
        await asyncio.sleep(0.5)
    else:
        raise TimeoutError("No sufficient native inspection cohort")
    await r.control("stop")
    data["held"] = await asyncio.to_thread(snapshot, r, start)
    if (
        assess_coverage(data["held"])["status"] != "unknown"
        or not assess_coverage(data["held"])["missing"]
    ):
        raise RuntimeError("Withheld deliveries were not detected")
    print("Withheld source IDs detected; restoring the real adapter", flush=True)
    await asyncio.to_thread(scale, config, "edge", "modbus-data-subscriber", 1)
    end = time.monotonic() + profile()["cohort_timeout_s"]
    while time.monotonic() < end:
        current = await asyncio.to_thread(snapshot, r, start)
        if assess_coverage(current)["status"] == "pass":
            break
        await asyncio.sleep(0.5)
    else:
        raise TimeoutError("Withheld cohort did not drain")
    await r.control("start")
    end = time.monotonic() + profile()["cohort_timeout_s"]
    last_progress = time.monotonic()
    last_count = 0
    while time.monotonic() < end:
        current = await asyncio.to_thread(snapshot, r, start)
        assessment = assess_coverage(current)
        if len(current["source"]["events"]) > last_count:
            last_count = len(current["source"]["events"])
            last_progress = time.monotonic()
        if assessment["status"] == "pass" and assessment["completed"] > 0:
            break
        if time.monotonic() - last_progress > 12:
            await r.control("reset")
            await r.control("start")
            last_progress = time.monotonic()
        await asyncio.sleep(0.5)
    else:
        raise TimeoutError("No completed native rejection")
    await r.control("stop")
    end = time.monotonic() + 60
    while time.monotonic() < end:
        data["complete"] = await asyncio.to_thread(snapshot, r, start)
        assessment = assess_coverage(data["complete"])
        if assessment["status"] == "pass" and assessment["completed"] > 0:
            break
        await asyncio.sleep(0.5)
    else:
        raise TimeoutError("Final native cohort incomplete")


def counterexamples(data: dict[str, Any]) -> dict[str, Any]:
    cohort = data["complete"]
    events = cohort["source"]["events"]
    ids = {r["id"] for r in events}
    result = {name: copy.deepcopy(cohort) for name in profile()["coverage_controls"]}
    result["missing_inbox"]["consumer"]["inspections"] = [
        r for r in result["missing_inbox"]["consumer"]["inspections"] if r["id"] != events[0]["id"]
    ]
    result["missing_source"]["source"]["events"].pop(0)
    effect = next(
        r
        for r in cohort["source"]["effects"]
        if r["payload"]["target"] == 28 and r["payload"]["status"] == 1
    )
    result["missing_effect"]["source"]["effects"] = [
        r for r in result["missing_effect"]["source"]["effects"] if r["serial"] != effect["serial"]
    ]
    completed = next(
        r
        for r in cohort["consumer"]["inspections"]
        if r["id"] in ids and r["disposition"] == "completed"
    )
    result["missing_writer"]["writer"]["rows"] = [
        r
        for r in result["missing_writer"]["writer"]["rows"]
        if r["command_id"] != completed["command_id"]
    ]
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deployment", type=Path, required=True)
    azure_targets.arguments(parser)
    args = parser.parse_args()
    azure_targets.validate_arguments(args)
    deployment, routing = prepare(args.deployment, azure_session=args.azure_session)
    config = deployment["config"]
    output = azure_targets.output_path(
        args,
        args.deployment / ("inspection-" + datetime.now(UTC).strftime("%Y-%m-%dT%H-%M-%S-%fZ")),
    )
    output.mkdir()
    cluster = Cluster(config["edge"]["context"], config["edge"]["namespace"], routing["components"])
    data: dict[str, Any] = dict(
        deployment=deployment,
        manifest=json.loads((args.deployment / "architecture.json").read_text()),
        profile_sha256=hashlib.sha256(PROFILE.read_bytes()).hexdigest(),
        errors=[],
        restored=False,
        cloud_observations=[],
    )
    sources = [Path(__file__), PROBE, PROFILE, ROOT / "scripts/two_cluster_inspection_checks.py"]
    data["source_hashes"] = {
        p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in sources
    }
    for p in sources:
        dest = output / "sources" / p.relative_to(ROOT)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(p.read_bytes())
    with ExitStack() as stack:
        ports = {}
        for zone, service, port, key in [
            ("edge", "rabbitmq", 5672, "amqp"),
            ("edge", "modbus-simulator", 5020, "modbus"),
            ("cloud", "mosquitto", 1883, "mqtt"),
        ]:
            prefix = [
                "kubectl",
                "--context",
                config[zone]["context"],
                "-n",
                config[zone]["namespace"],
            ]
            ports[key] = stack.enter_context(port_forward(prefix, service, port))
        edge, cloud = (
            azure_targets.security(config["edge"], args.azure_session),
            azure_targets.security(config["cloud"], args.azure_session),
        )
        assert edge is not None and cloud is not None
        amqp = deb64(set_host(edge["data"]["experiment-amqp-url"], "127.0.0.1", ports["amqp"]))
        r = RecoveryRun(
            cluster,
            output,
            amqp,
            0,
            ports["modbus"],
            profile(),
            command_gate="broker-link",
            bind_build=True,
        )
        component_pod = None
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runtime:
            try:
                data["actors_before"] = {role: r.deployment(role) for role in ROLES}
                source = r.read(
                    "modbus-simulator", "source", since=2**63 - 1, effect_since=2**63 - 1
                )
                r.source_since = source["last_serial"]
                r.effect_since = source["last_effect"]
                c = r.read("decision-agent-stub", "consumer", since=2**63 - 1)
                r.consumer_since = c["last_serial"]
                r.data["original_controls"] = source["state"]["block"]["conveyor"]
                data["original_controls"] = r.data["original_controls"]
                data["consumer_db"] = c["db_id"]
                if data["original_controls"]["faulted"]:
                    raise ValueError("Healthy initial conveyor required")
                data["source_metadata"] = probe(
                    config, data["actors_before"]["modbus-simulator"]["pod"], "metadata", "source"
                )
                consumer = data["actors_before"]["decision-agent-stub"]["pod"]
                data["consumer_metadata"] = probe(config, consumer, "metadata")
                runtime.run(r.control("stop"))
                runtime.run(r.drain())
                until = time.monotonic() + 60
                while data["consumer_metadata"]["after"]["inbox"]["pending"]:
                    if time.monotonic() > until:
                        raise TimeoutError("Pre-existing inspection commands remain pending")
                    time.sleep(0.5)
                    data["consumer_metadata"] = probe(config, consumer, "metadata")
                scale(config, "edge", "modbus-data-subscriber", 0)
                time.sleep(profile()["settle_s"])
                data["negative_before"] = r.source()
                since = datetime.now(UTC).isoformat()
                print("Checking live inspection identity and ownership receipts", flush=True)
                runtime.run(
                    live_probe(
                        config,
                        ports["mqtt"],
                        deb64(cloud["data"]["mqtt-observer-password"]),
                        consumer,
                        data,
                        azure_targets.mqtt_publisher(args.azure_session),
                    )
                )
                data["live"]["logs"] = log_rows(config, "edge", consumer, since)
                data["negative_after"] = r.source()
                save(output / "evidence.json", data)
                print(
                    "Checking full capacities and exact retention boundaries in an isolated same-image pod",
                    flush=True,
                )
                component_pod = create_component_pod(config, data)
                data["component_pod"] = component_pod
                data["component"] = probe(config, component_pod["metadata"]["name"], "component")
                if data["component"]["errors"]:
                    raise RuntimeError("Incomplete isolated inspection component checks")
                print("Capturing a withheld and recovered native source cohort", flush=True)
                runtime.run(run_cohort(r, data, config))
                data["counterexamples"] = counterexamples(data)
                data["cloud_link"] = capture_link(config, "cloud")
            except (Exception, KeyboardInterrupt) as exc:
                data["errors"].append(type(exc).__name__)
                data["error_location"] = [
                    dict(file=Path(f.filename).name, line=f.lineno, function=f.name)
                    for f in traceback.extract_tb(exc.__traceback__)
                ]
                print("Inspection capture incomplete: " + type(exc).__name__, flush=True)
            finally:
                try:
                    scale(config, "edge", "modbus-data-subscriber", 1)
                    runtime.run(r.restore_controls())
                    data["actors_after"] = {role: r.deployment(role) for role in ROLES}
                    restored_source = r.source()
                    data["restored_controls"] = restored_source["state"]["block"]["conveyor"]
                    data["restored"] = all(
                        data["restored_controls"][k] == data["original_controls"][k]
                        for k in ("running", "faulted", "setpoint")
                    )
                    data["consumer_db_after"] = r.read(
                        "decision-agent-stub", "consumer", since=2**63 - 1
                    )["db_id"]
                    data["actor_samples"] = r.data["actor_samples"]
                except (Exception, KeyboardInterrupt) as exc:
                    data["errors"].append("Restoration: " + type(exc).__name__)
                component_pod = component_pod or data.get("component_pod")
                if component_pod is not None:
                    try:
                        current = json.loads(
                            kube(
                                config["edge"],
                                "get",
                                "pod",
                                component_pod["metadata"]["name"],
                                "-o",
                                "json",
                            )
                        )
                        if (
                            current["metadata"]["uid"] != component_pod["metadata"]["uid"]
                            or current["metadata"]["labels"].get("eirvah.uniza/purpose")
                            != "c06-component-probe"
                        ):
                            raise ValueError("Component pod ownership changed")
                        kube(
                            config["edge"],
                            "delete",
                            "pod",
                            component_pod["metadata"]["name"],
                            "--wait=true",
                        )
                        data["component_removed"] = True
                    except Exception as exc:
                        data["errors"].append("Component cleanup: " + type(exc).__name__)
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
            kind="two_cluster_inspection",
            inspection=data,
            outcome=status,
            profile=profile()["id"],
            whole_study="unknown",
            checks=checks,
        ),
    )
    (output / "report.md").write_text(
        "# Two-cluster C06 inspection checks\n\nSelected verdict: **"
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

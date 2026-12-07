"""Current two-cluster assurance, reusing the standalone semantic/ledger oracles."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import time
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiomqtt
from actuation_signal_publisher.ledger import CommandLedger  # type: ignore[import-untyped]
from assurance_checks import public_samples_valid, retention_valid
from assurance_components import retention_capture
from contract_checks import EvidenceGap, Violation, require
from eirvah_contracts.actuation import ActuationRequest
from eirvah_contracts.authorization import command_digest
from eirvah_contracts.inspection import BottleInspection
from eirvah_contracts.observation import load_bindings
from two_cluster_contracts import actor, log_rows
from two_cluster_deployment import kube

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "config/architecture/two-cluster-assurance.json"


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def receiver_ready(
    config: dict[str, Any],
    source: dict[str, Any],
    since: str,
    topics: list[str],
    timeout_s: float = 20,
) -> None:
    """Confirm actual subscriptions/processing, not just pod health readiness."""
    until = time.monotonic() + timeout_s
    while True:
        rows = log_rows(config, "edge", source["pod"], since)
        seen = {r.get("topic") for r in rows if r.get("event") == "observation_contract_valid"}
        if set(topics).issubset(seen):
            return
        if time.monotonic() >= until:
            raise RuntimeError("selected semantic receiver subscriptions are not active")
        time.sleep(0.1)


def live_capture(config: dict[str, Any], port: int) -> dict[str, Any]:
    plan = json.loads(PROFILE.read_text())
    source = actor(config, "edge", "decision-agent-stub")
    credentials = json.loads(
        kube(
            config["edge"],
            "exec",
            source["pod"],
            "--",
            "python",
            "-c",
            "import json;from decision_agent_stub.config import DecisionAgentSettings;s=DecisionAgentSettings();print(json.dumps(dict(username=s.mqtt_username,password=s.mqtt_password)))",
        )
    )
    since = datetime.now(UTC).isoformat()

    receiver_ready(config, source, since, plan["live_topics"])

    async def receive() -> dict[str, Any]:
        samples = {}
        async with aiomqtt.Client(
            "127.0.0.1",
            port=port,
            username=credentials["username"],
            password=credentials["password"],
        ) as client:
            await client.subscribe([(topic, 1) for topic in plan["live_topics"]])
            async with asyncio.timeout(20):
                async for message in client.messages:
                    topic = str(message.topic)
                    if topic in plan["live_topics"] and topic not in samples:
                        samples[topic] = json.loads(message.payload)
                    if set(samples) == set(plan["live_topics"]):
                        return samples
        raise RuntimeError("selected live semantic samples unavailable")

    samples = asyncio.run(receive())
    # A broker receipt alone is not a receiver-validation receipt.
    until = time.monotonic() + 5
    receipts = []
    while True:
        ids = {p["eirvah:correlationId"] for p in samples.values()}
        receipts = [
            r
            for r in log_rows(config, "edge", source["pod"], since)
            if r.get("correlation_id") in ids
            and r.get("event") in ("observation_contract_valid", "observation_contract_refused")
        ]
        if {r["correlation_id"] for r in receipts} == ids or time.monotonic() >= until:
            break
        time.sleep(0.1)
    return dict(
        schema_version="1.0",
        profile=plan,
        profile_sha256=digest(PROFILE),
        receiver_before=source,
        receiver_after=actor(config, "edge", "decision-agent-stub"),
        samples=samples,
        receiver_logs=receipts,
        since=since,
    )


def volume(config: dict[str, Any]) -> dict[str, Any]:
    pvc = json.loads(kube(config["edge"], "get", "pvc", "actuation-command-ledger", "-o", "json"))
    return dict(
        uid=pvc["metadata"]["uid"], volume=pvc["spec"]["volumeName"], phase=pvc["status"]["phase"]
    )


def component_capture(config: dict[str, Any], output: Path) -> dict[str, Any]:
    plan = json.loads(PROFILE.read_text())
    path = ROOT / plan["ledger_source"]
    installed = Path(inspect.getfile(CommandLedger))
    if digest(installed) != digest(path):
        raise RuntimeError("host production ledger differs from pinned source")
    before = actor(config, "edge", "actuation-signal-publisher")
    prior_volume = volume(config)
    retained = retention_capture(output / "assurance-components" / "retention")
    return dict(
        schema_version="1.0",
        profile=plan,
        profile_sha256=digest(PROFILE),
        ledger_sha256=digest(path),
        component=retained,
        writer_before=before,
        writer_after=actor(config, "edge", "actuation-signal-publisher"),
        volume_before=prior_volume,
        volume_after=volume(config),
    )


def checks(package: dict[str, Any], preceding: list[dict[str, Any]]) -> list[dict[str, Any]]:
    evidence = package.get("run", {}).get("assurance")
    if evidence is None:
        return []
    plan = json.loads(PROFILE.read_text())
    results = []

    def prerequisite(names: list[str]) -> None:
        for name in names:
            rows = [r["status"] for r in preceding if r["check"] == name]
            if "fail" in rows:
                raise Violation("required paired check failed: " + name)
            if not rows or any(s != "pass" for s in rows):
                raise EvidenceGap("required paired check incomplete: " + name)

    def pinned(part: dict[str, Any]) -> None:
        if (
            part["schema_version"] != "1.0"
            or part["profile"] != plan
            or part["profile_sha256"] != digest(PROFILE)
        ):
            raise EvidenceGap("prospective assurance profile unavailable")

    def semantics() -> None:
        prerequisite(["C03.version_compatibility"])
        live = evidence["live"]
        pinned(live)
        probe = package["run"]["contracts"]["component_probes"]["edge"]
        require(
            live["receiver_before"] == live["receiver_after"] == probe["identity_before"],
            "live samples and installed parser do not belong to the same receiver",
        )
        bindings = load_bindings(ROOT / "config/eirvah-line-a.jsonld")
        result = probe["result"]
        require(result["bindings"] == bindings, "installed public bindings differ")
        rows = result["observations"]
        topics = [r["topic"] for r in rows]
        if Counter(topics) != Counter(list(bindings)):
            raise EvidenceGap("all selected public bindings were not probed")
        require(
            all(r["accepted"] is True for r in rows),
            "installed receiver refused a selected public binding",
        )
        require(
            public_samples_valid(bindings, rows, require_all=True),
            "selected public descriptions disagree with contract meaning",
        )
        samples = live["samples"]
        if set(samples) != set(plan["live_topics"]):
            raise EvidenceGap("selected live semantic topics incomplete")
        require(
            public_samples_valid(bindings, [dict(topic=t, packet=p) for t, p in samples.items()]),
            "live observations disagree with declared identity, unit or type",
        )
        ids = [p["eirvah:correlationId"] for p in samples.values()]
        require(len(set(ids)) == len(ids), "live observation correlations are not distinct")
        for topic, packet in samples.items():
            hits = [
                r
                for r in live["receiver_logs"]
                if r.get("correlation_id") == packet["eirvah:correlationId"]
            ]
            if not hits:
                raise EvidenceGap("live receiver validation receipt missing")
            require(
                all(
                    r["topic"] == topic and r["event"] == "observation_contract_valid" for r in hits
                ),
                "live receiver did not validate the selected binding",
            )
            if bindings[topic]["flow"] == "event":
                try:
                    BottleInspection.model_validate_json(packet["sosa:hasSimpleResult"])
                except ValueError as exc:
                    raise Violation("live inspection payload violates its contract") from exc

    def retention() -> None:
        prerequisite(
            [
                "C12.route_capture",
                "C12.collection_coverage",
                "C09.deployment_ledger",
                "C03.transport_binding",
            ]
        )
        data = evidence["retention"]
        pinned(data)
        require(
            retention_valid(data["component"]),
            "production ledger retention/recovery boundary disagrees with the existing oracle",
        )
        require(
            data["ledger_sha256"] == digest(ROOT / plan["ledger_source"]),
            "retention component source differs",
        )
        source = data["writer_before"]
        require(source == data["writer_after"], "writer changed during isolated component capture")
        location = package["deployment"]["config"]["edge"]
        require(
            source["component"] == "actuation-signal-publisher"
            and all(source[k] == location[k] for k in ("context", "namespace")),
            "wrong writer placement",
        )
        pods = package["run"]["runtime_inventory"]["end"]["edge"]["pods"]
        if not any(
            p["uid"] == source["uid"]
            and p["pod"] == source["pod"]
            and any(c["imageID"] == source["image_id"] for c in p["containers"])
            for p in pods
        ):
            raise EvidenceGap("retention writer build not present in paired runtime inventory")
        segments = [
            s
            for s in package["segments"]
            if s["source"].get("uid") == source["uid"]
            and s["source"].get("pod") == source["pod"]
            and s["source"].get("component") == "actuation-signal-publisher"
        ]
        if len(segments) != 1:
            raise EvidenceGap("retention component is not bound to one paired writer journal")
        for mark in ("start", "end"):
            remote = segments[0][mark]["remote"]
            require(
                remote["source_hashes"][plan["ledger_source"]] == data["ledger_sha256"],
                "deployed writer ledger source differs from isolated component",
            )
            require(
                remote["writer_policy"]
                == dict(retention_s=plan["retention_seconds"], ledger_path=plan["ledger_path"]),
                "deployed writer retention policy differs",
            )
        require(data["volume_before"] == data["volume_after"], "writer ledger volume changed")
        v = data["volume_before"]
        require(
            v["phase"] == "Bound"
            and {k: v[k] for k in ("uid", "volume")}
            == package["run"]["inventory"]["ledger_volume"],
            "component evidence does not match the paired ledger volume",
        )
        groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for entry in package["run"]["commands"]:
            groups[entry["command"]["correlation_id"]].append(entry)
        replayed = False
        for cid, entries in groups.items():
            commands = [ActuationRequest.model_validate(e["command"]) for e in entries]
            require(
                len({command_digest(c) for c in commands}) == 1,
                "submitted replay mutated command identity",
            )
            records = [
                r
                for r in segments[0]["end"]["remote"]["records"]
                if r["correlation_id"] == cid and r["action"] == "write_initiated"
            ]
            require(
                len(records) <= 1, "more than one application initiation for an immutable command"
            )
            if len(entries) > 1 and any(e["result"].get("replayed") is True for e in entries):
                replayed = True
        if not replayed:
            raise EvidenceGap("normal live exact-replay control not captured")

    for name, operation, scope in [
        (
            "C03.full_semantics",
            semantics,
            "selected catalogue, all ontology bindings and four live receiver topics; E2 remains separate",
        ),
        (
            "C09.complete_history",
            retention,
            "bounded paired command history plus isolated production-ledger injected-time boundaries; no live-duration soak",
        ),
    ]:
        try:
            operation()
            status = "pass"
            reason = scope
        except Violation as exc:
            status, reason = "fail", str(exc)
        except (EvidenceGap, KeyError, TypeError, ValueError, AttributeError, IndexError) as exc:
            status, reason = "unknown", str(exc)
        results.append(
            dict(
                rule=name.split(".")[0],
                check=name,
                status=status,
                reason=reason,
                scope="selected_two_cluster_assurance",
                execution="executed",
                evidence=[plan["id"]],
            )
        )
    return results

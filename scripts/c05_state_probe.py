"""Private kubectl probe: no service/logger import and no change to the live database.

Live mode publishes canonical lab observations and reads the running consumer's
SQLite audits read-only. Component mode writes only its private temporary DBs.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import os
import sqlite3
import sys
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from decision_agent_stub.config import DecisionAgentSettings  # type: ignore[import-untyped]
from decision_agent_stub.state import StateTracker  # type: ignore[import-untyped]
from eirvah_contracts.ulid import generate_correlation_id
from eirvah_controls.recovery import ConsumerStore

SOURCES = [
    "services/decision-agent-stub/src/decision_agent_stub/state.py",
    "services/decision-agent-stub/src/decision_agent_stub/service.py",
    "services/decision-agent-stub/src/decision_agent_stub/config.py",
    "libs/eirvah-controls/src/eirvah_controls/recovery.py",
    "libs/eirvah-contracts/src/eirvah_contracts/signals.py",
]


def metadata(settings: DecisionAgentSettings) -> dict[str, Any]:
    return dict(
        host=os.environ.get("HOSTNAME"),
        source_hashes={
            p: hashlib.sha256((Path("/workspace") / p).read_bytes()).hexdigest() for p in SOURCES
        },
        policy=dict(
            require_positions=settings.require_positions,
            max_age_s=settings.max_observation_age_s,
            inbox_path=str(settings.inbox_path),
        ),
        clock=dict(
            domain=Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            + ":"
            + os.readlink("/proc/self/ns/time"),
            wall=time.time(),
            monotonic_ns=time.monotonic_ns(),
        ),
    )


def read(
    settings: DecisionAgentSettings,
    topics: dict[str, str],
    correlation: str | None = None,
    after: int | None = None,
) -> dict[str, Any]:
    db = sqlite3.connect("file:" + str(settings.inbox_path) + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    try:
        db.execute("BEGIN")
        result = dict(
            db_id=db.execute("SELECT value FROM consumer_meta WHERE key='db_id'").fetchone()[0],
            positions=[dict(r) for r in db.execute("SELECT * FROM positions ORDER BY topic")],
            templates={},
        )
        result["last_audit"] = db.execute(
            "SELECT coalesce(max(serial),0) FROM state_audit"
        ).fetchone()[0]
        if correlation is not None:
            records = (
                [
                    dict(r)
                    for r in db.execute(
                        "SELECT * FROM state_audit WHERE serial>? AND correlation=? ORDER BY serial",
                        (after, correlation),
                    )
                ]
                if after is not None
                else []
            )
            for row in records:
                for key in ("payload", "decision", "snapshot"):
                    row[key] = json.loads(row[key])
            result["audits"] = records
        else:
            for name, topic in topics.items():
                rows = db.execute(
                    "SELECT payload,decision FROM state_audit WHERE topic=? ORDER BY serial DESC LIMIT 100",
                    (topic,),
                ).fetchall()
                for row in rows:
                    if json.loads(row["decision"])["accepted"]:
                        result["templates"][name] = json.loads(row["payload"])
                        break
        return result
    finally:
        db.close()


async def live(
    settings: DecisionAgentSettings, args: dict[str, Any], result: dict[str, Any]
) -> None:
    import aiomqtt

    plan = args["profile"]
    topics = plan["topics"]
    baselines: dict[str, dict[str, Any]] = {}
    publisher = args["publisher"]
    if not publisher.get("username") or not publisher.get("password"):
        raise ValueError("State publisher credentials unavailable")
    result["publisher_username"] = publisher["username"]
    async with aiomqtt.Client(
        settings.mqtt_host,
        port=settings.mqtt_port,
        username=publisher["username"],
        password=publisher["password"],
    ) as client:

        async def emit(
            stream: str, mode: str, packet: dict[str, Any], condition_for: str | None = None
        ) -> None:
            packet = copy.deepcopy(packet)
            packet["eirvah:correlationId"] = generate_correlation_id()
            before = read(settings, topics, packet["eirvah:correlationId"])
            result["active_case"] = dict(
                stream=stream,
                mode=mode,
                correlation_id=packet["eirvah:correlationId"],
                audit_after=before["last_audit"],
            )
            await client.publish(topics[stream], json.dumps(packet).encode(), qos=1, retain=False)
            end = time.monotonic() + 8
            observed = None
            while time.monotonic() < end:
                observed = read(
                    settings, topics, packet["eirvah:correlationId"], after=before["last_audit"]
                )
                if observed["audits"]:
                    break
                await asyncio.sleep(0.02)
            if observed is None or not observed["audits"]:
                raise TimeoutError("No matching consumer audit")
            result.setdefault("preconditions" if condition_for else "cases", []).append(
                dict(
                    condition_for=condition_for,
                    baseline=copy.deepcopy(baselines.get(stream)),
                    stream=stream,
                    mode=mode,
                    input=packet,
                    audit=observed["audits"][0],
                    before_positions=before["positions"],
                    after_positions=observed["positions"],
                    db_id=observed["db_id"],
                )
            )
            result.pop("active_case", None)
            if mode in ("accepted", "recovered"):
                baselines[stream] = copy.deepcopy(packet)

        def packet(stream: str, *, next_position: bool = False) -> dict[str, Any]:
            body = copy.deepcopy(baselines.get(stream, args["initial"]["templates"][stream]))
            position = next(
                p
                for p in read(settings, topics, generate_correlation_id())["positions"]
                if p["topic"] == topics[stream]
            )
            body["eirvah:position"] = {k: position[k] for k in ("producer", "epoch", "sequence")}
            body["eirvah:position"]["boundary"] = "adapter"
            if next_position:
                body["eirvah:position"]["sequence"] += 1
            body["sosa:resultTime"] = datetime.now(UTC).isoformat()
            body["eirvah:quality"] = "good"
            if stream == "speed":
                body["sosa:hasSimpleResult"] = 0.55  # deadband: no recipe command
            return dict(body)

        for stream in topics:
            body = packet(stream)
            body["eirvah:quality"] = "bad"
            await emit(stream, "initial_unknown", body)
        for stream in topics:
            await emit(stream, "accepted", packet(stream, next_position=True))
        for stream in topics:
            for mode in plan["fresh_modes"]:
                await emit(
                    stream, "accepted", packet(stream, next_position=True), condition_for=mode
                )
                body = copy.deepcopy(baselines[stream])
                if mode == "conflict_value":
                    value = body["sosa:hasSimpleResult"]
                    body["sosa:hasSimpleResult"] = (
                        value + 0.01
                        if stream == "speed"
                        else value + 1
                        if value < 65535
                        else value - 1
                    )
                elif mode == "conflict_time":
                    body["sosa:resultTime"] = (
                        datetime.fromisoformat(body["sosa:resultTime"]) + timedelta(milliseconds=1)
                    ).isoformat()
                elif mode == "bad_quality":
                    body["eirvah:quality"] = "bad"
                await emit(stream, mode, body)
        until = (
            max(
                datetime.fromisoformat(b["sosa:resultTime"]).timestamp() for b in baselines.values()
            )
            + plan["max_age_s"]
            + plan["age_margin_s"]
        )
        await asyncio.sleep(max(0, until - time.time()))
        for stream in topics:
            body = packet(stream)
            body["eirvah:quality"] = "bad"
            await emit(stream, "aged_out", body)
        for stream in topics:
            await emit(stream, "recovered", packet(stream, next_position=True))


def component(
    settings: DecisionAgentSettings, args: dict[str, Any], result: dict[str, Any]
) -> None:
    plan = args["profile"]
    base = datetime(2026, 1, 1, tzinfo=UTC)
    age = plan["max_age_s"]
    eps = plan["epsilon_s"]
    with tempfile.TemporaryDirectory(prefix="eirvah-c05-") as folder:
        result["database_scope"] = "isolated_temporary_databases; live inbox never opened writable"
        for stream, topic in plan["topics"].items():
            value = 0.55 if stream == "speed" else 17
            pos = dict(producer="isolated-c05/" + stream, epoch=1, sequence=1, boundary="adapter")

            def store(name: str, stream: str = stream) -> tuple[ConsumerStore, StateTracker]:
                db = ConsumerStore(Path(folder) / (stream + "-" + name + ".sqlite3"))
                return db, StateTracker(
                    settings.max_observation_age_s, require_position=True, store=db
                )

            def record(
                mode: str,
                tracker: StateTracker,
                db: ConsumerStore,
                now: datetime,
                *,
                at: datetime = base,
                val: Any = value,
                position: dict[str, Any] = pos,
                update: bool = True,
                stream: str = stream,
                topic: str = topic,
            ) -> None:
                if update:
                    tracker.update(topic, val, at, now, "good", position)
                result["cases"].append(
                    dict(
                        stream=stream,
                        mode=mode,
                        at=at.isoformat(),
                        now=now.isoformat(),
                        value=val,
                        position=position,
                        decision=dict(tracker.last_decision),
                        snapshot=tracker.snapshot(topic, now),
                        positions=[dict(r) for r in db.db.execute("SELECT * FROM positions")],
                    )
                )

            db, tracker = store("initial")
            try:
                record("initial_unknown", tracker, db, base, update=False)
            finally:
                db.close()
            for mode, offset in [
                ("age_before", age - eps),
                ("age_equal", age),
                ("age_after", age + eps),
                ("age_future", -eps),
            ]:
                db, tracker = store(mode)
                try:
                    record(mode, tracker, db, base + timedelta(seconds=offset))
                finally:
                    db.close()
            db, tracker = store("snapshot")
            try:
                tracker.update(topic, value, base, base, "good", pos)
                for mode, offset in [
                    ("snapshot_before", age - eps),
                    ("snapshot_equal", age),
                    ("snapshot_after", age + eps),
                ]:
                    record(mode, tracker, db, base + timedelta(seconds=offset), update=False)
            finally:
                db.close()
            db, tracker = store("restart")
            tracker.update(topic, value, base, base, "good", pos)
            before_id = db.db.execute(
                "SELECT value FROM consumer_meta WHERE key='db_id'"
            ).fetchone()[0]
            db.close()
            db, tracker = store("restart")
            after_id = db.db.execute(
                "SELECT value FROM consumer_meta WHERE key='db_id'"
            ).fetchone()[0]
            result.setdefault("reopens", {})[stream] = dict(before=before_id, after=after_id)
            try:
                now = base + timedelta(seconds=1)
                record("restart_unknown", tracker, db, now, update=False)
                record("restart_duplicate", tracker, db, now)
                record(
                    "restart_conflict",
                    tracker,
                    db,
                    now,
                    val=value + 0.01 if stream == "speed" else value + 1,
                )
                record(
                    "restart_recovered", tracker, db, now, at=now, position={**pos, "sequence": 2}
                )
            finally:
                db.close()


def main() -> None:
    args = json.load(sys.stdin)
    settings = DecisionAgentSettings()
    result: dict[str, Any] = dict(mode=args["mode"], cases=[], errors=[])
    try:
        result["before"] = metadata(settings)
        if (
            not settings.require_positions
            or settings.inbox_path is None
            or settings.max_observation_age_s != args["profile"]["max_age_s"]
        ):
            raise ValueError("Unexpected deployed durable-state policy")
        if args["mode"] == "inventory":
            result["inventory"] = read(settings, args["profile"]["topics"])
        elif args["mode"] == "live":
            asyncio.run(live(settings, args, result))
        elif args["mode"] == "component":
            component(settings, args, result)
        else:
            raise ValueError("Unknown probe mode")
        result["after"] = metadata(settings)
    except Exception as exc:
        result["errors"].append(type(exc).__name__)
    print(json.dumps(result))


if __name__ == "__main__":
    main()

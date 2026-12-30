"""Private inspection probe: never import the running service or execution logger.

Live mode publishes lab events and reads the real inbox read-only. Component mode
uses only private temporary databases and explicit virtual times.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import secrets
import sqlite3
import sys
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from decision_agent_stub.config import DecisionAgentSettings  # type: ignore[import-untyped]
from eirvah_contracts.actuation import ActuationRequest
from eirvah_contracts.inspection import (
    BottleInspection,
    InspectionReceipt,
    decode_inspection,
    inspection_digest,
    verify_receipt,
)
from eirvah_contracts.observation import load_bindings
from eirvah_contracts.sosa import SOSAObservation
from eirvah_contracts.ulid import generate_correlation_id
from eirvah_controls import recovery as recovery_module
from eirvah_controls.inspection import InspectionStream
from eirvah_controls.recovery import ConsumerStore, SourceJournal
from modbus_simulator.config import SimulatorSettings  # type: ignore[import-untyped]

SOURCES = [
    "libs/eirvah-controls/src/eirvah_controls/recovery.py",
    "libs/eirvah-controls/src/eirvah_controls/inspection.py",
    "libs/eirvah-contracts/src/eirvah_contracts/inspection.py",
    "libs/eirvah-contracts/src/eirvah_contracts/authorization.py",
    "libs/eirvah-contracts/src/eirvah_contracts/sosa.py",
    "services/decision-agent-stub/src/decision_agent_stub/service.py",
    "services/decision-agent-stub/src/decision_agent_stub/config.py",
    "services/modbus-simulator/src/modbus_simulator/server.py",
    "services/modbus-simulator/src/modbus_simulator/config.py",
]


def metadata(role: str) -> dict[str, Any]:
    if role == "source":
        source = SimulatorSettings()
        policy = dict(outbox_capacity=source.outbox_capacity, journal_path=str(source.journal_path))
    else:
        consumer = DecisionAgentSettings()
        policy = dict(
            max_age_s=consumer.inspection_max_age_s,
            inbox_path=str(consumer.inbox_path),
            require_positions=consumer.require_positions,
        )
    inbox = None
    if role != "source" and consumer.inbox_path is not None and consumer.inbox_path.exists():
        db = sqlite3.connect("file:" + str(consumer.inbox_path) + "?mode=ro", uri=True)
        try:
            inbox = dict(
                db_id=db.execute("SELECT value FROM consumer_meta WHERE key='db_id'").fetchone()[0],
                pending=db.execute(
                    "SELECT count(*) FROM inspections WHERE disposition='pending'"
                ).fetchone()[0],
            )
        finally:
            db.close()
    return dict(
        host=os.environ.get("HOSTNAME"),
        inbox=inbox,
        policy=policy,
        source_hashes={
            p: hashlib.sha256((Path("/workspace") / p).read_bytes()).hexdigest() for p in SOURCES
        },
        clock=dict(
            domain=Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            + ":"
            + os.readlink("/proc/self/ns/time"),
            wall=time.time(),
            monotonic_ns=time.monotonic_ns(),
        ),
    )


def event(
    session: str, sequence: int, bottle: int, at: datetime, passed: bool = False
) -> dict[str, Any]:
    return BottleInspection(
        inspection_id=f"{session}:{sequence:04x}", bottle_id=bottle, passed=passed, inspected_at=at
    ).model_dump(mode="json")


def command(body: dict[str, Any], at: float, age: float) -> dict[str, Any]:
    return ActuationRequest(
        correlation_id=generate_correlation_id(),
        requester="decision-agent-stub",
        target_uns_topic="uniza/zilina/factory1/line_a/reject_station/rejector_01/reject_bottle",
        requested_value=body["bottle_id"],
        value_type="int64",
        reason="isolated inspection component test",
        requested_at=datetime.fromtimestamp(at, UTC),
        deadline=datetime.fromisoformat(body["inspected_at"]) + timedelta(seconds=age),
    ).model_dump(mode="json")


def live_row(settings: DecisionAgentSettings, identity: str) -> dict[str, Any] | None:
    db = sqlite3.connect("file:" + str(settings.inbox_path) + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    try:
        row = db.execute("SELECT * FROM inspections WHERE id=?", (identity,)).fetchone()
        return dict(row) if row else None
    finally:
        db.close()


async def live(
    plan: dict[str, Any], result: dict[str, Any], publisher: dict[str, str] | None = None
) -> None:
    import aiomqtt

    settings = DecisionAgentSettings()
    assert settings.observation_contract_path is not None
    binding = load_bindings(settings.observation_contract_path)[plan["inspection_topic"]]
    session = secrets.token_hex(8)
    other = secrets.token_hex(8)
    result["session"] = session
    result["barriers"] = []
    result["receipts"] = []
    events: dict[str, BottleInspection] = {}
    async with (
        aiomqtt.Client(
            settings.mqtt_host,
            port=settings.mqtt_port,
            username=publisher["username"] if publisher else settings.mqtt_username,
            password=publisher["password"] if publisher else settings.mqtt_password,
        ) as publishing,
        aiomqtt.Client(
            settings.mqtt_host,
            port=settings.mqtt_port,
            username=settings.mqtt_username,
            password=settings.mqtt_password,
        ) as client,
    ):
        await client.subscribe(plan["receipt_topic"], qos=1)

        async def collect() -> None:
            async for message in client.messages:
                receipt = InspectionReceipt.model_validate_json(message.payload)
                original = events.get(receipt.event_digest)
                if original is None:
                    continue
                verify_receipt(receipt, original, settings.receipt_key.get_secret_value())
                safe = receipt.model_dump(mode="json")
                safe["signature"] = "[redacted]"
                result["receipts"].append(
                    dict(serial=len(result["receipts"]) + 1, receipt=safe, verified=True)
                )
                if len(result["receipts"]) > 128:
                    raise RuntimeError("Receipt capture capacity exceeded")

        task = asyncio.create_task(collect())

        async def emit(
            name: str, body: dict[str, Any], *, expect_receipt: bool = True, barrier: bool = False
        ) -> None:
            parsed = BottleInspection.model_validate(body)
            digest = inspection_digest(parsed)
            events[digest] = parsed
            payload = SOSAObservation(
                value_type="string",
                made_by_sensor=binding["sensor"],
                has_feature_of_interest=binding["feature"],
                observed_property=binding["property"],
                has_simple_result=json.dumps(body),
                result_time=parsed.inspected_at,
                unit="json",
                quality="good",
                correlation_id=generate_correlation_id(),
            ).to_jsonld()
            before = live_row(settings, parsed.inspection_id)
            start = len(result["receipts"])
            await publishing.publish(
                plan["inspection_topic"], json.dumps(payload).encode(), qos=1, retain=False
            )
            if expect_receipt:
                until = time.monotonic() + 8
                while time.monotonic() < until:
                    if task.done():
                        await task
                    if any(
                        r["serial"] > start and r["receipt"]["event_digest"] == digest
                        for r in result["receipts"]
                    ):
                        break
                    await asyncio.sleep(0.02)
                else:
                    raise TimeoutError("No verified ownership receipt")
            else:
                # Same MQTT publisher and subscriber loop: a subsequent owned barrier
                # closes this finite input prefix without assuming absence proves refusal.
                marker = event(
                    session,
                    0x200 + len(result["barriers"]),
                    65200 + len(result["barriers"]),
                    datetime.now(UTC),
                    True,
                )
                await emit("barrier-" + name, marker, barrier=True)
            after = live_row(settings, parsed.inspection_id)
            record = dict(
                name=name,
                event=body,
                payload=payload,
                before=before,
                after=after,
                receipt_start=start,
                receipt_end=len(result["receipts"]),
                digest=digest,
            )
            result["barriers" if barrier else "cases"].append(record)

        try:
            seed = event(session, 1, 65000, datetime.now(UTC), True)
            await emit("passed", seed)
            await emit("duplicate", seed)
            changes: list[tuple[str, dict[str, Any]]] = [
                ("conflict_result", {"passed": False}),
                ("conflict_bottle", {"bottle_id": 65001}),
                (
                    "conflict_time",
                    {
                        "inspected_at": (
                            datetime.fromisoformat(seed["inspected_at"]) + timedelta(milliseconds=1)
                        ).isoformat()
                    },
                ),
            ]
            for name, change in changes:
                await emit(name, {**seed, **change}, expect_receipt=False)
            await emit(
                "future", event(session, 2, 65002, datetime.now(UTC) + timedelta(seconds=60))
            )
            await emit(
                "expired", event(session, 3, 65003, datetime.now(UTC) - timedelta(seconds=10))
            )
            await emit("sequence_gap", event(session, 0x100, 65004, datetime.now(UTC), True))
            await emit("new_session", event(other, 1, 65000, datetime.now(UTC), True))
            await asyncio.sleep(
                max(
                    0,
                    datetime.fromisoformat(seed["inspected_at"]).timestamp()
                    + plan["max_age_s"]
                    + 0.25
                    - time.time(),
                )
            )
            await emit("expired_duplicate", seed)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


def component(plan: dict[str, Any], result: dict[str, Any]) -> None:
    base = 1_800_000_000.0
    age = plan["max_age_s"]
    retention = plan["retention_s"]
    eps = plan["epsilon_s"]
    session = "00000000000000a1"
    at = datetime.fromtimestamp(base, UTC)
    original_clock = recovery_module.__dict__["time"]
    clock = [base]
    recovery_module.__dict__["time"] = SimpleNamespace(
        time=lambda: clock[0]
    )  # private interpreter only
    try:
        with tempfile.TemporaryDirectory(prefix="eirvah-c06-") as folder:
            root = Path(folder)
            result["database_scope"] = (
                "isolated_temporary_databases; no live database opened writable"
            )

            def consumer(name: str) -> ConsumerStore:
                return ConsumerStore(root / (name + ".sqlite3"))

            def receive(store: ConsumerStore, body: dict[str, Any], now: float) -> dict[str, Any]:
                return store.receive(
                    body, now, age, lambda: command(body, now, age), baseline_count=17
                )

            def record(name: str, **data: Any) -> None:
                result["cases"].append(dict(name=name, **data))

            for name, delta in [
                ("age_zero", 0),
                ("age_before", age - eps),
                ("age_equal", age),
                ("age_after", age + eps),
                ("age_future", -eps),
            ]:
                db = consumer(name)
                try:
                    body = event(session, 1, 1, at)
                    row = receive(db, body, base + delta)
                    record(name, event=body, now=base + delta, row=row)
                finally:
                    db.close()
            db = consumer("identity")
            seed = event(session, 1, 1, at)
            row = receive(db, seed, base)
            try:
                duplicate = receive(db, seed, base + age + eps)
                record("duplicate", event=seed, before=row, after=duplicate)
                changes: list[tuple[str, dict[str, Any]]] = [
                    ("conflict_result", {"passed": True}),
                    ("conflict_bottle", {"bottle_id": 2}),
                    (
                        "conflict_time",
                        {"inspected_at": (at + timedelta(milliseconds=1)).isoformat()},
                    ),
                ]
                for name, change in changes:
                    error = None
                    try:
                        receive(db, {**seed, **change}, base + 0.1)
                    except ValueError as exc:
                        error = str(exc)
                    record(
                        name,
                        event={**seed, **change},
                        original=seed,
                        before=row,
                        after=db.find(seed["inspection_id"]),
                        error=error,
                    )
                for name, body in [
                    ("bottle_duplicate", event(session, 2, 1, at)),
                    ("new_session", event("00000000000000a2", 1, 1, at)),
                    ("sequence_gap", event(session, 0x100, 3, at)),
                ]:
                    record(name, event=body, row=receive(db, body, base + 0.1))
            finally:
                db.close()
            db = consumer("capacity")
            try:
                for seq in range(1, plan["pending_capacity"] + 1):
                    receive(db, event(session, seq, seq, at), base)
                before = [
                    dict(r) for r in db.db.execute("SELECT * FROM inspections ORDER BY serial")
                ]
                error = None
                overflow = event(
                    session, plan["pending_capacity"] + 1, plan["pending_capacity"] + 1, at
                )
                try:
                    receive(db, overflow, base)
                except RuntimeError as exc:
                    error = str(exc)
                after = [
                    dict(r) for r in db.db.execute("SELECT * FROM inspections ORDER BY serial")
                ]
                first = json.loads(before[0]["command"])
                db.settle(
                    {**first, "decision": "reject", "rejection_reason": "isolated capacity release"}
                )
                admitted = receive(db, overflow, base)
                record(
                    "consumer_capacity",
                    before=before,
                    after=after,
                    overflow=overflow,
                    error=error,
                    released=admitted,
                    pending_final=db.db.execute(
                        "SELECT count(*) FROM inspections WHERE disposition='pending'"
                    ).fetchone()[0],
                    final_count=db.db.execute("SELECT count(*) FROM inspections").fetchone()[0],
                )
            finally:
                db.close()
            db = consumer("retention")
            passed = event(session, 1, 1, at, True)
            pending = event(session, 2, 2, at)
            receive(db, passed, base)
            pending_row = receive(db, pending, base)
            try:
                for index, (label, delta) in enumerate(
                    [("before", -eps), ("equal", 0), ("after", eps)], start=3
                ):
                    now = base + retention + delta
                    receive(
                        db,
                        event(session, index, index, datetime.fromtimestamp(now, UTC), True),
                        now,
                    )
                    record(
                        "consumer_retention_" + label,
                        now=now,
                        original_at=base,
                        passed=db.find(passed["inspection_id"]),
                        pending=db.find(pending["inspection_id"]),
                        original_pending=pending_row,
                    )
                record(
                    "expired_replay", row=receive(db, passed, base + retention + 1), event=passed
                )
            finally:
                db.close()
            db = consumer("pending")
            pending_row = receive(db, pending, base)
            try:
                for label, delta in [("before", -eps), ("equal", 0), ("after", eps)]:
                    now = base + retention + delta
                    ready = db.ready(now)
                    record(
                        "pending_window_" + label,
                        now=now,
                        original_at=base,
                        ready=ready,
                        row=db.find(pending["inspection_id"]),
                        original=pending_row,
                    )
            finally:
                db.close()
            journal = SourceJournal(root / "source-capacity.sqlite3", plan["source_capacity"])
            try:
                for seq in range(1, plan["source_capacity"] + 1):
                    journal.commit({"marker": "original"}, event(session, seq, seq, at, True))

                def source_rows() -> list[dict[str, Any]]:
                    return [
                        dict(r)
                        for r in journal.db.execute(
                            "SELECT serial,id,payload,received FROM source_events ORDER BY serial"
                        )
                    ]

                before = source_rows()
                stats = journal.stats()
                head = journal.head()
                error = None
                overflow = event(
                    session, plan["source_capacity"] + 1, plan["source_capacity"] + 1, at, True
                )
                try:
                    journal.commit({"marker": "must-not-replace"}, overflow)
                except RuntimeError as exc:
                    error = str(exc)
                after = source_rows()
                after_stats = journal.stats()
                state = journal.state()
                assert head is not None
                journal.ack(head["inspection_id"])
                journal.commit({"marker": "released-slot"}, overflow)
                record(
                    "source_capacity",
                    before=before,
                    after=after,
                    stats_before=stats,
                    stats_after=after_stats,
                    state_after=state,
                    head_before=head,
                    error=error,
                    overflow=overflow,
                    released=journal.stats(),
                    final=source_rows(),
                )
            finally:
                journal.close()
            journal = SourceJournal(root / "source-identity.sqlite3")
            try:
                source_seed = event(session, 1, 1, at, True)
                journal.commit({"marker": "original"}, source_seed)
                identity_stats = journal.stats()
                journal.commit({"marker": "original"}, source_seed)
                duplicate_stats = journal.stats()
                error = None
                try:
                    journal.commit({"marker": "must-not-replace"}, {**source_seed, "passed": False})
                except ValueError as exc:
                    error = str(exc)
                record(
                    "source_identity",
                    before=identity_stats,
                    duplicate=duplicate_stats,
                    after=journal.stats(),
                    head=journal.head(),
                    original=source_seed,
                    state=journal.state(),
                    error=error,
                )
            finally:
                journal.close()
            journal = SourceJournal(root / "source-retention.sqlite3")
            try:
                clock[0] = base
                unreceived = event(session, 1, 1, at, True)
                acked = event(session, 2, 2, at, True)
                journal.commit({}, unreceived)
                journal.commit({}, acked)
                journal.ack(acked["inspection_id"])
                for index, (label, delta) in enumerate(
                    [("before", -eps), ("equal", 0), ("after", eps)], start=3
                ):
                    clock[0] = base + retention + delta
                    journal.commit(
                        {},
                        event(session, index, index, datetime.fromtimestamp(clock[0], UTC), True),
                    )
                    ids = [
                        r[0]
                        for r in journal.db.execute("SELECT id FROM source_events ORDER BY serial")
                    ]
                    record(
                        "source_retention_" + label,
                        at=clock[0],
                        original_at=base,
                        ids=ids,
                        unreceived=unreceived["inspection_id"],
                        acked=acked["inspection_id"],
                        head=journal.head(),
                    )
            finally:
                journal.close()
            stream = InspectionStream(session=2**64 - 1, every_n_bottles=1)
            stream._sequence = 65534
            stream.observe(1, at)
            before_wrap = decode_inspection(stream.registers())
            stream.observe(1, at + timedelta(seconds=1))
            after_wrap = decode_inspection(stream.registers())
            assert before_wrap is not None and after_wrap is not None
            record(
                "session_wrap",
                before=before_wrap.model_dump(mode="json"),
                after=after_wrap.model_dump(mode="json"),
            )
    finally:
        recovery_module.__dict__["time"] = original_clock


def main() -> None:
    args = json.load(sys.stdin)
    result: dict[str, Any] = dict(mode=args["mode"], cases=[], errors=[])
    try:
        role = args.get("role", "consumer")
        result["before"] = metadata(role)
        if args["mode"] == "live":
            asyncio.run(live(args["profile"], result, args.get("publisher")))
        elif args["mode"] == "component":
            component(args["profile"], result)
        elif args["mode"] != "metadata":
            raise ValueError("Unknown probe mode")
        result["after"] = metadata(role)
    except Exception as exc:
        result["errors"].append(type(exc).__name__)
    print(json.dumps(result))


if __name__ == "__main__":
    main()

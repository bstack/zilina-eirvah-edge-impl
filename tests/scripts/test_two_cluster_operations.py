"""Motor operation oracles must reject missing preconditions and false replay claims."""

from __future__ import annotations

import copy
import struct
from typing import Any

import pytest
from control import build_command
from eirvah_contracts.authorization import command_digest
from two_cluster_operations import check_case, operation_ok


def motor_case(name: str) -> dict[str, Any]:
    target = "conveyor" if name == "conveyor_reset" else "capper"
    action = "stop" if name == "capper_stop" else "reset"
    command = build_command(target, action)
    cid = command.correlation_id
    cmd = command.model_dump(mode="json")
    digest = command_digest(command)
    op, value = (1, 0) if action == "stop" else (3, 1)
    if target == "capper":
        before = dict(
            mailbox=struct.pack(">HHHHH", 1, 4, 1, 1, 1).hex(),
            feedback=[1, 0, 1200, 1200] if action == "stop" else [0, 1, 1200, 0],
        )
        after = dict(
            mailbox=struct.pack(">HHHHH", 2, op, value, 2, 1).hex(), feedback=[0, 0, 1200, 0]
        )
    else:
        before = dict(feedback=[0] * 12, ack=[1, 1, 0, 0, 0, 0])
        before["feedback"][4] = 1
        before["feedback"][10] = 40
        after = copy.deepcopy(before)
        after["feedback"][4] = 0
        after["ack"] = [2, 1, 0, 0, 0, 0]
    result = dict(cmd, decision="approve", written_at="2026-12-08T20:00:00Z")
    records = [
        dict(
            record_seq=i + 1,
            process_instance="writer-process",
            correlation_id=cid,
            action=a,
            command_digest=digest,
            attempt_id="one-native-attempt",
            approval_fingerprint="selected-approval-fingerprint",
            target=cmd["target_uns_topic"],
            requester=cmd["requester"],
            requested_value=cmd["requested_value"],
            value_type=cmd["value_type"],
            protocol="s7" if target == "capper" else "modbus",
        )
        for i, a in enumerate(("executor_admitted", "write_initiated", "device_acknowledged"))
    ]
    return dict(
        id=name,
        command=cmd,
        result=result,
        replay_result=dict(result, replayed=True),
        native_before=before,
        native_after=after,
        native_replay=copy.deepcopy(after),
        fault=dict(after=copy.deepcopy(before), sequence=1, ack=[1, 1], operation=4, value=1),
        ledger=[dict(command_id=cid, state="completed", digest=digest)],
        writer_start=dict(
            remote=dict(process_instance="writer-process", record_seq=0, overflow=False, records=[])
        ),
        writer_end=dict(
            remote=dict(
                process_instance="writer-process", record_seq=3, overflow=False, records=records
            )
        ),
        effect_start=10,
        source_db="source-db",
        source_after=dict(
            last_effect=11,
            meta=dict(db_id="source-db"),
            effects=[dict(payload=dict(target=20, sequence=2, operation=3, value=1, status=1))],
        ),
    )


@pytest.mark.parametrize("name", ["conveyor_reset", "capper_stop", "capper_reset"])
def test_motor_operation_requires_native_transition_and_one_retained_execution(name: str) -> None:
    # Arrange: complete acknowledged transition, command binding and replay.
    row = motor_case(name)

    # Act.
    passed = operation_ok(row)

    # Assert.
    assert passed


@pytest.mark.parametrize("name", ["conveyor_reset", "capper_reset"])
def test_reset_without_a_confirmed_fault_cannot_pass(name: str) -> None:
    # Arrange.
    row = motor_case(name)
    row["native_before"]["feedback"][4 if name == "conveyor_reset" else 1] = 0

    # Act.
    passed = operation_ok(row)

    # Assert.
    assert not passed


def test_stopping_an_already_stopped_capper_does_not_prove_stop_transition() -> None:
    # Arrange.
    row = motor_case("capper_stop")
    row["native_before"]["feedback"][0] = 0

    # Act.
    passed = operation_ok(row)

    # Assert.
    assert not passed


@pytest.mark.parametrize(
    "fault",
    [
        "restarted_motor",
        "fault_not_cleared",
        "changed_setpoint",
        "changed_mailbox_on_replay",
        "not_replayed",
        "changed_reply_target",
        "changed_ledger_digest",
        "missing_ledger",
        "wrong_native_protocol",
        "wrong_native_status",
        "extra_native_effect",
    ],
)
def test_contradictory_evidence_cannot_pass(fault: str) -> None:
    # Arrange.
    row = motor_case("conveyor_reset")
    if fault == "restarted_motor":
        row["native_after"]["feedback"][9] = 1
    elif fault == "fault_not_cleared":
        row["native_after"]["feedback"][4] = 1
    elif fault == "changed_setpoint":
        row["native_after"]["feedback"][10] = 60
    elif fault == "changed_mailbox_on_replay":
        row["native_replay"]["ack"][0] = 3
    elif fault == "not_replayed":
        row["replay_result"]["replayed"] = False
    elif fault == "changed_reply_target":
        row["result"]["target_uns_topic"] = build_command("capper", "reset").target_uns_topic
    elif fault == "changed_ledger_digest":
        row["ledger"][0]["digest"] = "0" * 64
    elif fault == "missing_ledger":
        row["ledger"] = []
    elif fault == "wrong_native_protocol":
        row["writer_end"]["remote"]["records"][2]["protocol"] = "s7"
    elif fault == "wrong_native_status":
        row["source_after"]["effects"][0]["payload"]["status"] = 3
    elif fault == "extra_native_effect":
        row["source_after"]["effects"].append(copy.deepcopy(row["source_after"]["effects"][0]))

    # Act.
    passed = operation_ok(row)

    # Assert.
    assert not passed


def test_missing_writer_record_is_incomplete_evidence() -> None:
    # Arrange.
    row = motor_case("capper_stop")
    row["writer_end"]["remote"]["records"].pop(1)

    # Act / Assert: never treat a broken capture fence as a successful operation.
    with pytest.raises(ValueError, match="Incomplete writer"):
        operation_ok(row)


def test_missing_capture_and_operations_report_unknown() -> None:
    # Arrange.
    data: dict[str, Any] = dict(cases=[], errors=["capture interrupted"])

    # Act.
    checks = check_case(data, {}, {})

    # Assert.
    assert len(checks) == 5
    assert {c["status"] for c in checks} == {"unknown"}


@pytest.mark.parametrize(
    "fault",
    [
        "wrong_operation",
        "failed_ack",
        "replay_changed_sequence",
        "setpoint_changed",
        "motor_restarted",
    ],
)
def test_s7_reset_requires_matching_mailbox_ack_and_stopped_feedback(fault: str) -> None:
    # Arrange.
    row = motor_case("capper_reset")
    if fault == "wrong_operation":
        row["native_after"]["mailbox"] = struct.pack(">HHHHH", 2, 1, 1, 2, 1).hex()
    elif fault == "failed_ack":
        row["native_after"]["mailbox"] = struct.pack(">HHHHH", 2, 3, 1, 2, 3).hex()
    elif fault == "replay_changed_sequence":
        row["native_replay"]["mailbox"] = struct.pack(">HHHHH", 3, 3, 1, 3, 1).hex()
    elif fault == "setpoint_changed":
        row["native_after"]["feedback"][2] = 1300
    elif fault == "motor_restarted":
        row["native_after"]["feedback"][0] = 1

    # Act.
    passed = operation_ok(row)

    # Assert.
    assert not passed


@pytest.mark.asyncio
@pytest.mark.parametrize("feedback_arrives", [True, False])
async def test_fault_injection_waits_for_feedback_after_mailbox_ack(monkeypatch, feedback_arrives):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, MagicMock

    import two_cluster_operations as operations

    healthy = {"feedback": [0] * 12}
    faulted = {"feedback": [0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0]}
    native = MagicMock(side_effect=[healthy, healthy, faulted])
    cluster = SimpleNamespace(native=native, native_ports={"modbus-simulator": 5020})
    client = SimpleNamespace(
        read_holding_registers=AsyncMock(
            side_effect=[
                SimpleNamespace(registers=[9, 1], isError=lambda: False),
                SimpleNamespace(registers=[10, 1], isError=lambda: False),
            ]
        ),
        write_registers=AsyncMock(return_value=SimpleNamespace(isError=lambda: False)),
        write_register=AsyncMock(return_value=SimpleNamespace(isError=lambda: False)),
    )
    context = MagicMock()
    context.__aenter__ = AsyncMock(return_value=client)
    context.__aexit__ = AsyncMock(return_value=False)
    monkeypatch.setattr(operations, "AsyncModbusTcpClient", lambda *a, **k: context)
    monkeypatch.setattr(operations.asyncio, "sleep", AsyncMock())
    ticks = iter([0, 1] if feedback_arrives else [0, 9])
    monkeypatch.setattr(operations, "time", SimpleNamespace(monotonic=lambda: next(ticks)))

    if feedback_arrives:
        result = await operations.inject_fault(cluster, "conveyor")
    else:
        with pytest.raises(RuntimeError, match="Fault setup feedback missing"):
            await operations.inject_fault(cluster, "conveyor")

    if feedback_arrives:
        assert result["ack"] == [10, 1]
        assert result["after"] == faulted
        assert native.call_count == 3
    else:
        assert native.call_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("settled", [True, False])
async def test_reset_endpoint_waits_for_publication_but_retains_failed_feedback(
    monkeypatch, settled
):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, MagicMock

    import two_cluster_operations as operations

    faulted = {"feedback": [0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 40, 0]}
    cleared = {"feedback": [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 40, 0]}
    cluster = SimpleNamespace(native=MagicMock(side_effect=[faulted, cleared]))
    ticks = iter([0, 1] if settled else [0, 9])
    monkeypatch.setattr(operations, "time", SimpleNamespace(monotonic=lambda: next(ticks)))
    monkeypatch.setattr(operations.asyncio, "sleep", AsyncMock())

    observed = await operations.stopped_feedback(cluster, "conveyor")

    assert observed == (cleared if settled else faulted)
    assert cluster.native.call_count == (2 if settled else 1)

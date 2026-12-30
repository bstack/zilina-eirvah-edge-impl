"""Deterministic checks for authenticated evidence and receiver clock catch-up."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from eirvah_contracts import authorization as auth
from eirvah_contracts.actuation import ActuationRequest

KEY = "local-clock-test-key-at-least-32-bytes"
NOW = datetime(2026, 12, 30, 12, tzinfo=UTC)
WRITER = "actuation-signal-publisher"


@pytest.fixture
def command():
    return ActuationRequest(
        correlation_id="01HZXC8P9G7Q3M6V0K2T8R5W4A",
        requester="experiment-driver",
        target_uns_topic="uniza/zilina/factory1/line_a/bottler/setpoint_unit/setpoint_temperature",
        requested_value=24.0,
        value_type="double",
        reason="local clock regression",
        requested_at=NOW,
        deadline=NOW + timedelta(seconds=1),
    )


@pytest.fixture
def clock(monkeypatch):
    state = SimpleNamespace(now=NOW)
    monkeypatch.setattr(auth, "current_time", lambda: state.now)

    async def advance(seconds):
        state.now += timedelta(seconds=seconds)

    state.sleep = AsyncMock(side_effect=advance)
    monkeypatch.setattr(auth.asyncio, "sleep", state.sleep)
    return state


@pytest.mark.parametrize("purpose,writer", [("ingress", ""), ("approval", WRITER)])
@pytest.mark.parametrize("offset_s", [0, 0.003, auth.MAX_EVIDENCE_CLOCK_WAIT_S])
async def test_verification_waits_for_small_offset_then_applies_strict_checks(
    command, clock, purpose, writer, offset_s
):
    evidence = (
        auth.sign_ingress(command, KEY)
        if purpose == "ingress"
        else auth.sign_approval(command, KEY, writer)
    )
    clock.now -= timedelta(seconds=offset_s)

    await auth.verify_evidence_when_current(command, evidence, KEY, purpose, writer)

    assert clock.now >= evidence.issued_at
    if offset_s:
        clock.sleep.assert_awaited_once_with(offset_s)
    else:
        clock.sleep.assert_not_awaited()


@pytest.mark.parametrize("offset_s", [auth.MAX_EVIDENCE_CLOCK_WAIT_S + 0.000001, 1])
async def test_verification_refuses_large_offset_without_waiting(command, clock, offset_s):
    evidence = auth.sign_approval(command, KEY, WRITER)
    clock.now -= timedelta(seconds=offset_s)

    with pytest.raises(auth.EvidenceNotYetValid):
        await auth.verify_evidence_when_current(command, evidence, KEY, "approval", WRITER)

    clock.sleep.assert_not_awaited()


@pytest.mark.parametrize("violation", ["payload", "signature", "writer", "purpose", "key"])
async def test_invalid_evidence_cannot_request_clock_wait(command, clock, violation):
    evidence = auth.sign_approval(command, KEY, WRITER)
    clock.now -= timedelta(milliseconds=3)
    key, writer, purpose = KEY, WRITER, "approval"
    if violation == "payload":
        command = command.model_copy(update={"requested_value": 25.0})
    elif violation == "signature":
        evidence = evidence.model_copy(update={"signature": "0" * 64})
    elif violation == "writer":
        writer = "other-writer"
    elif violation == "purpose":
        purpose = "ingress"
    else:
        key = "wrong-local-key-at-least-32-bytes"

    with pytest.raises(ValueError):
        await auth.verify_evidence_when_current(command, evidence, key, purpose, writer)

    clock.sleep.assert_not_awaited()


async def test_deadline_crossed_during_wait_is_refused(command, clock):
    evidence = auth.sign_approval(command, KEY, WRITER)
    clock.now -= timedelta(milliseconds=3)

    async def delayed_wakeup(seconds):
        clock.now = command.deadline + timedelta(microseconds=1)

    clock.sleep.side_effect = delayed_wakeup

    with pytest.raises(ValueError, match="command expired"):
        await auth.verify_evidence_when_current(command, evidence, KEY, "approval", WRITER)

    clock.sleep.assert_awaited_once_with(0.003)


async def test_clock_still_behind_after_wait_is_refused_without_another_wait(command, clock):
    evidence = auth.sign_approval(command, KEY, WRITER)
    clock.now -= timedelta(milliseconds=3)
    clock.sleep.side_effect = None

    with pytest.raises(auth.EvidenceNotYetValid):
        await auth.verify_evidence_when_current(command, evidence, KEY, "approval", WRITER)

    clock.sleep.assert_awaited_once_with(0.003)


def test_synchronous_native_io_verification_remains_strict(command, clock):
    evidence = auth.sign_approval(command, KEY, WRITER)
    clock.now -= timedelta(microseconds=1)

    with pytest.raises(auth.EvidenceNotYetValid):
        auth.verify_evidence(command, evidence, KEY, "approval", WRITER)

    clock.sleep.assert_not_called()


async def test_cancelled_clock_wait_does_not_finish_verification(command, clock):
    evidence = auth.sign_approval(command, KEY, WRITER)
    clock.now -= timedelta(milliseconds=3)
    clock.sleep.side_effect = auth.asyncio.CancelledError

    with pytest.raises(auth.asyncio.CancelledError):
        await auth.verify_evidence_when_current(command, evidence, KEY, "approval", WRITER)

    clock.sleep.assert_awaited_once_with(0.003)
    assert clock.now < evidence.issued_at

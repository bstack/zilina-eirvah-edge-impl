"""Clock transport recovery and unchanged conservative calibration boundaries."""

from __future__ import annotations

import json
import queue
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from deployment_timing import ClockCapture

from tests.scripts.test_deployment_evidence import refresh, timing_package


@pytest.mark.parametrize("failure", ["timeout", "eof", "pipe"])
def test_transport_interruption_recovers_without_using_late_reply(monkeypatch, failure):
    capture = ClockCapture(
        dict(component="writer", context="owned", namespace="test", pod="pod", uid="uid")
    )
    capture.policy = {**capture.policy, "interval_s": 0, "capacity": 10}
    opened = []
    closed = []
    attempts = []

    class Responses(queue.Queue):
        def get(self, *args, **kwargs):
            if len(opened) == 1 and attempts[-1] == 2 and failure == "timeout":
                # Delayed response remains in the old queue when the wait expires.
                raise queue.Empty()
            return super().get(*args, **kwargs)

    def open_session():
        lines = Responses()
        process = MagicMock()
        opened.append((process, lines))

        def write(line):
            seq = json.loads(line)["sequence"]
            attempts.append(seq)
            if seq == 2 and failure == "pipe":
                raise BrokenPipeError()
            if seq == 2 and failure == "eof":
                lines.put(None)
            else:
                lines.put(json.dumps(dict(sequence=seq, clock={"sample": seq})))
            if seq == 4:
                capture.stopped.set()

        process.stdin.write.side_effect = write
        capture.process = process
        return process, lines

    def close_session(process):
        closed.append(process)
        capture.process = None

    monkeypatch.setattr(capture, "_open", open_session)
    monkeypatch.setattr(capture, "_close", close_session)

    capture._run()

    assert [r["sequence"] for r in capture.samples] == [1, 2, 3]
    assert [r["transport_sequence"] for r in capture.samples] == [1, 3, 4]
    assert [r["session"] for r in capture.samples] == [1, 2, 2]
    assert [r["remote"]["sequence"] for r in capture.samples] == [1, 3, 4]
    assert len(opened) == len(closed) == 2
    assert len(capture.interruptions) == 1
    assert capture.interruptions[0]["transport_sequence"] == 2
    assert (
        capture.interruptions[0]["error_type"]
        == {"timeout": "Empty", "eof": "EOFError", "pipe": "BrokenPipeError"}[failure]
    )
    assert capture.errors == []


def test_wrong_response_identity_is_not_relabelled_as_a_recovered_sample(monkeypatch):
    capture = ClockCapture(
        dict(component="writer", context="owned", namespace="test", pod="pod", uid="uid")
    )
    process = MagicMock()
    lines = queue.Queue()
    lines.put(json.dumps(dict(sequence=999, clock={})))
    monkeypatch.setattr(capture, "_open", lambda: (process, lines))
    close = MagicMock()
    monkeypatch.setattr(capture, "_close", close)

    capture._run()

    assert capture.samples == []
    assert capture.errors == ["clock probe stopped: ValueError"]
    close.assert_called_once_with(process)


def test_normal_stop_during_transport_read_does_not_record_an_interruption(monkeypatch):
    capture = ClockCapture(
        dict(component="writer", context="owned", namespace="test", pod="pod", uid="uid")
    )
    process = MagicMock()

    def stop_read(*args, **kwargs):
        capture.stopped.set()
        raise EOFError()

    lines = SimpleNamespace(get=stop_read)
    monkeypatch.setattr(capture, "_open", lambda: (process, lines))
    monkeypatch.setattr(capture, "_close", MagicMock())

    capture._run()

    assert capture.interruptions == capture.errors == []


def test_recovered_transport_still_calibrates_only_from_real_bracketing_samples():
    p = timing_package()
    evidence = p["run"]["timing"]
    evidence["interruptions"] = [{"error_type": "Empty", "after_sample": 1}]
    for i, sample in enumerate(evidence["samples"]):
        sample.update(transport_sequence=1 if i == 0 else 3, session=i + 1)
        sample["remote"]["sequence"] = sample["transport_sequence"]

    refresh(p)

    assert p["timing_summary"]["status"] == "pass"
    assert p["timing_summary"]["transport_interruptions"] == evidence["interruptions"]
    assert p["timing_summary"]["calibrated_records"] == 4


@pytest.mark.parametrize("mutation", ["wide", "missing", "echo", "regression", "domain"])
def test_reconnection_cannot_hide_missing_or_invalid_clock_evidence(mutation):
    p = timing_package()
    evidence = p["run"]["timing"]
    evidence["interruptions"] = [{"error_type": "Empty", "after_sample": 1}]
    for i, sample in enumerate(evidence["samples"]):
        sample.update(transport_sequence=i + 1, session=i + 1)
        sample["remote"]["sequence"] = i + 1
    last = evidence["samples"][-1]
    if mutation == "wide":
        for snapshot in (last["client_before"], last["client_after"], last["remote"]["clock"]):
            for k in ("monotonic_before_ns", "monotonic_after_ns", "wall_time_ns"):
                snapshot[k] += 10_000_000_000
    elif mutation == "missing":
        evidence["samples"].pop()
    elif mutation == "echo":
        last["remote"]["sequence"] = 999
    elif mutation == "regression":
        last["session"] = 0
    elif mutation == "domain":
        last["remote"]["clock"]["clock_domain"] = "another-host"

    refresh(p)

    assert p["timing_summary"]["status"] == "unknown"
    assert p["timing_summary"]["issues"]

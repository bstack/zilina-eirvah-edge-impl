from __future__ import annotations

import json
from types import SimpleNamespace

import pytest
from e1_completion import (
    ProcessingTracker,
    WorkerTelemetry,
    assess_processing,
    wait_for_worker_drain,
)

CAPTURE = "a" * 64


def row(number=1, status="unresolved"):
    return {
        "id": f"{number:026d}",
        "flow": "data",
        "status": status,
        "submitted_s": 0.0,
        "completed_s": 0.1 if status == "completed" else None,
    }


def reply(request, sequence=1, worker="worker-1", epoch="epoch-1"):
    return SimpleNamespace(
        data=json.dumps({"correlation_id": request["id"], "status": "ok"}).encode(),
        headers={
            "X-Eirvah-Worker": worker,
            "X-Eirvah-Worker-Epoch": epoch,
            "X-Eirvah-Completion-Sequence": str(sequence),
        },
    )


def snapshot(completed=1, pending=0, inflight=0):
    return {
        "expected_workers": ["worker-1"],
        "workers": [
            {
                "capture_id": CAPTURE,
                "worker": "worker-1",
                "epoch": "epoch-1",
                "completed": completed,
                "reply_published": completed,
                "reply_errors": 0,
                "processing_errors": 0,
                "admission_waiting": 0,
                "in_flight": inflight,
                "application_queues": {"shared": 0},
                "subscriptions": [
                    {
                        "subject": "e1.data",
                        "pending_messages": pending,
                        "pending_bytes": pending * 100,
                    }
                ],
            }
        ],
        "errors": [],
    }


def test_late_processing_confirmation_does_not_change_the_client_timeout(tmp_path):
    request = row()
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    tracker.register(request, "measurement", 0.0)

    tracker.record(reply(request), observed_at=25.0)
    checks, metrics = assess_processing(tracker.evidence(snapshot()), [request], CAPTURE)

    assert request["status"] == "unresolved"
    assert metrics["measurement"]["processing_confirmed_without_timely_reply"] == 1
    assert metrics["measurement"]["unconfirmed_processing"] == 0
    assert checks["worker_queue_drained"] is True
    tracker.close()


def test_empty_application_queue_does_not_hide_nats_pending_messages(tmp_path):
    request = row(status="completed")
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    tracker.register(request, "measurement", 0.0)
    tracker.record(reply(request), observed_at=0.1)

    checks, _ = assess_processing(tracker.evidence(snapshot(pending=4)), [request], CAPTURE)

    assert checks["worker_queue_drained"] is False
    tracker.close()


def test_inflight_compute_prevents_a_false_drained_result(tmp_path):
    request = row(status="completed")
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    tracker.register(request, "measurement", 0.0)
    tracker.record(reply(request), observed_at=0.1)

    checks, _ = assess_processing(tracker.evidence(snapshot(inflight=1)), [request], CAPTURE)

    assert checks["worker_queue_drained"] is False
    tracker.close()


def test_worker_counter_exposes_a_missing_completion_observation(tmp_path):
    request = row()
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    tracker.register(request, "measurement", 0.0)

    with pytest.raises(ValueError, match=r"completion.*coverage"):
        assess_processing(tracker.evidence(snapshot()), [request], CAPTURE)

    tracker.close()


def test_missing_worker_snapshot_never_claims_a_clean_drain(tmp_path):
    request = row()
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    tracker.register(request, "measurement", 0.0)
    missing = {"expected_workers": ["worker-1"], "workers": [], "errors": ["timeout"]}

    with pytest.raises(ValueError, match=r"worker.*snapshot"):
        assess_processing(tracker.evidence(missing), [request], CAPTURE)

    tracker.close()


def test_duplicate_processing_identity_is_not_silently_counted_once(tmp_path):
    request = row()
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    tracker.register(request, "measurement", 0.0)
    tracker.record(reply(request), observed_at=1.0)

    tracker.record(reply(request, sequence=2), observed_at=2.0)

    with pytest.raises(ValueError, match="collection"):
        assess_processing(tracker.evidence(snapshot(completed=2)), [request], CAPTURE)
    tracker.close()


def test_warmup_and_measurement_are_reconciled_separately(tmp_path):
    warmup, measured = row(1), row(2)
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    tracker.register(warmup, "warmup", 0.0)
    tracker.register(measured, "measurement", 120.0)
    tracker.record(reply(warmup), observed_at=130.0)

    checks, metrics = assess_processing(tracker.evidence(snapshot()), [measured], CAPTURE)

    assert metrics["warmup"]["processing_confirmed_without_timely_reply"] == 1
    assert metrics["measurement"]["unconfirmed_processing"] == 1
    assert checks["worker_processing_complete"] is False
    tracker.close()


def test_worker_snapshot_includes_subscription_buffers_and_active_work():
    telemetry = WorkerTelemetry(CAPTURE, "worker-1")
    telemetry.in_flight = 2
    queues = {"shared": SimpleNamespace(qsize=lambda: 3)}
    subscriptions = [SimpleNamespace(subject="e1.data", pending_msgs=7, pending_bytes=70)]

    state = telemetry.snapshot(queues, subscriptions)

    assert state["application_queues"] == {"shared": 3}
    assert state["subscriptions"][0]["pending_messages"] == 7
    assert state["in_flight"] == 2


@pytest.mark.asyncio
async def test_bounded_overload_can_drain_after_all_callers_have_timed_out(tmp_path):
    request = row()
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    tracker.register(request, "measurement", 0.0)
    clock = [0.0]

    async def probe(timeout):
        if clock[0] == 0:
            return snapshot(completed=0, pending=1)
        tracker.record(reply(request), observed_at=25.0)
        return snapshot()

    async def advance(seconds):
        clock[0] += seconds

    result = await wait_for_worker_drain(
        tracker, probe, deadline=3.0, now=lambda: clock[0], sleep=advance, poll_interval=1.0
    )

    assert result["status"] == "drained"
    assert request["status"] == "unresolved"
    assert result["cohorts"]["measurement"]["processing_confirmed_without_timely_reply"] == 1
    tracker.close()


@pytest.mark.asyncio
async def test_drain_cutoff_retains_unfinished_work_without_extending_the_budget(tmp_path):
    request = row()
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    tracker.register(request, "measurement", 0.0)
    clock = [0.0]

    async def probe(timeout):
        return snapshot(completed=0, pending=1)

    async def advance(seconds):
        clock[0] += seconds

    result = await wait_for_worker_drain(
        tracker, probe, deadline=2.0, now=lambda: clock[0], sleep=advance, poll_interval=1.0
    )

    assert result["status"] == "not_drained"
    assert result["cohorts"]["measurement"]["unconfirmed_processing"] == 1
    assert clock[0] <= 2.0
    tracker.close()


def test_newer_observed_completions_are_not_rejected_as_an_old_snapshot(tmp_path):
    request = row(status="completed")
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    tracker.register(request, "measurement", 0.0)
    tracker.record(reply(request), observed_at=0.1)

    checks, _ = assess_processing(tracker.evidence(snapshot(completed=0)), [request], CAPTURE)

    assert checks["worker_processing_complete"] is True
    tracker.close()


def test_nonfinite_completion_time_is_rejected(tmp_path):
    request = row()
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    tracker.register(request, "measurement", 0.0)

    tracker.record(reply(request), observed_at=float("nan"))

    with pytest.raises(ValueError, match="collection"):
        assess_processing(tracker.evidence(snapshot(completed=0)), [request], CAPTURE)
    tracker.close()


def test_omitting_a_subscription_buffer_is_not_accepted_as_zero_pending(tmp_path):
    request = row(status="completed")
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    tracker.register(request, "measurement", 0.0)
    tracker.record(reply(request), observed_at=0.1)
    incomplete = snapshot()
    incomplete["workers"][0]["subscriptions"] = []

    with pytest.raises(ValueError, match="queue snapshot"):
        assess_processing(tracker.evidence(incomplete), [request], CAPTURE)

    tracker.close()


def test_completion_after_the_observation_cutoff_is_rejected(tmp_path):
    request = row()
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    tracker.register(request, "measurement", 0.0)
    tracker.record(reply(request), observed_at=301.0)

    with pytest.raises(ValueError, match="observation window"):
        assess_processing(tracker.evidence(snapshot()), [request], CAPTURE, measurement_end_s=300.0)

    tracker.close()


@pytest.mark.asyncio
async def test_failed_queue_probe_is_retained_as_unknown_until_the_deadline(tmp_path):
    tracker = ProcessingTracker(CAPTURE, tmp_path / "completions.jsonl")
    clock = [0.0]

    async def failed_probe(timeout):
        raise RuntimeError("worker inventory unavailable")

    async def advance(seconds):
        clock[0] += seconds

    result = await wait_for_worker_drain(
        tracker, failed_probe, deadline=1.0, now=lambda: clock[0], sleep=advance
    )

    assert result["status"] == "unknown"
    assert "worker inventory unavailable" in result["assessment_error"]
    assert clock[0] <= 1.0
    tracker.close()

"""Independent benchmark processing replies and bounded server-side drain evidence.

This observes normal replies on a dedicated inbox subscription; it does not extend
request deadlines, retry work, or convert a client timeout into timely success.
"""

from __future__ import annotations

import asyncio
import json
import math
import time
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, TextIO


def status_subject(capture_id: str, worker: str) -> str:
    if not capture_id or not worker or any(c in ".*>" or c.isspace() for c in capture_id + worker):
        raise ValueError("Invalid processing status identity")
    return f"e1.capture.{capture_id}.{worker}"


async def query_worker_snapshots(
    nc: Any, capture_id: str, workers: list[str], timeout: float
) -> dict[str, Any]:
    async def query(worker: str) -> dict[str, Any]:
        reply = await nc.request(status_subject(capture_id, worker), b"{}", timeout=timeout)
        state = json.loads(reply.data)
        if (
            not isinstance(state, dict)
            or state.get("worker") != worker
            or state.get("capture_id") != capture_id
        ):
            raise ValueError("Foreign worker status reply")
        return state

    replies = await asyncio.gather(*(query(w) for w in workers), return_exceptions=True)
    return {
        "expected_workers": workers,
        "workers": [r for r in replies if isinstance(r, dict)],
        "errors": [type(r).__name__ for r in replies if isinstance(r, BaseException)],
    }


class WorkerTelemetry:
    def __init__(self, capture_id: str, worker: str) -> None:
        self.subject = status_subject(capture_id, worker)
        self.capture_id, self.worker = capture_id, worker
        self.epoch = uuid.uuid4().hex
        self.completed = 0
        self.reply_published = 0
        self.reply_errors = 0
        self.processing_errors = 0
        self.admission_waiting = 0
        self.in_flight = 0

    def snapshot(self, queues: dict[str, Any], subscriptions: list[Any]) -> dict[str, Any]:
        return {
            "capture_id": self.capture_id,
            "worker": self.worker,
            "epoch": self.epoch,
            "completed": self.completed,
            "reply_published": self.reply_published,
            "reply_errors": self.reply_errors,
            "processing_errors": self.processing_errors,
            "admission_waiting": self.admission_waiting,
            "in_flight": self.in_flight,
            "application_queues": {k: q.qsize() for k, q in queues.items()},
            "subscriptions": [
                {
                    "subject": s.subject,
                    "pending_messages": s.pending_msgs,
                    "pending_bytes": s.pending_bytes,
                }
                for s in subscriptions
            ],
        }


class ProcessingTracker:
    def __init__(self, capture_id: str, journal: Path) -> None:
        self.capture_id = capture_id
        self.entries: dict[str, tuple[dict[str, Any], str, float]] = {}
        self.completions: dict[str, dict[str, Any]] = {}
        self.errors: Counter[str] = Counter()
        self.sequences: dict[tuple[str, str], set[int]] = {}
        self.max_sequences: dict[tuple[str, str], int] = {}
        self.totals: dict[str, Counter[str]] = {c: Counter() for c in ("warmup", "measurement")}
        self._journal: TextIO = journal.open("w", encoding="utf-8", buffering=1024 * 1024)

    def register(self, row: dict[str, Any], cohort: str, origin: float) -> None:
        if cohort not in {"warmup", "measurement"} or row["id"] in self.entries:
            raise ValueError("Duplicate/invalid processing registration")
        row["processing_expected"] = True
        self.entries[row["id"]] = (row, cohort, origin)
        row["processing_client_reply_observed"] = timely_reply(row)
        self.totals[cohort]["submitted"] += 1

    def record(self, message: Any, *, observed_at: float | None = None) -> None:
        try:
            payload = json.loads(message.data)
            if not isinstance(payload, dict) or "correlation_id" not in payload:
                return  # Status probes use plain JSON, not processing envelopes.
            cid = payload["correlation_id"]
            headers = message.headers or {}
            if cid not in self.entries:
                self.errors["foreign_processing_identity"] += 1
                return
            if cid in self.completions:
                self.errors["duplicate_processing_identity"] += 1
                return
            row, cohort, origin = self.entries[cid]
            cid = row["id"]
            event = {
                "id": cid,
                "cohort": cohort,
                "flow": row["flow"],
                "worker": headers["X-Eirvah-Worker"],
                "epoch": headers["X-Eirvah-Worker-Epoch"],
                "sequence": int(headers["X-Eirvah-Completion-Sequence"]),
                "status": payload["status"],
                "observed_s": (time.monotonic() if observed_at is None else observed_at) - origin,
            }
            if (
                not event["worker"]
                or not event["epoch"]
                or not 1 <= event["sequence"] <= 1200000
                or event["status"] not in {"ok", "error"}
                or not math.isfinite(event["observed_s"])
                or event["observed_s"] < 0
            ):
                raise ValueError("Invalid processing reply")
            key = (event["worker"], event["epoch"])
            seen = self.sequences.setdefault(key, set())
            if event["sequence"] in seen:
                raise ValueError("Duplicate processing sequence")
            seen.add(event["sequence"])
            self.max_sequences[key] = max(self.max_sequences.get(key, 0), event["sequence"])
            self.completions[cid] = event
            self.totals[cohort]["confirmed"] += 1
            self.totals[cohort][event["status"]] += 1
            if event["status"] == "ok" and row["processing_client_reply_observed"]:
                self.totals[cohort]["timely_confirmed"] += 1
            self._journal.write(json.dumps(event, separators=(",", ":")) + "\n")
        except (ValueError, KeyError, TypeError, OSError):
            self.errors["malformed_or_unrecorded_processing_reply"] += 1

    def mark_client_reply(self, row: dict[str, Any]) -> None:
        if row.get("processing_client_reply_observed"):
            return
        row["processing_client_reply_observed"] = True
        event = self.completions.get(row["id"])
        if event and event["status"] == "ok":
            self.totals[event["cohort"]]["timely_confirmed"] += 1

    def cohort_summary(self) -> dict[str, Any]:
        return {
            c: {
                "processing_submitted": n["submitted"],
                "processing_confirmed": n["confirmed"],
                "processing_successful": n["ok"],
                "processing_failed": n["error"],
                "processing_confirmed_without_timely_reply": n["ok"] - n["timely_confirmed"],
                "unconfirmed_processing": n["submitted"] - n["confirmed"],
            }
            for c, n in self.totals.items()
        }

    def drain_checks(self, snapshot: dict[str, Any]) -> dict[str, bool]:
        if self.errors:
            raise ValueError("Processing collection incomplete")
        pending = snapshot_pending(snapshot, self.capture_id, self.sequences, self.max_sequences)
        complete = len(self.entries) == len(self.completions)
        return {
            "worker_processing_complete": complete,
            "worker_processing_successful": complete
            and not any(n["error"] for n in self.totals.values()),
            "worker_queue_drained": complete and pending == 0,
        }

    async def receive(self, message: Any) -> None:
        self.record(message)

    async def collection_error(self, error: Exception) -> None:
        self.errors["observer:" + type(error).__name__] += 1

    def evidence(self, snapshot: dict[str, Any]) -> dict[str, Any]:
        warmup = [
            {"id": row["id"], "flow": row["flow"], "timely_reply": timely_reply(row)}
            for row, cohort, _ in self.entries.values()
            if cohort == "warmup"
        ]
        return {
            "schema_version": "1.0",
            "capture_id": self.capture_id,
            "warmup_requests": warmup,
            "completions": list(self.completions.values()),
            "snapshot": snapshot,
            "collection_errors": dict(self.errors),
        }

    def measured_rows(self) -> list[dict[str, Any]]:
        return [r for r, cohort, _ in self.entries.values() if cohort == "measurement"]

    def close(self) -> None:
        self._journal.close()


def timely_reply(row: dict[str, Any]) -> bool:
    return (
        row.get("processing_reply_s") is not None
        if row["flow"] == "command"
        else row.get("status") == "completed" and row.get("completed_s") is not None
    )


def count(value: Any) -> int:
    if type(value) is not int or value < 0:
        raise ValueError("Invalid processing/queue counter")
    return value


def snapshot_pending(
    state: dict[str, Any],
    capture_id: str,
    sequences: dict[tuple[str, str], set[int]],
    maxima: dict[tuple[str, str], int] | None = None,
) -> int:
    if any((maxima[k] if maxima is not None else max(v)) != len(v) for k, v in sequences.items()):
        raise ValueError("Processing completion sequence coverage incomplete")
    names = state.get("expected_workers", [])
    workers = state.get("workers", [])
    if (
        state.get("errors")
        or not names
        or len(set(names)) != len(names)
        or len(workers) != len(names)
        or {w["worker"] for w in workers} != set(names)
    ):
        raise ValueError("Live worker snapshot incomplete")
    pending = 0
    for w in workers:
        if w["capture_id"] != capture_id or not w["epoch"]:
            raise ValueError("Worker snapshot capture mismatch")
        completed, published = count(w["completed"]), count(w["reply_published"])
        if published > completed:
            raise ValueError("Worker reply counter exceeds completions")
        reply_errors = count(w["reply_errors"])
        if published + reply_errors > completed:
            raise ValueError("Worker publication counters exceed completions")
        count(w["processing_errors"])
        seen = sequences.get((w["worker"], w["epoch"]), set())
        # Reply observations can be newer than the status snapshot. Missing
        # published replies expose telemetry loss; active publication is in-flight.
        if published > len(seen) or reply_errors:
            raise ValueError("Worker completion reply coverage incomplete")
        in_flight = count(w["in_flight"])
        if completed - published - reply_errors > in_flight:
            raise ValueError("Worker processing/publication counters do not reconcile")
        pending += count(w["admission_waiting"]) + in_flight
        if not w["application_queues"] or not w["subscriptions"]:
            raise ValueError("Worker queue snapshot incomplete")
        pending += sum(count(n) for n in w["application_queues"].values())
        for sub in w["subscriptions"]:
            count(sub["pending_bytes"])
            pending += count(sub["pending_messages"])
    return pending


def assess_processing(
    raw: dict[str, Any],
    rows: list[dict[str, Any]],
    capture_id: str,
    *,
    measurement_end_s: float | None = None,
) -> tuple[dict[str, bool], dict[str, Any]]:
    if raw.get("schema_version") != "1.0" or raw.get("capture_id") != capture_id:
        raise ValueError("Processing evidence capture mismatch")
    if raw.get("collection_errors"):
        raise ValueError("Processing collection incomplete")
    expected: dict[str, tuple[str, str, bool]] = {}
    for r in raw["warmup_requests"]:
        if type(r["timely_reply"]) is not bool or r["id"] in expected:
            raise ValueError("Invalid warmup processing identity")
        expected[r["id"]] = ("warmup", r["flow"], r["timely_reply"])
    for r in rows:
        if type(r.get("processing_expected")) is not bool:
            raise ValueError("Missing explicit processing submission attribution")
        if r["flow"] == "data" and r.get("status") == "completed" and not r["processing_expected"]:
            raise ValueError("Successful data reply without processing submission")
        if not r["processing_expected"]:
            continue
        if r["id"] in expected:
            raise ValueError("Duplicate expected processing identity")
        expected[r["id"]] = ("measurement", r["flow"], timely_reply(r))
    observed: dict[str, dict[str, Any]] = {}
    sequences: dict[tuple[str, str], set[int]] = {}
    for event in raw["completions"]:
        cid = event["id"]
        if cid not in expected or cid in observed:
            raise ValueError("Foreign/duplicate processing completion identity")
        cohort, flow, _ = expected[cid]
        if (
            event["cohort"] != cohort
            or event["flow"] != flow
            or event["status"] not in {"ok", "error"}
            or not event["worker"]
            or not event["epoch"]
            or type(event["observed_s"]) not in (int, float)
            or not math.isfinite(event["observed_s"])
            or event["observed_s"] < 0
        ):
            raise ValueError("Invalid processing completion attribution")
        if (
            cohort == "measurement"
            and measurement_end_s is not None
            and event["observed_s"] > measurement_end_s
        ):
            raise ValueError("Processing reply outside observation window")
        sequence = count(event["sequence"])
        key = (event["worker"], event["epoch"])
        seen = sequences.setdefault(key, set())
        if not sequence or sequence in seen:
            raise ValueError("Invalid/duplicate processing sequence")
        seen.add(sequence)
        observed[cid] = event
    if any(max(v) != len(v) for v in sequences.values()):
        raise ValueError("Processing completion sequence coverage incomplete")
    pending = snapshot_pending(raw["snapshot"], capture_id, sequences)
    metrics: dict[str, Any] = {}
    for cohort in ("warmup", "measurement"):
        ids = [cid for cid, (c, _, _) in expected.items() if c == cohort]
        success = [cid for cid in ids if observed.get(cid, {}).get("status") == "ok"]
        metrics[cohort] = {
            "processing_submitted": len(ids),
            "processing_confirmed": sum(cid in observed for cid in ids),
            "processing_successful": len(success),
            "processing_failed": sum(observed.get(cid, {}).get("status") == "error" for cid in ids),
            "processing_confirmed_without_timely_reply": sum(
                not expected[cid][2] for cid in success
            ),
            "unconfirmed_processing": sum(cid not in observed for cid in ids),
        }
    complete = len(expected) == len(observed)
    return {
        "worker_processing_complete": complete,
        "worker_processing_successful": complete
        and all(e["status"] == "ok" for e in observed.values()),
        "worker_queue_drained": complete and pending == 0,
    }, metrics


async def wait_for_worker_drain(
    tracker: ProcessingTracker,
    probe: Callable[[float], Awaitable[dict[str, Any]]],
    deadline: float,
    *,
    poll_interval: float = 1.0,
    now: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> dict[str, Any]:
    samples: list[dict[str, Any]] = []
    last: dict[str, Any] = {"expected_workers": [], "workers": [], "errors": ["not_probed"]}
    error: str | None = "No worker snapshot before cutoff"
    checks: dict[str, bool] = {}
    cohorts: dict[str, Any] = {}
    started = now()
    while deadline - now() > 0.025001:
        remaining = deadline - now()
        try:
            last = await asyncio.wait_for(probe(min(2.0, remaining / 2)), timeout=remaining / 2)
            await sleep(0)
            checks = tracker.drain_checks(last)
            cohorts = tracker.cohort_summary()
            error = None
        except Exception as exc:
            # Missing/failed probes remain unknown, never an empty queue.
            # Cancellation and interrupts (BaseException) still propagate.
            error = type(exc).__name__ + ": " + str(exc)[:200]
        samples.append({"elapsed_s": now() - started, "snapshot": last, "assessment_error": error})
        if error is None and checks.get("worker_queue_drained"):
            return {
                "status": "drained",
                "last_snapshot": last,
                "samples": samples,
                "cohorts": cohorts,
                "checks": checks,
                "assessment_error": None,
                "elapsed_s": now() - started,
            }
        remaining = deadline - now() - 0.025
        if remaining <= 0.000001:
            break
        await sleep(min(poll_interval, remaining))
    return {
        "status": "unknown" if error else "not_drained",
        "last_snapshot": last,
        "samples": samples,
        "cohorts": cohorts,
        "checks": checks,
        "assessment_error": error,
        "elapsed_s": now() - started,
    }

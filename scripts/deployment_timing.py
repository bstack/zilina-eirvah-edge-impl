"""Bounded private clock probes and conservative two-cluster calibration.

No control traffic or application clock changes. Raw evidence is never rewritten.
Intervals are conditional on the pinned model, not an external UTC guarantee.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import queue
import subprocess
import threading
import time
from contextlib import suppress
from pathlib import Path
from typing import Any

from e0_capture import calibrate_record
from eirvah_observability.execution import clock_snapshot

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "config/architecture/two-cluster-timing.json"
CLOCK_PROBE = """
import json,math,os,sys,time
from contextlib import suppress
from pathlib import Path
try:
 domain='linux-monotonic:'+Path('/proc/sys/kernel/random/boot_id').read_text().strip()+':'+os.readlink('/proc/self/ns/time')
except OSError:
 domain=None
for line in sys.stdin:
 seq=json.loads(line)['sequence']
 before=time.monotonic_ns()
 wall=time.time_ns()
 after=time.monotonic_ns()
 clock=dict(wall_time_ns=wall,monotonic_before_ns=before,monotonic_after_ns=after,
            clock_domain=domain,timestamp_resolution_ns=max(1000,math.ceil(time.get_clock_info('time').resolution*1e9)))
 print(json.dumps(dict(sequence=seq,clock=clock)),flush=True)
"""


def profile() -> dict[str, Any]:
    data: dict[str, Any] = json.loads(PROFILE.read_text())
    return data


def reference_clock() -> dict[str, Any]:
    snapshot = clock_snapshot()
    resolution = max(1, math.ceil(time.get_clock_info("monotonic").resolution * 1e9))
    # Windows monotonic readings may be quantised more coarsely than wall time.
    # Expand the bracket instead of treating a zero-tick round trip as exact.
    snapshot["monotonic_before_ns"] = max(0, snapshot["monotonic_before_ns"] - resolution)
    snapshot["monotonic_after_ns"] += resolution
    snapshot["monotonic_resolution_ns"] = resolution
    return snapshot


class ClockCapture:
    """Persistent probes, reconnecting after transport loss without filling gaps."""

    def __init__(self, source: dict[str, Any]) -> None:
        self.source = {k: source[k] for k in ("component", "context", "namespace", "pod", "uid")}
        self.policy = profile()
        self.samples: list[dict[str, Any]] = []
        self.errors: list[str] = []
        self.interruptions: list[dict[str, Any]] = []
        self.stopped = threading.Event()
        self.ready = threading.Event()
        self.process: subprocess.Popen[str] | None = None
        self.worker: threading.Thread | None = None

    def start(self) -> None:
        self.worker = threading.Thread(target=self._run, daemon=True)
        self.worker.start()
        if not self.ready.wait(20):
            self.errors.append("clock probe startup unavailable")

    def _open(self) -> tuple[subprocess.Popen[str], queue.Queue[str | None]]:
        process = subprocess.Popen(
            [
                "kubectl",
                "--context",
                self.source["context"],
                "-n",
                self.source["namespace"],
                "exec",
                "-i",
                self.source["pod"],
                "--",
                "python",
                "-u",
                "-c",
                CLOCK_PROBE,
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )
        self.process = process
        lines: queue.Queue[str | None] = queue.Queue(maxsize=2)

        def read_lines() -> None:
            assert process.stdout is not None
            try:
                for line in process.stdout:
                    lines.put(line, timeout=1)
            except (OSError, ValueError, queue.Full):
                pass
            finally:
                with suppress(queue.Full):
                    lines.put(None, timeout=1)

        threading.Thread(target=read_lines, daemon=True).start()
        return process, lines

    def _close(self, process: subprocess.Popen[str]) -> None:
        if process.poll() is None:
            process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=3)
        for stream in (process.stdin, process.stdout):
            if stream is not None:
                with suppress(OSError):
                    stream.close()
        if self.process is process:
            self.process = None

    def _run(self) -> None:
        process = None
        lines = None
        session = 0
        first_in_session = False
        try:
            for attempt in range(1, self.policy["capacity"] + 1):
                if self.stopped.is_set():
                    break
                before = reference_clock()
                try:
                    if process is None:
                        process, lines = self._open()
                        session += 1
                        first_in_session = True
                    assert process.stdin is not None and lines is not None
                    # The causal bracket includes connection startup on a new session.
                    process.stdin.write(json.dumps({"sequence": attempt}) + "\n")
                    process.stdin.flush()
                    raw = lines.get(timeout=15 if first_in_session else 3)
                    if raw is None:
                        raise EOFError("clock stream closed")
                    after = reference_clock()
                except (queue.Empty, OSError, EOFError) as exc:
                    if not self.stopped.is_set():
                        self.interruptions.append(
                            {
                                "transport_sequence": attempt,
                                "session": session,
                                "error_type": type(exc).__name__,
                                "client_before": before,
                                "client_after": reference_clock(),
                                "after_sample": len(self.samples),
                            }
                        )
                    # Discard the entire transport and its private response queue.
                    # A late reply cannot be mistaken for a probe on the next session.
                    if process is not None:
                        self._close(process)
                    process, lines = None, None
                    if self.stopped.wait(self.policy["interval_s"]):
                        break
                    continue
                remote = json.loads(raw)
                if remote["sequence"] != attempt:
                    raise ValueError("clock response sequence mismatch")
                self.samples.append(
                    {
                        "sequence": len(self.samples) + 1,
                        "transport_sequence": attempt,
                        "session": session,
                        "client_before": before,
                        "client_after": after,
                        "remote": remote,
                    }
                )
                first_in_session = False
                self.ready.set()
                if self.stopped.wait(self.policy["interval_s"]):
                    break
            else:
                self.errors.append("clock probe capacity reached")
        except Exception as exc:
            self.errors.append("clock probe stopped: " + type(exc).__name__)
        finally:
            if process is not None:
                self._close(process)
            self.ready.set()

    def stop(self) -> dict[str, Any]:
        self.stopped.set()
        if self.worker is not None:
            self.worker.join(timeout=4)
        process = self.process
        if process is not None and process.poll() is None:
            process.terminate()
        if self.worker is not None:
            self.worker.join(timeout=8)
            if self.worker.is_alive():
                self.errors.append("clock worker did not stop")
        return {
            "schema_version": "1.0",
            "profile_sha256": hashlib.sha256(PROFILE.read_bytes()).hexdigest(),
            "profile": self.policy,
            "source": self.source,
            "samples": self.samples,
            "errors": self.errors,
            "interruptions": self.interruptions,
        }


def validate_snapshot(snapshot: dict[str, Any]) -> None:
    keys = ("wall_time_ns", "monotonic_before_ns", "monotonic_after_ns", "timestamp_resolution_ns")
    if any(type(snapshot.get(k)) is not int or snapshot[k] < 0 for k in keys):
        raise ValueError("invalid clock snapshot")
    if snapshot["monotonic_before_ns"] > snapshot["monotonic_after_ns"]:
        raise ValueError("reversed clock bracket")


def calibrate(package: dict[str, Any]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Derive new records from matching fenced writer journals and tight probes."""
    records = copy.deepcopy(package["records"])
    evidence = package.get("run", {}).get("timing")
    summary: dict[str, Any] = {
        "status": "unknown",
        "calibrated_records": 0,
        "uncalibrated_records": 0,
        "issues": [],
        "record_bounds": [],
    }
    if evidence is None:
        summary["issues"].append("No paired timing capture supplied")
        return records, summary
    try:
        policy = profile()
        if (
            evidence["schema_version"] != "1.0"
            or evidence["profile_sha256"] != hashlib.sha256(PROFILE.read_bytes()).hexdigest()
            or evidence["profile"] != policy
        ):
            raise ValueError("timing profile mismatch")
        summary["model"] = policy
        interruptions = evidence.get("interruptions", [])
        if not isinstance(interruptions, list):
            raise ValueError("invalid clock interruption evidence")
        summary["transport_interruptions"] = copy.deepcopy(interruptions)
        writer_segments = [
            s
            for s in package["segments"]
            if s["source"].get("component") == "actuation-signal-publisher"
        ]
        if len(writer_segments) != 1:
            raise ValueError("one fenced writer segment required")
        segment = writer_segments[0]
        from e0_capture import validate_fence

        if validate_fence(segment["start"], segment["end"]):
            raise ValueError("writer journal is incomplete")
        source = segment["source"]
        if any(
            evidence["source"].get(k) != source.get(k)
            for k in ("component", "context", "namespace", "pod", "uid")
        ):
            raise ValueError("clock probe does not belong to writer pod")
        probes = evidence["samples"]
        if not isinstance(probes, list) or not 2 <= len(probes) <= policy["capacity"]:
            raise ValueError("insufficient or overflowing clock samples")
        previous = None
        for sequence, probe in enumerate(probes, 1):
            if probe["sequence"] != sequence:
                raise ValueError("missing clock response sequence")
            if "transport_sequence" in probe:
                if (
                    type(probe["transport_sequence"]) is not int
                    or not 1 <= probe["transport_sequence"] <= policy["capacity"]
                    or type(probe.get("session")) is not int
                    or probe["session"] < 1
                    or probe["remote"].get("sequence") != probe["transport_sequence"]
                ):
                    raise ValueError("clock transport response identity mismatch")
                if previous is not None and (
                    "transport_sequence" not in previous
                    or probe["transport_sequence"] <= previous["transport_sequence"]
                    or probe["session"] < previous["session"]
                ):
                    raise ValueError("clock transport sequence moved backwards")
            elif previous is not None and "transport_sequence" in previous:
                raise ValueError("missing clock transport sequence")
            before, after, remote = (
                probe["client_before"],
                probe["client_after"],
                probe["remote"]["clock"],
            )
            for snapshot in (before, after, remote):
                validate_snapshot(snapshot)
            if (
                not remote.get("clock_domain")
                or before["monotonic_before_ns"] > after["monotonic_after_ns"]
                or before["wall_time_ns"] > after["wall_time_ns"]
            ):
                raise ValueError("invalid clock sample ordering")
            if previous is not None and (
                previous["remote"]["clock"]["clock_domain"] != remote["clock_domain"]
                or previous["client_after"]["monotonic_after_ns"] > before["monotonic_before_ns"]
                or previous["client_after"]["wall_time_ns"] > before["wall_time_ns"]
                or previous["remote"]["clock"]["wall_time_ns"] > remote["wall_time_ns"]
                or previous["client_after"].get("clock_domain") != before.get("clock_domain")
                or previous["remote"]["clock"]["monotonic_after_ns"] > remote["monotonic_before_ns"]
            ):
                raise ValueError("clock domain or time continuity changed")
            previous = probe
        for row in records:
            if row.get("component") != "actuation-signal-publisher":
                continue
            try:
                if any(
                    row.get("source", {}).get(k) != source.get(k)
                    for k in ("context", "namespace", "pod", "uid")
                ):
                    raise ValueError("record writer identity mismatch")
                low = [
                    p
                    for p in probes
                    if p["remote"]["clock"]["monotonic_after_ns"] <= row["monotonic_before_ns"]
                ]
                high = [
                    p
                    for p in probes
                    if p["remote"]["clock"]["monotonic_before_ns"] >= row["monotonic_after_ns"]
                ]
                if not low or not high:
                    raise ValueError("no bracketing probes")
                start, end = low[-1], high[0]
                gap = (
                    end["remote"]["clock"]["monotonic_before_ns"]
                    - start["remote"]["clock"]["monotonic_after_ns"]
                ) / 1e9
                if gap > policy["maximum_bracket_s"]:
                    raise ValueError("clock bracket too wide")
                calibrated = calibrate_record(row, start, end)
                row.update(calibrated)
                summary["calibrated_records"] += 1
                summary["record_bounds"].append(
                    {
                        "record_id": row["record_id"],
                        "clock_uncertainty_s": row["clock_uncertainty_s"],
                        "probes": [start["sequence"], end["sequence"]],
                    }
                )
            except (KeyError, TypeError, ValueError) as exc:
                row["clock_uncertainty_s"] = None
                summary["uncalibrated_records"] += 1
                summary["issues"].append(str(exc))
        summary["issues"] += evidence.get("errors", [])
        if (
            summary["calibrated_records"]
            and not summary["uncalibrated_records"]
            and not summary["issues"]
        ):
            summary["status"] = "pass"
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        summary["issues"].append(str(exc))
        # Never accept a claimed numeric uncertainty without validated probes.
        for row in records:
            if row.get("component") == "actuation-signal-publisher":
                row["clock_uncertainty_s"] = None
    summary["issues"] = sorted(set(summary["issues"]))
    return records, summary

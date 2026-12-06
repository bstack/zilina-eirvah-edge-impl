"""Read-only bounded observation-age checks for the owned two-cluster fixture."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import sys
import time
from datetime import UTC, datetime
from itertools import pairwise
from pathlib import Path
from typing import Any

import aiomqtt
from scenario import port_forward
from two_cluster_deployment import DEFAULT_CONFIG, deb64, load, owned_secret

ROOT = Path(__file__).resolve().parents[1]
PREFIX = "uniza/zilina/factory1/line_a/"
TOPICS = tuple(
    PREFIX + p
    for p in (
        "conveyor/belt_01/speed_setpoint",
        "reject_station/reject_counter_01/reject_count",
        "reject_station/rejector_01/last_rejected_bottle",
        "capper/motor_01/speed_setpoint",
        "bottler/temperature_sensor_01/temperature",
    )
)
MAX_AGE = 5.0


def assess(samples: list[dict[str, Any]], duration: float) -> dict[str, Any]:
    errors = []
    streams = {}
    for topic in TOPICS:
        rows = [r for r in samples if r["topic"] == topic]
        if len(rows) < 2 or len({r["source_timestamp"] for r in rows}) < 2:
            errors.append(topic + ": insufficient distinct observations")
        if any(
            not math.isfinite(r["age_s"])
            or not 0 <= r["age_s"] <= MAX_AGE
            or r["quality"] != "good"
            for r in rows
        ):
            errors.append(topic + ": stale, future, invalid or bad-quality observation")
        points = [0.0, *[r["elapsed_s"] for r in rows], duration]
        if any(b - a > MAX_AGE for a, b in pairwise(points)):
            errors.append(topic + ": observation delivery gap")
        streams[topic] = {
            "count": len(rows),
            "max_age_s": max((r["age_s"] for r in rows), default=None),
        }
    return {
        "status": "pass" if not errors else "fail",
        "max_age_s": MAX_AGE,
        "duration_s": duration,
        "streams": streams,
        "errors": errors,
        "samples": samples,
    }


async def capture(port: int, password: str, duration: float = 15) -> dict[str, Any]:
    if not 5 <= duration <= 600:
        raise ValueError("freshness observation duration must be 5-600 seconds")
    samples = []
    async with aiomqtt.Client(
        "127.0.0.1", port=port, username="observer", password=password
    ) as client:
        for topic in TOPICS:
            await client.subscribe(topic, qos=1)
        start = time.monotonic()
        try:
            async with asyncio.timeout(duration):
                async for message in client.messages:
                    payload = json.loads(message.payload)
                    now = datetime.now(UTC)
                    at = datetime.fromisoformat(payload["sosa:resultTime"])
                    samples.append(
                        {
                            "topic": str(message.topic),
                            "source_timestamp": at.isoformat(),
                            "received_at": now.isoformat(),
                            "elapsed_s": time.monotonic() - start,
                            "age_s": (now - at).total_seconds(),
                            "quality": payload.get("eirvah:quality"),
                            "position": payload.get("eirvah:position"),
                        }
                    )
                    if len(samples) >= 20000:
                        result = assess(samples, time.monotonic() - start)
                        result.update(status="fail", errors=["freshness capture capacity exceeded"])
                        return result
        except TimeoutError:
            pass
        except (ValueError, KeyError, TypeError) as exc:
            result = assess(samples, time.monotonic() - start)
            result.update(status="fail", errors=["malformed observation: " + type(exc).__name__])
            return result
    return assess(samples, time.monotonic() - start)


def main() -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deployment", type=Path, required=True)
    parser.add_argument("--duration", type=float, default=180)
    args = parser.parse_args()
    config = load(DEFAULT_CONFIG)
    if json.loads((args.deployment / "deployment.json").read_text())["config"] != config:
        raise ValueError("only the owned two-cluster fixture is permitted")
    cloud = config["cloud"]
    secret = owned_secret(cloud)
    if secret is None:
        raise ValueError("owned fixture credentials unavailable")
    output = (
        ROOT / "results/observation-freshness" / datetime.now(UTC).strftime("%Y-%m-%dT%H-%M-%S-%fZ")
    )
    output.mkdir(parents=True)
    print("[freshness] output=" + str(output), flush=True)
    with port_forward(
        ["kubectl", "--context", cloud["context"], "-n", cloud["namespace"]], "mosquitto", 1883
    ) as port:
        report = asyncio.run(
            capture(port, deb64(secret["data"]["mqtt-observer-password"]), args.duration)
        )
    report["scope"] = "finite local observation freshness; not a capacity or reliability guarantee"
    report["deployment"] = str(args.deployment.resolve())
    (output / "report.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    print(json.dumps({k: v for k, v in report.items() if k != "samples"}, indent=2))
    raise SystemExit(0 if report["status"] == "pass" else 1)


if __name__ == "__main__":
    main()

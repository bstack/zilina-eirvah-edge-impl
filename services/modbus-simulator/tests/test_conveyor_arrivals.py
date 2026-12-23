import json
from datetime import UTC, datetime
from random import Random

import pytest
from modbus_simulator.config import SimulatorSettings
from modbus_simulator.server import RegisterBlock, SimulatorRuntime
from prometheus_client import CollectorRegistry

NOW = datetime(2026, 12, 20, tzinfo=UTC)


def advance(block, durations):
    rng = Random(0)
    for seconds in durations:
        block.tick(rng=rng, elapsed_s=seconds, jam_probability=0)


@pytest.mark.parametrize("speed,expected", [(0, 0), (20, 8), (40, 16), (80, 32)])
def test_tick_speed_controls_arrival_rate(speed, expected):
    block = RegisterBlock(belt_speed_raw=speed)

    advance(block, [10.0])

    assert block.bottle_count == expected


@pytest.mark.parametrize("durations", [[10.0], [0.5] * 20, [0.05] * 200, [0.13, 0.87, 9.0]])
def test_tick_different_intervals_produce_same_count(durations):
    block = RegisterBlock(belt_speed_raw=40)

    advance(block, durations)

    assert block.bottle_count == 16
    assert block.bottle_distance_m == pytest.approx(0)


@pytest.mark.parametrize(
    "running,faulted,speed", [(False, False, 50), (True, True, 50), (True, False, 0)]
)
def test_tick_stationary_conveyor_preserves_fractional_distance(running, faulted, speed):
    block = RegisterBlock(bottle_count=7, bottle_distance_m=0.1)
    block.conveyor.running = running
    block.conveyor.faulted = faulted
    block.conveyor.setpoint = speed

    advance(block, [60.0])

    assert block.bottle_count == 7
    assert block.bottle_distance_m == pytest.approx(0.1)


def test_tick_speed_change_preserves_progress():
    block = RegisterBlock(belt_speed_raw=20)
    advance(block, [0.5])
    block.conveyor.setpoint = 30

    advance(block, [0.5])

    assert block.bottle_count == 1
    assert block.bottle_distance_m == pytest.approx(0)


def test_tick_configured_spacing_changes_arrival_rate():
    block = RegisterBlock()

    block.tick(rng=Random(0), elapsed_s=10, bottle_spacing_m=0.5, jam_probability=0)

    assert block.bottle_count == 10


def test_tick_wrapped_bottles_remain_rejectable_once():
    block = RegisterBlock(bottle_count=65534)
    advance(block, [1.5])

    applied = block.reject.apply(1, 1)
    duplicate = block.reject.apply(1, 1)

    assert block.bottle_count == 2
    assert list(block.reject._present) == [65535, 1, 2]
    assert (applied, duplicate, block.reject.count) == (1, 4, 1)


@pytest.fixture
def runtime_factory(monkeypatch):
    import modbus_simulator.server as server
    from modbus_simulator.metrics import SimulatorMetrics

    monkeypatch.setattr(server, "SimulatorMetrics", lambda: SimulatorMetrics(CollectorRegistry()))
    runtimes = []

    def create(**kwargs):
        runtime = SimulatorRuntime(SimulatorSettings(jam_probability=0, **kwargs))
        runtime._inspection.session = 1
        runtime._open_recovery()
        runtimes.append(runtime)
        return runtime

    yield create

    for runtime in runtimes:
        if runtime._journal is not None:
            runtime._journal.db.close()


def test_advance_multiple_arrivals_keep_every_inspection(runtime_factory, tmp_path):
    runtime = runtime_factory(journal_path=tmp_path / "source.db")

    runtime._advance(10, NOW)

    assert runtime._block.bottle_count == 20
    assert (runtime._inspection.inspected, runtime._inspection.failed) == (5, 1)
    assert runtime._journal.pending() == 5
    events = runtime._journal.db.execute(
        "SELECT payload FROM source_events ORDER BY serial"
    ).fetchall()
    payloads = [json.loads(row[0]) for row in events]
    assert [event["bottle_id"] for event in payloads] == [4, 8, 12, 16, 20]
    assert [event["passed"] for event in payloads] == [True, True, True, True, False]


def test_advance_full_outbox_pauses_without_overflow(runtime_factory, tmp_path):
    runtime = runtime_factory(journal_path=tmp_path / "source.db", outbox_capacity=1)

    runtime._advance(10, NOW)
    runtime._advance(60, NOW)

    assert runtime._block.bottle_count == 4
    assert runtime._inspection.inspected == 1
    assert runtime._journal.pending() == 1
    assert runtime._block.belt_speed_raw == 0


def test_advance_after_receipt_does_not_catch_up_blocked_time(runtime_factory, tmp_path):
    runtime = runtime_factory(journal_path=tmp_path / "source.db", outbox_capacity=1)
    runtime._advance(10, NOW)
    runtime._advance(60, NOW)
    runtime._journal.ack(runtime._journal.head()["inspection_id"])

    runtime._advance(0.5, NOW)

    assert runtime._block.bottle_count == 5
    assert runtime._journal.pending() == 0


def test_recovery_keeps_fractional_distance(runtime_factory, tmp_path):
    path = tmp_path / "source.db"
    first = runtime_factory(journal_path=path)
    first._advance(0.2, NOW)

    restored = runtime_factory(journal_path=path)
    restored._advance(0.3, NOW)

    assert restored._block.bottle_count == 1
    assert restored._block.bottle_distance_m == pytest.approx(0)


@pytest.mark.parametrize("spacing", [0, -0.25, float("nan"), float("inf")])
def test_settings_invalid_spacing_is_rejected(spacing):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        SimulatorSettings(bottle_spacing_m=spacing)

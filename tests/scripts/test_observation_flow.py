"""Observation concurrency, queue visibility and freshness regressions."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from observation_freshness import TOPICS, assess
from prometheus_client import CollectorRegistry
from pydantic import ValidationError


@pytest.mark.asyncio
async def test_pipeline_callbacks_use_one_shared_queue_with_configured_parallelism(monkeypatch):
    from uns_contextualizer_orchestrator import service
    from uns_contextualizer_orchestrator.config import OrchestratorSettings
    from uns_contextualizer_orchestrator.metrics import PipelineMetrics

    registry = CollectorRegistry()
    monkeypatch.setattr(service, "PipelineMetrics", lambda: PipelineMetrics(registry))
    subscribe = AsyncMock(side_effect=[SimpleNamespace(pending_msgs=n) for n in range(4)])
    monkeypatch.setattr(service, "subscribe_queue_group", subscribe)
    runtime = service.OrchestratorRuntime(OrchestratorSettings(pipeline_concurrency=4))
    nc = MagicMock()

    await runtime._subscribe(nc)

    assert subscribe.await_count == 4
    assert all(
        c.kwargs == {"nc": nc, "subject": "uns.ingress.raw", "handler": runtime._handle}
        for c in subscribe.await_args_list
    )
    assert registry.get_sample_value("eirvah_pipeline_pending_messages") == 6
    runtime._subscriptions[0].pending_msgs = 7
    assert registry.get_sample_value("eirvah_pipeline_pending_messages") == 13


@pytest.mark.asyncio
async def test_publisher_pipelines_acknowledged_publishes_in_same_queue_group(monkeypatch):
    from mqtt_uns_publisher import service
    from mqtt_uns_publisher.config import MqttPublisherSettings

    registry = CollectorRegistry()
    counter, gauge = service.make_counter, service.make_gauge
    monkeypatch.setattr(
        service, "make_counter", lambda *a, **k: counter(*a, **k, registry=registry)
    )
    monkeypatch.setattr(service, "make_gauge", lambda *a, **k: gauge(*a, **k, registry=registry))
    subscribe = AsyncMock(side_effect=[SimpleNamespace(pending_msgs=2) for _ in range(4)])
    monkeypatch.setattr(service, "subscribe_queue_group", subscribe)
    worker = service.MqttPublisherWorker(MqttPublisherSettings(publish_concurrency=4))
    nc = MagicMock()

    await worker._subscribe(nc)

    assert subscribe.await_count == 4
    assert all(
        c.kwargs == {"nc": nc, "subject": "uns.work.publish", "handler": worker._handle}
        for c in subscribe.await_args_list
    )
    assert worker._settings.qos == 1
    assert (
        registry.get_sample_value(
            "eirvah_worker_pending_messages", {"worker": "mqtt-uns-publisher"}
        )
        == 8
    )


@pytest.mark.parametrize("count", [0, 65])
def test_observation_callback_parallelism_is_bounded(count):
    from mqtt_uns_publisher.config import MqttPublisherSettings
    from uns_contextualizer_orchestrator.config import OrchestratorSettings

    with pytest.raises(ValidationError):
        MqttPublisherSettings(publish_concurrency=count)
    with pytest.raises(ValidationError):
        OrchestratorSettings(pipeline_concurrency=count)


def observations():
    at = datetime(2026, 1, 1, tzinfo=UTC)
    return [
        {
            "topic": t,
            "source_timestamp": (at + timedelta(seconds=i)).isoformat(),
            "elapsed_s": i + 0.25,
            "age_s": 0.1,
            "quality": "good",
        }
        for i in range(10)
        for t in TOPICS
    ]


def test_freshness_accepts_current_continuously_updating_streams():
    samples = observations()

    report = assess(samples, 10)

    assert report["status"] == "pass"
    assert all(s["count"] == 10 for s in report["streams"].values())


@pytest.mark.parametrize("case", ["stale", "future", "missing", "frozen", "gap", "quality"])
def test_freshness_rejects_stale_missing_or_frozen_streams(case):
    samples = observations()
    if case == "stale":
        samples[-1]["age_s"] = 6
    elif case == "future":
        samples[-1]["age_s"] = -0.1
    elif case == "missing":
        samples = [s for s in samples if s["topic"] != TOPICS[0]]
    elif case == "frozen":
        for s in samples:
            s["source_timestamp"] = "2026-01-01T00:00:00+00:00"
    elif case == "gap":
        samples = [s for s in samples if s["elapsed_s"] < 1 or s["elapsed_s"] > 8]
    else:
        samples[-1]["quality"] = "bad"

    report = assess(samples, 10)

    assert report["status"] == "fail"
    assert report["errors"]


@pytest.mark.asyncio
async def test_opcua_subscription_propagates_connection_failure_for_reconnect(monkeypatch):
    from opcua_data_subscriber import service
    from opcua_data_subscriber.config import SubscriberSettings

    monkeypatch.setattr(service, "make_gauge", lambda *a, **k: MagicMock())
    subscription = SimpleNamespace(subscribe_data_change=AsyncMock())
    client = SimpleNamespace(
        get_namespace_index=AsyncMock(return_value=2),
        nodes=SimpleNamespace(objects=MagicMock()),
        create_subscription=AsyncMock(return_value=subscription),
        check_connection=AsyncMock(side_effect=[None, ConnectionError("server replaced")]),
    )
    context = MagicMock()
    context.__aenter__ = AsyncMock(return_value=client)
    context.__aexit__ = AsyncMock(return_value=False)
    monkeypatch.setattr(service, "Client", lambda **kwargs: context)
    monkeypatch.setattr(service.asyncio, "sleep", AsyncMock())
    runtime = service.SubscriberRuntime(SubscriberSettings())
    config = service.NodeListConfig(
        endpoint="opc.tcp://simulator:4840", namespace_uri="urn:test", nodes=[]
    )

    with pytest.raises(ConnectionError, match="server replaced"):
        await runtime._subscribe_loop(config)

    assert client.check_connection.await_count == 2
    subscription.subscribe_data_change.assert_awaited_once_with([])
    assert runtime.is_ready() is False

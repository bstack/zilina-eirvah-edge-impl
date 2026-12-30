"""Focused authentication/transport and deployment-boundary regression checks."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from actuation_control_orchestrator.broker_link import (
    BrokerLink,
    approved_command,
    authenticate_request,
    persistent,
    verify_request,
)
from configure_actuation_security import build_secret
from control import build_command
from eirvah_contracts.authorization import ApprovedWriteRequest, sign_approval
from eirvah_contracts.envelope import NATSEnvelope
from prometheus_client import CollectorRegistry
from two_cluster_deployment import (
    add_link_account,
    b64,
    certificates,
    deb64,
    gateway,
    load,
    resources,
    set_host,
)

KEY = "local-test-ingress-key-at-least-32-bytes"


async def test_forwarded_request_uses_broker_identity_instead_of_claimed_requester():
    command = build_command("temperature", "set", 24)
    command = command.model_copy(update={"requester": "forged"})

    envelope = authenticate_request(command.model_dump_json().encode(), "experiment-driver", KEY)
    verified = await verify_request(envelope.model_dump_json().encode(), KEY)

    assert verified.requester == "experiment-driver"
    assert verified.correlation_id == command.correlation_id


async def test_forwarded_request_with_three_millisecond_clock_offset_is_verified(monkeypatch):
    from eirvah_contracts import authorization

    receiver_now = datetime.now(UTC)
    issuer_now = receiver_now + timedelta(milliseconds=3)
    command = build_command("temperature", "set", 24)
    monkeypatch.setattr(authorization, "current_time", lambda: issuer_now)
    envelope = authenticate_request(command.model_dump_json().encode(), "experiment-driver", KEY)
    clock = SimpleNamespace(now=receiver_now)
    monkeypatch.setattr(authorization, "current_time", lambda: clock.now)

    async def catch_up(seconds):
        clock.now += timedelta(seconds=seconds)

    sleep = AsyncMock(side_effect=catch_up)
    monkeypatch.setattr(authorization.asyncio, "sleep", sleep)

    verified = await verify_request(envelope.model_dump_json().encode(), KEY)

    assert verified == command
    sleep.assert_awaited_once_with(0.003)


@pytest.mark.parametrize("identity", [None, "broker-link", "unknown"])
def test_untrusted_edge_publishers_cannot_acquire_ingress_evidence(identity):
    command = build_command("temperature", "set", 24)

    with pytest.raises(ValueError, match="untrusted"):
        authenticate_request(command.model_dump_json().encode(), identity, KEY)


async def test_tampering_with_forwarded_payload_is_detected():
    command = build_command("temperature", "set", 24)
    envelope = authenticate_request(command.model_dump_json().encode(), "experiment-driver", KEY)
    changed = json.loads(envelope.model_dump_json())
    changed["payload"]["command"]["requested_value"] = 27

    with pytest.raises(ValueError, match="mismatch"):
        await verify_request(json.dumps(changed).encode(), KEY)


async def test_expired_request_retains_its_identity_for_explicit_validator_refusal():
    command = build_command("temperature", "set", 24).model_copy(
        update={"deadline": datetime.now(UTC) - timedelta(seconds=1)}
    )

    envelope = authenticate_request(command.model_dump_json().encode(), "experiment-driver", KEY)
    verified = await verify_request(envelope.model_dump_json().encode(), KEY)

    assert verified.deadline == command.deadline
    assert verified.correlation_id == command.correlation_id


def test_approved_transport_preserves_existing_ticket_and_rejects_mismatched_identity():
    command = build_command("temperature", "set", 24)
    approved = ApprovedWriteRequest(command=command, approval=sign_approval(command, KEY, "writer"))
    envelope = NATSEnvelope(
        correlation_id=command.correlation_id, payload=approved.model_dump(mode="json")
    )
    changed = envelope.model_copy(
        update={"correlation_id": build_command("temperature", "set", 25).correlation_id}
    )

    with pytest.raises(ValueError, match="identity"):
        approved_command(changed.model_dump_json().encode())

    assert approved_command(envelope.model_dump_json().encode()) == command


@pytest.mark.asyncio
async def test_cloud_write_correlates_reply_and_preserves_wire_payload():
    command = build_command("temperature", "set", 24)
    approved = ApprovedWriteRequest(command=command, approval=sign_approval(command, KEY, "writer"))
    data = (
        NATSEnvelope(
            correlation_id=command.correlation_id, payload=approved.model_dump(mode="json")
        )
        .model_dump_json()
        .encode()
    )
    result = (
        NATSEnvelope(correlation_id=command.correlation_id, payload={"outcome": "completed"})
        .model_dump_json()
        .encode()
    )
    msg = SimpleNamespace(data=data, respond=AsyncMock())
    link = BrokerLink("cloud", KEY, registry=CollectorRegistry())

    async def publish(message, **kwargs):
        link.pending[message.correlation_id].set_result(result)

    exchange = SimpleNamespace(publish=AsyncMock(side_effect=publish))

    await link.cloud_write(msg, exchange)

    assert exchange.publish.call_args.args[0].body == data
    msg.respond.assert_awaited_once_with(result)
    assert link.pending == {}


@pytest.mark.asyncio
async def test_mismatched_writer_reply_is_not_reported_as_completion():
    command = build_command("temperature", "set", 24)
    approved = ApprovedWriteRequest(command=command, approval=sign_approval(command, KEY, "writer"))
    msg = SimpleNamespace(
        data=NATSEnvelope(
            correlation_id=command.correlation_id, payload=approved.model_dump(mode="json")
        )
        .model_dump_json()
        .encode(),
        respond=AsyncMock(),
    )
    link = BrokerLink("cloud", KEY, registry=CollectorRegistry())
    bad = (
        NATSEnvelope(
            correlation_id=build_command("temperature", "set", 25).correlation_id, payload={}
        )
        .model_dump_json()
        .encode()
    )

    async def publish(message, **kwargs):
        link.pending[message.correlation_id].set_result(bad)

    await link.cloud_write(msg, SimpleNamespace(publish=AsyncMock(side_effect=publish)))

    msg.respond.assert_not_awaited()
    assert link.pending == {}


def test_local_fixture_guard_rejects_other_contexts(tmp_path):
    config = json.loads(
        Path("config/deployments/local-two-cluster.json").read_text(encoding="utf-8-sig")
    )
    config["edge"]["context"] = "university"
    path = tmp_path / "config.json"
    path.write_text(json.dumps(config))

    with pytest.raises(ValueError, match="dedicated local"):
        load(path)


def test_mqtt_exports_cannot_include_other_namespaces(tmp_path):
    config = json.loads(
        Path("config/deployments/local-two-cluster.json").read_text(encoding="utf-8-sig")
    )
    config["mqtt_topics"] = ["#"]
    path = tmp_path / "config.json"
    path.write_text(json.dumps(config))

    with pytest.raises(ValueError, match="export filters"):
        load(path)


def test_generated_link_credentials_have_no_development_admin():
    secret = build_secret("test")

    add_link_account(secret)
    definitions = json.loads(deb64(secret["data"]["definitions.json"]))

    assert not any(u["name"] == "eirvah" for u in definitions["users"])
    assert next(u for u in definitions["users"] if u["name"] == "broker-link")["tags"] == ""
    permissions = next(p for p in definitions["permissions"] if p["user"] == "broker-link")
    assert permissions["write"] != ".*"


def test_remote_url_change_preserves_account_and_enables_tls():
    original = b64("amqp://broker-link:password@rabbitmq:5672/")

    changed = deb64(set_host(original, "172.18.0.4", 30671, "amqps"))

    assert changed == "amqps://broker-link:password@172.18.0.4:30671/"


def test_tls_certificate_covers_remote_node_and_retains_no_ca_key():
    from cryptography import x509

    data = certificates("172.18.0.4")

    cert = x509.load_pem_x509_certificate(deb64(data["server.crt"]).encode())
    names = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value

    assert str(names.get_values_for_type(x509.IPAddress)[0]) == "172.18.0.4"
    assert set(data) == {"ca.crt", "server.crt", "server.key"}


def test_gateways_use_local_nats_and_only_edge_has_remote_broker_url():
    edge = gateway("edge", "test:image")
    cloud = gateway("cloud", "test:image")

    edge_env = {v["name"]: v for v in edge["spec"]["template"]["spec"]["containers"][0]["env"]}
    cloud_env = {v["name"]: v for v in cloud["spec"]["template"]["spec"]["containers"][0]["env"]}

    assert (
        edge_env["BROKER_LINK_NATS"]["value"]
        == cloud_env["BROKER_LINK_NATS"]["value"]
        == "nats://nats:4222"
    )
    assert "BROKER_LINK_REMOTE_URL" in edge_env
    assert "BROKER_LINK_REMOTE_URL" not in cloud_env


def test_persistent_transport_has_authenticated_publisher_and_distinct_attempt_id():
    message = persistent(b"body", correlation_id="transport-attempt")

    assert message.body == b"body"
    assert message.user_id == "broker-link"
    assert message.correlation_id == "transport-attempt"
    assert message.delivery_mode.value == 2


def test_rendered_cloud_exposes_only_tls_and_does_not_mount_approval_keys():
    config = load(Path("config/deployments/local-two-cluster.json"))

    docs = resources(config, "cloud", "172.18.0.4", "test:image")

    external = [d for d in docs if d["kind"] == "Service" and d["spec"].get("type") == "NodePort"]
    assert {p["port"] for d in external for p in d["spec"]["ports"]} == {5671, 8883}
    rabbit = next(
        d for d in docs if d["kind"] == "Deployment" and d["metadata"]["name"] == "rabbitmq"
    )
    secret = next(
        v["secret"]
        for v in rabbit["spec"]["template"]["spec"]["volumes"]
        if v["name"] == "security"
    )
    assert {v["key"] for v in secret["items"]} == {
        "definitions.json",
        "ca.crt",
        "server.crt",
        "server.key",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("reply", ["reply-subject", ""])
async def test_coordinator_receipts_follow_pipeline_completion(monkeypatch, reply):
    from actuation_control_orchestrator import service
    from actuation_control_orchestrator.config import ActuationOrchestratorSettings

    monkeypatch.setattr(service, "ActuationMetrics", lambda: object())
    runtime = service.ActuationOrchestratorRuntime(ActuationOrchestratorSettings())
    runtime._cfg = object()
    runtime._bus = SimpleNamespace(nc=object())
    runtime._amqp_exchange = object()
    command = build_command("temperature", "set", 24)
    envelope = authenticate_request(command.model_dump_json().encode(), "experiment-driver", KEY)
    events = []

    async def pipeline(**kwargs):
        events.append("pipeline completed")

    async def receipt(data):
        events.append("receipt")

    monkeypatch.setattr(service, "run_actuation_pipeline", pipeline)
    msg = SimpleNamespace(
        data=envelope.model_dump_json().encode(),
        reply=reply,
        respond=AsyncMock(side_effect=receipt),
    )

    await runtime._handle(msg)

    assert events == (["pipeline completed", "receipt"] if reply else ["pipeline completed"])
    if reply:
        assert json.loads(msg.respond.call_args.args[0])["correlation_id"] == command.correlation_id


def test_two_cluster_mapping_preserves_pinned_structure_and_records_shared_hardware():
    from conformance import check_structure
    from two_cluster_deployment import architecture

    config = load(Path("config/deployments/local-two-cluster.json"))
    reference = json.loads(Path("config/architecture/conformance-reference.json").read_text())

    manifest = architecture(config)
    results = check_structure(manifest, reference)

    selected = [r for r in results if r["scope"] == "declared_manifest_only"]
    assert selected and all(r["status"] == "pass" for r in selected)
    assert manifest["placement"]["physical_host_separation"] == "not_exercised"
    assert len(manifest["placement"]["host_set"]) == 2
    assert (
        manifest["profile"]
        == json.loads(Path("config/architecture/local-control.json").read_text())["profile"]
    )


def test_native_password_input_is_not_changed_by_windows_newline_translation(monkeypatch):
    import two_cluster_deployment as deployment

    calls = []

    def run(args, payload=None, timeout=120):
        calls.append(payload)
        return "bridge:hashed-password\n"

    monkeypatch.setattr(deployment, "run", run)

    result = deployment.mqtt_password("bridge", "a-test-password")

    assert calls == ["a-test-password"]
    assert result == "bridge:hashed-password"


def test_local_fixture_has_two_pipeline_consumers_for_combined_sensor_streams():
    config = load(Path("config/deployments/local-two-cluster.json"))

    docs = resources(config, "edge", "172.18.0.4", "test:image")

    pipeline = next(
        d
        for d in docs
        if d["kind"] == "Deployment" and d["metadata"]["name"] == "uns-contextualizer-orchestrator"
    )
    assert pipeline["spec"]["replicas"] == 2
    contextualizer = next(
        d
        for d in docs
        if d["kind"] == "Deployment" and d["metadata"]["name"] == "uns-auto-contextualizer"
    )
    assert contextualizer["spec"]["replicas"] == 2
    nats = next(d for d in docs if d["kind"] == "Deployment" and d["metadata"]["name"] == "nats")
    server = next(c for c in nats["spec"]["template"]["spec"]["containers"] if c["name"] == "nats")
    assert server["resources"]["limits"]["cpu"] == "1000m"
    assert nats["spec"]["strategy"]["type"] == "Recreate"


@pytest.mark.asyncio
@pytest.mark.parametrize("settled", [True, False])
async def test_warmer_retains_samples_on_success_and_timeout(monkeypatch, settled):
    from unittest.mock import MagicMock

    import two_cluster_rehearsal as rehearsal

    setpoint = SimpleNamespace(read_value=AsyncMock(return_value=26.0 if settled else 25.0))
    temperature = SimpleNamespace(read_value=AsyncMock(return_value=26.1 if settled else 25.0))
    client = SimpleNamespace(
        get_namespace_index=AsyncMock(return_value=2),
        nodes=SimpleNamespace(
            objects=SimpleNamespace(get_child=AsyncMock(side_effect=[setpoint, temperature]))
        ),
    )
    context = MagicMock()
    context.__aenter__ = AsyncMock(return_value=client)
    context.__aexit__ = AsyncMock(return_value=False)
    monkeypatch.setattr(rehearsal, "Client", lambda url: context)
    monkeypatch.setattr(rehearsal.asyncio, "sleep", AsyncMock())
    ticks = iter([0, 0, 1, 2] if settled else [0, 0, 61])
    monkeypatch.setattr(rehearsal, "time", SimpleNamespace(monotonic=lambda: next(ticks)))
    samples = []

    if settled:
        result = await rehearsal.warmer(4840, 26.0, samples=samples)
    else:
        with pytest.raises(RuntimeError, match="did not settle"):
            await rehearsal.warmer(4840, 26.0, samples=samples)

    assert len(samples) == (3 if settled else 1)
    assert samples[-1]["temperature"] == (26.1 if settled else 25.0)
    assert samples[-1]["setpoint"] == (26.0 if settled else 25.0)
    if settled:
        assert result is samples


@pytest.mark.asyncio
async def test_consumer_shutdown_cancels_active_delivery_and_subscription():
    ready = asyncio.Event()
    started = asyncio.Event()
    registered = {}

    async def subscribe(callback):
        registered["callback"] = callback
        ready.set()
        return "owned-consumer"

    async def handle(message):
        started.set()
        await asyncio.Future()

    async def deliver_when_ready():
        await ready.wait()
        await registered["callback"](object())

    queue = SimpleNamespace(consume=subscribe, cancel=AsyncMock())
    link = BrokerLink("edge", KEY, registry=CollectorRegistry())
    consumer = asyncio.create_task(link.consume(queue, handle))
    delivery = asyncio.create_task(deliver_when_ready())
    try:
        await asyncio.wait_for(started.wait(), 1)

        consumer.cancel()
        await asyncio.wait_for(asyncio.gather(consumer, return_exceptions=True), 2)

        queue.cancel.assert_awaited_once_with("owned-consumer")
        assert delivery.cancelled()
    finally:
        consumer.cancel()
        delivery.cancel()
        await asyncio.gather(consumer, delivery, return_exceptions=True)


@pytest.mark.asyncio
async def test_gateway_bounds_broker_connection_attempts(monkeypatch):
    from actuation_control_orchestrator import broker_link

    bus = SimpleNamespace(connect=AsyncMock(), close=AsyncMock())
    connect = AsyncMock(side_effect=TimeoutError("broker unreachable"))
    monkeypatch.setattr(broker_link, "BusClient", lambda *a, **k: bus)
    monkeypatch.setattr(broker_link.aio_pika, "connect_robust", connect)
    monkeypatch.setenv("BROKER_LINK_LOCAL_URL", "amqp://not-used")
    link = BrokerLink("cloud", KEY, registry=CollectorRegistry())

    with pytest.raises(TimeoutError):
        await link.run()

    assert connect.await_args.kwargs["timeout"] == 5
    bus.close.assert_awaited_once()
    assert link.ready is False

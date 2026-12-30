"""Bounded RabbitMQ transport between independent edge/cloud NATS environments.

This is one reference deployment, not a mandatory framework transport. Request
origin is authenticated at the edge broker and signed before forwarding. Only
the cloud validator issues approvals. The unchanged edge writer verifies them.
"""

from __future__ import annotations

import asyncio
import json
import os
import ssl
from contextlib import AsyncExitStack
from typing import Any
from uuid import uuid4

import aio_pika
import structlog
import uvicorn
from eirvah_bus.client import BusClient
from eirvah_contracts.actuation import ActuationRequest
from eirvah_contracts.authorization import (
    ApprovedWriteRequest,
    AuthenticatedRequest,
    require_key,
    sign_ingress,
    verify_evidence_when_current,
)
from eirvah_contracts.envelope import EnvelopeError, NATSEnvelope, response_correlation_id
from eirvah_observability.execution import record_command
from eirvah_observability.health import HealthApp
from eirvah_observability.logging import configure_logging
from eirvah_observability.metrics import make_counter
from nats.aio.msg import Msg
from prometheus_client import CollectorRegistry

REQUESTS = "eirvah.link.requests"
WRITES = "eirvah.link.writes"
REPLIES = "eirvah.link.replies"
RESULTS = "eirvah.link.results"
WRITE_SUBJECT = "act.work.write_signal"
QUEUE_ARGUMENTS: dict[str, Any] = {
    "x-max-length": 256,
    "x-overflow": "reject-publish",
    "x-message-ttl": 60000,
}
_log = structlog.get_logger("broker-link")


def authenticate_request(body: bytes, user_id: str | None, key: str) -> NATSEnvelope:
    """Use the broker-validated identity, never an untrusted payload requester."""
    if user_id not in {"decision-agent-stub", "experiment-driver"}:
        raise ValueError("untrusted broker publisher")
    command = ActuationRequest.model_validate_json(body).model_copy(update={"requester": user_id})
    authenticated = AuthenticatedRequest(
        command=command, identity=sign_ingress(command, key, allow_expired=True)
    )
    return NATSEnvelope(
        correlation_id=command.correlation_id, payload=authenticated.model_dump(mode="json")
    )


async def verify_request(body: bytes, key: str) -> ActuationRequest:
    envelope = NATSEnvelope.model_validate_json(body)
    authenticated = AuthenticatedRequest.model_validate(envelope.payload)
    if envelope.correlation_id != authenticated.command.correlation_id:
        raise ValueError("forwarded identity mismatch")
    # Expired requests still reach the validator for an explicit refusal outcome.
    await verify_evidence_when_current(
        authenticated.command, authenticated.identity, key, "ingress", "", allow_expired=True
    )
    return authenticated.command


def approved_command(body: bytes) -> ActuationRequest:
    envelope = NATSEnvelope.model_validate_json(body)
    request = ApprovedWriteRequest.model_validate(envelope.payload)
    if envelope.correlation_id != request.command.correlation_id:
        raise ValueError("write identity mismatch")
    return request.command


def persistent(body: bytes, *, correlation_id: str | None = None) -> aio_pika.Message:
    return aio_pika.Message(
        body,
        user_id="broker-link",
        correlation_id=correlation_id,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )


class BrokerLink:
    def __init__(
        self, mode: str, ingress_key: str, *, registry: CollectorRegistry | None = None
    ) -> None:
        if mode not in {"edge", "cloud"}:
            raise ValueError("broker link mode must be edge or cloud")
        require_key(ingress_key)
        self.mode = mode
        self.key = ingress_key
        self.ready = False
        self.pending: dict[str, asyncio.Future[bytes]] = {}
        self.handled = make_counter(
            "broker_link_messages_total",
            "Cross-cluster broker handoffs",
            labelnames=["flow", "outcome"],
            registry=registry,
        )

    async def cloud_write(self, msg: Msg, exchange: Any) -> None:
        """Translate local NATS request/reply into correlated RabbitMQ messages."""
        try:
            approved_command(msg.data)
        except (ValueError, TypeError) as exc:
            self.handled.labels(flow="write", outcome="refused").inc()
            await msg.respond(
                NATSEnvelope(
                    correlation_id=response_correlation_id(msg.data),
                    status="error",
                    error=EnvelopeError(
                        kind=type(exc).__name__, message="invalid approved-write contract"
                    ),
                )
                .model_dump_json()
                .encode()
            )
            return
        if len(self.pending) >= 64:
            self.handled.labels(flow="write", outcome="capacity").inc()
            return  # The coordinator reports missing evidence as unknown.
        attempt = uuid4().hex
        future: asyncio.Future[bytes] = asyncio.get_running_loop().create_future()
        self.pending[attempt] = future
        try:
            await exchange.publish(persistent(msg.data, correlation_id=attempt), routing_key=WRITES)
            result = await asyncio.wait_for(future, timeout=4.5)
            original = NATSEnvelope.model_validate_json(msg.data)
            if NATSEnvelope.model_validate_json(result).correlation_id != original.correlation_id:
                raise ValueError("writer reply identity mismatch")
            await msg.respond(result)
            self.handled.labels(flow="write", outcome="reply").inc()
        except (TimeoutError, ValueError, aio_pika.exceptions.AMQPException):
            self.handled.labels(flow="write", outcome="unknown").inc()
        finally:
            self.pending.pop(attempt, None)

    async def reply(self, message: Any) -> None:
        async with message.process():
            future = self.pending.get(message.correlation_id)
            if future is not None and not future.done():
                future.set_result(message.body)
            else:
                self.handled.labels(flow="write", outcome="late_reply").inc()

    async def ingress(self, message: Any, bus: BusClient) -> None:
        try:
            if message.user_id != "broker-link":
                raise ValueError("untrusted forwarding account")
            command = await verify_request(message.body, self.key)
        except (ValueError, TypeError) as exc:
            await message.reject(requeue=False)
            self.handled.labels(flow="request", outcome="refused").inc()
            _log.warning(
                "broker_request_refused",
                mode=self.mode,
                correlation_id=response_correlation_id(message.body),
                error_type=type(exc).__name__,
            )
            return
        async with message.process(requeue=True):
            record_command(
                "broker-link-cloud",
                "request_received",
                command,
                identity_source="verified_edge_ingress",
            )
            receipt = await bus.nc.request("act.ingress.requested", message.body, timeout=12)
            if json.loads(receipt.data).get("correlation_id") != command.correlation_id:
                raise ValueError("coordinator handoff receipt mismatch")
            self.handled.labels(flow="request", outcome="completed_handoff").inc()

    async def edge_request(self, message: Any, remote: Any) -> None:
        try:
            envelope = authenticate_request(message.body, message.user_id, self.key)
        except (ValueError, TypeError) as exc:
            await message.reject(requeue=False)
            self.handled.labels(flow="request", outcome="refused").inc()
            _log.warning(
                "broker_request_refused",
                mode=self.mode,
                correlation_id=response_correlation_id(message.body),
                error_type=type(exc).__name__,
            )
            return
        async with message.process(requeue=True):
            await remote.publish(
                aio_pika.Message(
                    envelope.model_dump_json().encode(),
                    user_id="broker-link",
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=REQUESTS,
            )
            self.handled.labels(flow="request", outcome="forwarded").inc()

    async def edge_write(self, message: Any, bus: BusClient, remote: Any) -> None:
        try:
            if message.user_id != "broker-link" or not message.correlation_id:
                raise ValueError("untrusted write transport")
            command = approved_command(message.body)
        except (ValueError, TypeError):
            await message.reject(requeue=False)
            self.handled.labels(flow="write", outcome="refused").inc()
            return
        async with message.process(requeue=True):
            record_command("broker-link-edge", "approved_write_received", command)
            # Native writer alone verifies approval, expiry, policy and ledger.
            result = await bus.nc.request(WRITE_SUBJECT, message.body, timeout=5)
            if (
                NATSEnvelope.model_validate_json(result.data).correlation_id
                != command.correlation_id
            ):
                raise ValueError("native reply identity mismatch")
            await remote.publish(
                persistent(result.data, correlation_id=message.correlation_id), routing_key=REPLIES
            )
            self.handled.labels(flow="write", outcome="returned").inc()

    async def result(self, message: Any, local: Any) -> None:
        async with message.process(requeue=True):
            await local.publish(persistent(message.body), routing_key="actuation.result")
            self.handled.labels(flow="outcome", outcome="forwarded").inc()

    async def consume(self, queue: Any, callback: Any) -> None:
        """Keep a robust callback registered across broker channel restoration."""
        serial = asyncio.Lock()
        active: set[asyncio.Task[Any]] = set()
        closing = False

        async def deliver(message: Any) -> None:
            if closing:
                return  # Closing the connection requeues unacknowledged deliveries.
            task = asyncio.current_task()
            assert task is not None
            active.add(task)
            try:
                async with serial:
                    try:
                        await callback(message)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        # No URLs, message bodies, keys or exception messages in logs.
                        self.handled.labels(flow="transport", outcome="retry").inc()
                        _log.warning("broker_link_retry", error_type=type(exc).__name__)
                        await asyncio.sleep(1)
            finally:
                active.discard(task)

        # RobustQueue restores this subscription itself. An iterator's close
        # callback can cancel its subscription while the channel is restoring.
        tag = await queue.consume(deliver)
        try:
            await asyncio.Future()
        finally:
            closing = True
            try:
                await asyncio.wait_for(queue.cancel(tag), timeout=5)
            except (TimeoutError, aio_pika.exceptions.AMQPException):
                pass  # The enclosing connection is also closed on shutdown.
            finally:
                pending = list(active)
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)

    async def run(self) -> None:
        bus = BusClient(
            [os.getenv("BROKER_LINK_NATS", "nats://nats:4222")], name="broker-link-" + self.mode
        )
        await bus.connect()
        try:
            async with AsyncExitStack() as stack:
                local = await aio_pika.connect_robust(
                    os.environ["BROKER_LINK_LOCAL_URL"], timeout=5
                )
                await stack.enter_async_context(local)
                local_channel = await local.channel(publisher_confirms=True)
                await local_channel.set_qos(prefetch_count=1)
                if self.mode == "edge":
                    tls = ssl.create_default_context(cafile=os.environ["BROKER_LINK_CA"])
                    remote = await aio_pika.connect_robust(
                        os.environ["BROKER_LINK_REMOTE_URL"], ssl_context=tls, timeout=5
                    )
                    await stack.enter_async_context(remote)
                    channel = await remote.channel(publisher_confirms=True)
                else:
                    channel = local_channel
                await channel.set_qos(prefetch_count=1)
                queues = {
                    name: await channel.declare_queue(name, durable=True, arguments=QUEUE_ARGUMENTS)
                    for name in (REQUESTS, WRITES, REPLIES, RESULTS)
                }
                transport = await channel.declare_exchange(
                    "eirvah.link.transport", aio_pika.ExchangeType.DIRECT, durable=True
                )
                for name, queue in queues.items():
                    await queue.bind(transport, routing_key=name)
                results = await channel.get_exchange("eirvah.actuation.results")
                await queues[RESULTS].bind(results, routing_key="actuation.result")
                if self.mode == "cloud":
                    # Preserve the Rabbit-validated user ID on approved write transport.
                    async def write_publish(msg: Msg) -> None:
                        await self.cloud_write(msg, transport)

                    await bus.nc.subscribe(
                        WRITE_SUBJECT, queue="broker-link-cloud", cb=write_publish
                    )
                    tasks = [
                        self.consume(queues[REQUESTS], lambda m: self.ingress(m, bus)),
                        self.consume(queues[REPLIES], self.reply),
                    ]
                else:
                    requests = await local_channel.declare_queue(
                        "eirvah.actuation.requests", durable=True
                    )
                    local_results = await local_channel.get_exchange("eirvah.actuation.results")
                    tasks = [
                        self.consume(requests, lambda m: self.edge_request(m, transport)),
                        self.consume(
                            queues[WRITES],
                            lambda m: self.edge_write(m, bus, transport),
                        ),
                        self.consume(queues[RESULTS], lambda m: self.result(m, local_results)),
                    ]
                self.ready = True
                _log.info("broker_link_ready", mode=self.mode)
                try:
                    await asyncio.gather(*tasks)
                finally:
                    self.ready = False
        finally:
            await bus.close()


async def main() -> None:
    configure_logging(level="INFO")
    link = BrokerLink(os.environ["BROKER_LINK_MODE"], os.environ["BROKER_LINK_INGRESS_KEY"])
    health = HealthApp(is_ready=lambda: link.ready)
    server = uvicorn.Server(
        uvicorn.Config(health.asgi, host="0.0.0.0", port=8080, log_level="warning")
    )
    await asyncio.gather(link.run(), server.serve())


if __name__ == "__main__":
    asyncio.run(main())

"""Campaign worker: production E1 handlers and native-derived E2 meanings over NATS."""

from __future__ import annotations

import asyncio
from pathlib import Path

import e1_processing as processing
from azure_capture_semantics import Meanings
from eirvah_contracts.envelope import NATSEnvelope

_original_compute = processing.compute
_original_initialize = processing.initialize
_meanings = None


def initialize(ontology, policy):
    global _meanings
    _original_initialize(ontology, policy)
    _meanings = Meanings(Path("/etc/e1"))


def compute(kind, body):
    envelope = NATSEnvelope.model_validate_json(body)
    if kind == "data" and "azure_e2" in envelope.payload:
        result = _meanings.evaluate(envelope.payload["azure_e2"], envelope.correlation_id)
        return (
            NATSEnvelope(correlation_id=envelope.correlation_id, payload=result)
            .model_dump_json()
            .encode()
        )
    return _original_compute(kind, body)


if __name__ == "__main__":
    # Spawned pool tasks import this module's top-level compute/initializer functions.
    processing.compute = compute
    processing.initialize = initialize
    asyncio.run(processing.main())

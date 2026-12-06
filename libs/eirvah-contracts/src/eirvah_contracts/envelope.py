"""NATS envelope shared by every internal edge message (spec §4.4)."""

from __future__ import annotations

import json
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, field_validator

from eirvah_contracts.ulid import generate_correlation_id, is_valid_correlation_id

Status = Literal["ok", "error"]


class EnvelopeError(BaseModel):
    """Structured error payload accompanying ``status="error"`` envelopes."""

    model_config = ConfigDict(extra="forbid")

    kind: str
    message: str


class NATSEnvelope(BaseModel):
    """The wrapper around every internal NATS message.

    ``payload`` is intentionally loosely typed (``dict[str, Any]``) here so the
    envelope can carry any of the schema-versioned domain payloads defined
    elsewhere in this package. The domain layer is responsible for narrowing.
    """

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["1.0"] = "1.0"

    correlation_id: str
    status: Status = "ok"
    payload: dict[str, Any] | None = None
    context: dict[str, Any] | None = None
    error: EnvelopeError | None = None

    @field_validator("correlation_id")
    @classmethod
    def _validate_correlation_id(cls, value: str) -> str:
        if not is_valid_correlation_id(value):
            raise ValueError(f"invalid correlation_id: {value!r}")
        return value


def response_correlation_id(data: bytes) -> str:
    """Preserve a valid request ID even when its outer contract is unsupported.

    This extracts routing metadata only; it does not validate or admit a request.
    An unidentifiable request gets a fresh response ID rather than an invalid
    UNKNOWN value that would prevent the error envelope itself being sent.
    """
    try:
        value = json.loads(data).get("correlation_id")
        if isinstance(value, str) and is_valid_correlation_id(value):
            return value
    except (ValueError, TypeError, AttributeError):
        pass
    return generate_correlation_id()

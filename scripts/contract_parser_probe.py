"""Pure contract parser probe, executed with stdin in a deployed container.

No application service, execution logger, command bus or ledger is imported.
"""

from __future__ import annotations

import copy
import hashlib
import importlib
import json
from pathlib import Path
from typing import Any

from eirvah_contracts.actuation import (
    ActuationApproveResult,
    ActuationPendingResult,
    ActuationRejectResult,
    ActuationRequest,
    ActuationUnknownResult,
    SignedEvidence,
    ValidationResult,
    WriteResult,
)
from eirvah_contracts.authorization import ApprovedWriteRequest, AuthenticatedRequest
from eirvah_contracts.envelope import NATSEnvelope
from eirvah_contracts.inspection import BottleInspection, InspectionReceipt
from eirvah_contracts.observation import load_bindings, validate_observation
from eirvah_contracts.pipeline import ContextualizeResult, PublishRequest
from eirvah_contracts.signals import NormalizedSignalEnvelope, RawSignalEnvelope

MODELS: dict[str, Any] = {
    "raw": RawSignalEnvelope,
    "normalized": NormalizedSignalEnvelope,
    "contextualized": ContextualizeResult,
    "publish": PublishRequest,
    "envelope": NATSEnvelope,
    "command": ActuationRequest,
    "authenticated": AuthenticatedRequest,
    "approved": ApprovedWriteRequest,
    "validation": ValidationResult,
    "write_result": WriteResult,
    "inspection": BottleInspection,
    "receipt": InspectionReceipt,
    "evidence": SignedEvidence,
    "outcome_approve": ActuationApproveResult,
    "outcome_reject": ActuationRejectResult,
    "outcome_pending": ActuationPendingResult,
    "outcome_unknown": ActuationUnknownResult,
}


def probe(plan: dict[str, Any]) -> dict[str, Any]:
    cases = []
    for name, model in MODELS.items():
        for mode in ("supported", "unsupported", "legacy_missing"):
            packet = copy.deepcopy(plan["models"][name])
            if mode == "legacy_missing":
                packet.pop("schema_version", None)
            else:
                packet["schema_version"] = "2.0" if mode == "unsupported" else "1.0"
            try:
                parsed = model.model_validate(packet)
                result = {"accepted": True, "output_version": parsed.schema_version}
            except ValueError as exc:
                result = {"accepted": False, "error_type": type(exc).__name__}
            cases.append({"model": name, "mode": mode, "input": packet, **result})
    sources = {}
    for module_name in {m.__module__ for m in MODELS.values()} | {
        "eirvah_contracts.observation",
        "eirvah_contracts.sosa",
        "eirvah_contracts.uns",
        "eirvah_contracts.ulid",
    }:
        module = importlib.import_module(module_name)
        path = Path(str(module.__file__))
        sources[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    result = {
        "mode": "installed_production_parser_component_probe",
        "cases": cases,
        "source_hashes": sources,
    }
    if plan.get("public"):
        path = Path("/etc/decision-agent-stub/eirvah-line-a.jsonld")
        bindings = load_bindings(path)
        public_cases = []
        for row in plan["public_cases"]:
            try:
                validate_observation(row["topic"], row["input"], bindings)
                accepted = True
            except (ValueError, KeyError, TypeError):
                accepted = False
            public_cases.append(
                {
                    "mode": row["mode"],
                    "accepted": accepted,
                    "topic": row["topic"],
                    "input": row["input"],
                }
            )
        observations = []
        for row in plan.get("observations", []):
            try:
                validate_observation(row["topic"], row["packet"], bindings)
                accepted = True
            except (ValueError, KeyError, TypeError):
                accepted = False
            observations.append({**row, "accepted": accepted})
        result.update(
            observations=observations,
            public_cases=public_cases,
            bindings=bindings,
            ontology_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        )
    return result


if __name__ == "__main__":
    import sys

    print(json.dumps(probe(json.load(sys.stdin)), allow_nan=False))

"""Equivalent E2 native meanings using production conversion and consumer rules."""

from __future__ import annotations

import copy
import hashlib
import json
from datetime import datetime
from pathlib import Path

import yaml
from data_converter.service import handle_convert_request, load_rules
from decision_agent_stub.service import ProductionModeRule
from eirvah_contracts.envelope import NATSEnvelope
from eirvah_contracts.observation import load_bindings, validate_observation
from eirvah_contracts.pipeline import ContextualizeResult
from eirvah_contracts.signals import NormalizedSignalEnvelope
from interoperability import local_meaning, native_raw, settings
from mqtt_uns_publisher.service import build_sosa_observation
from uns_auto_contextualizer.service import handle_contextualize_request, load_ontology
from uns_contextualizer_orchestrator.models import PipelineContext

ROOT = Path(__file__).resolve().parents[1]


def encoded_hash(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def assets(variant, stage):
    if variant not in {"canonical", "source_specific"} or stage not in {"before", "after"}:
        raise ValueError("Invalid E2 variant/stage")
    profile = json.loads((ROOT / "config/experiments/e2-golden.json").read_text())
    rules = yaml.safe_load(
        (ROOT / "deploy/k3s/base/data-converter/conversion-rules.yaml").read_text()
    )
    ontology = json.loads((ROOT / "config/eirvah-line-a.jsonld").read_text())
    baseline = {}
    for protocol in profile["protocols"]:
        for binding in profile["source_bindings"][protocol].values():
            baseline[binding["node"] + ":" + protocol] = copy.deepcopy(binding)
        if stage == "after":
            binding = profile["source_bindings"][protocol]["speed"]
            old = binding["node"]
            alias = "E2Gateway2." + protocol + ".ConveyorSpeed"
            binding["node"] = alias
            existing = next(r for r in rules["rules"] if r["node_id"] == old)
            rules["rules"].append({**copy.deepcopy(existing), "node_id": alias})
            node = next(
                n
                for n in ontology["@graph"]
                if n.get("eirvah:nodeId") == old or old in n.get("eirvah:nodeId", [])
            )
            previous = node["eirvah:nodeId"]
            node["eirvah:nodeId"] = list(
                dict.fromkeys([*(previous if isinstance(previous, list) else [previous]), alias])
            )
            baseline[alias + ":" + protocol] = copy.deepcopy(binding)
    # Canonical consumers depend on stable semantic identities, not upstream native aliases.
    semantic_contract = {
        signal: {k: v for k, v in binding.items() if k != "node"}
        for signal, binding in profile["signals"].items()
    }
    consumer = {
        "production-mode-rule": hashlib.sha256(
            (ROOT / "services/decision-agent-stub/src/decision_agent_stub/service.py").read_bytes()
        ).hexdigest(),
        "consumer-mapping": encoded_hash(semantic_contract if variant == "canonical" else baseline),
    }
    return {
        "e2-profile.json": json.dumps(profile),
        "conversion.yaml": yaml.safe_dump(rules),
        "ontology.jsonld": json.dumps(ontology),
        "consumer.json": json.dumps(baseline),
        "consumer-hashes.json": json.dumps(consumer),
    }


class Meanings:
    def __init__(self, directory):
        self.profile = json.loads((directory / "e2-profile.json").read_text())
        self.baseline = json.loads((directory / "consumer.json").read_text())
        self.rules = load_rules(directory / "conversion.yaml")
        self.graph = load_ontology(directory / "ontology.jsonld")
        self.bindings = load_bindings(directory / "ontology.jsonld")

    def evaluate(self, payload, cid):
        protocol, variant = payload["protocol"], payload["variant"]
        if protocol not in self.profile["protocols"] or variant not in self.profile["variants"]:
            raise ValueError("Undeclared protocol/variant")
        at = datetime.fromisoformat(payload["observed_at"])
        expected, observed = {}, {}
        expected_rule, actual_rule = (
            ProductionModeRule(settings(self.profile)),
            ProductionModeRule(settings(self.profile)),
        )
        expected_action = actual_action = None
        for signal in ("speed", "temperature", "count"):
            binding = self.profile["source_bindings"][protocol][signal]
            sample = {protocol: payload["native_values"][signal]}
            meaning = local_meaning(protocol, sample, binding, at)
            expected[signal] = {
                key: meaning[key] for key in ("topic", "unit", "value_type", "value")
            }
            if variant == "canonical":
                raw = native_raw(protocol, sample, binding, at)
                converted = handle_convert_request(
                    NATSEnvelope(correlation_id=cid, payload=raw.model_dump(mode="json")),
                    self.rules,
                )
                if converted.status != "ok":
                    raise ValueError("Production conversion rejected native input")
                normalized = NormalizedSignalEnvelope.model_validate(converted.payload)
                contextual = handle_contextualize_request(
                    NATSEnvelope(correlation_id=cid, payload=normalized.model_dump(mode="json")),
                    self.graph,
                )
                if contextual.status != "ok":
                    raise ValueError("Production contextualization rejected native input")
                context = PipelineContext(
                    cid,
                    raw,
                    raw.received_at,
                    normalized,
                    ContextualizeResult.model_validate(contextual.payload),
                )
                request = context.build_publish_request()
                observation = validate_observation(
                    request.uns_topic, build_sosa_observation(request).to_jsonld(), self.bindings
                )
                result = dict(
                    topic=request.uns_topic,
                    unit=observation.unit,
                    value_type=observation.value_type,
                    value=observation.has_simple_result,
                )
            else:
                own_binding = self.baseline[binding["node"] + ":" + protocol]
                local = local_meaning(protocol, sample, own_binding, at)
                result = {key: local[key] for key in ("topic", "unit", "value_type", "value")}
            observed[signal] = result
            if signal == "speed":
                expected_action = expected_rule.update(
                    speed=float(meaning["value"]), observed_at=at, now=at, quality="good"
                )
                actual_action = actual_rule.update(
                    speed=float(result["value"]), observed_at=at, now=at, quality="good"
                )

        def action(command):
            return (
                None
                if command is None
                else {
                    "target": command.target_uns_topic,
                    "value": command.requested_value,
                    "type": command.value_type,
                }
            )

        return {
            "protocol": protocol,
            "identity_expected": [v["topic"] for v in expected.values()],
            "identity_observed": [v["topic"] for v in observed.values()],
            "unit_expected": [v["unit"] for v in expected.values()],
            "unit_observed": [v["unit"] for v in observed.values()],
            "type_expected": [v["value_type"] for v in expected.values()],
            "type_observed": [v["value_type"] for v in observed.values()],
            "behaviour_expected": {
                "values": [v["value"] for v in expected.values()],
                "command": action(expected_action),
            },
            "behaviour_observed": {
                "values": [v["value"] for v in observed.values()],
                "command": action(actual_action),
            },
        }

"""Independent checks of retained two-cluster compatibility evidence."""

from __future__ import annotations

import copy
import hashlib
import importlib
import json
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

from contract_parser_probe import MODELS
from e0_capture import validate_fence
from eirvah_contracts.actuation import ActuationRequest
from eirvah_contracts.authorization import command_digest

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "config/architecture/two-cluster-contracts.json"
CATALOGUE = ROOT / "config/architecture/contract-catalogue.json"
TOPIC = "uniza/zilina/factory1/line_a/conveyor/belt_01/speed_setpoint"
COUNT_TOPIC = "uniza/zilina/factory1/line_a/reject_station/reject_counter_01/reject_count"


class EvidenceGap(Exception):
    pass


class Violation(Exception):
    pass


def require(condition: bool, reason: str) -> None:
    if not condition:
        raise Violation(reason)


def complete(observed: list[Any], expected: list[Any], reason: str) -> None:
    if Counter(observed) != Counter(expected):
        raise EvidenceGap(reason)


def checks(package: dict[str, Any]) -> list[dict[str, Any]]:
    data = package.get("run", {}).get("contracts")
    if data is None:
        return []
    plan = json.loads(PROFILE.read_text())
    results = []

    def add(name: str, operation: Callable[[], None], reason: str) -> None:
        try:
            if (
                data["schema_version"] != "1.0"
                or data["profile_id"] != plan["id"]
                or data["profile"] != plan
                or data["profile_sha256"] != hashlib.sha256(PROFILE.read_bytes()).hexdigest()
            ):
                raise EvidenceGap("prospective compatibility profile unavailable")
            operation()
            status = "pass"
            detail = reason
        except Violation as exc:
            status, detail = "fail", str(exc)
        except (EvidenceGap, KeyError, TypeError, ValueError, AttributeError, IndexError) as exc:
            status, detail = "unknown", str(exc)
        results.append(
            {
                "rule": name.split(".")[0],
                "check": name,
                "status": status,
                "reason": detail,
                "scope": "selected_two_cluster_contract_catalogue",
                "execution": "executed",
                "evidence": [],
            }
        )

    def provenance(zone: str) -> dict[str, Any]:
        probe = data["component_probes"][zone]
        identity = probe["identity_before"]
        component = "decision-agent-stub" if zone == "edge" else "actuation-event-validator"
        require(identity == probe["identity_after"], "receiver changed during parser probe")
        require(identity["component"] == component, "wrong parser receiver")
        location = package["deployment"]["config"][zone]
        require(
            all(identity[k] == location[k] for k in ("context", "namespace")),
            "wrong parser cluster binding",
        )
        pods = package["run"]["runtime_inventory"]["end"][zone]["pods"]
        if not any(
            p["uid"] == identity["uid"]
            and p["pod"] == identity["pod"]
            and any(c["imageID"] == identity["image_id"] for c in p["containers"])
            for p in pods
        ):
            raise EvidenceGap("parser pod/build not present in paired runtime inventory")
        expected = {}
        for module_name in {m.__module__ for m in MODELS.values()} | {
            "eirvah_contracts.observation",
            "eirvah_contracts.sosa",
            "eirvah_contracts.uns",
            "eirvah_contracts.ulid",
        }:
            filename = Path(str(importlib.import_module(module_name).__file__)).name
            expected[filename] = hashlib.sha256(
                (ROOT / "libs/eirvah-contracts/src/eirvah_contracts" / filename).read_bytes()
            ).hexdigest()
        require(
            probe["result"]["source_hashes"] == expected,
            "installed contract code does not match pinned receiver sources",
        )
        result: dict[str, Any] = probe["result"]
        return result

    def catalogue() -> None:
        require(
            data["catalogue_sha256"] == hashlib.sha256(CATALOGUE.read_bytes()).hexdigest(),
            "catalogue revision differs",
        )
        declared = {c["id"]: c for c in json.loads(CATALOGUE.read_text())["contracts"]}
        manifest = package["manifest"]
        require(
            set(declared) == {c["id"] for c in manifest["contracts"]},
            "catalogue and logical model differ",
        )
        for contract in manifest["contracts"]:
            entry = declared[contract["id"]]
            require(
                entry["version"] == "1.0"
                and entry["flow"] == contract["kind"]
                and entry["sources"] == contract["sources"],
                "model contract binding differs",
            )
            require(
                entry["receivers"]
                == sorted(
                    {e["target"] for e in manifest["edges"] if e["contract"] == contract["id"]}
                ),
                "declared receivers differ",
            )

    def versions() -> None:
        for zone in ("edge", "cloud"):
            rows = provenance(zone)["cases"]
            complete(
                [(r["model"], r["mode"]) for r in rows],
                [(m, k) for m in plan["model_names"] for k in plan["model_modes"]],
                "parser case matrix incomplete",
            )
            for model in plan["model_names"]:
                group = {r["mode"]: r for r in rows if r["model"] == model}
                supported = group["supported"]["input"]
                require(
                    supported["schema_version"] == "1.0",
                    "positive parser control is not version 1.0",
                )
                MODELS[model].model_validate(supported)
                for mode, row in group.items():
                    expected = copy.deepcopy(supported)
                    if mode == "legacy_missing":
                        expected.pop("schema_version", None)
                    elif mode == "unsupported":
                        expected["schema_version"] = "2.0"
                    require(
                        row["input"] == expected,
                        "parser input is not the selected one-field version mutation",
                    )
                    require(
                        row["accepted"] == (mode != "unsupported"),
                        "installed parser violated the supported-version policy",
                    )
                    if mode != "unsupported":
                        require(
                            row["output_version"] == "1.0", "parser emitted an unsupported version"
                        )
                    else:
                        require(
                            row["error_type"] == "ValidationError",
                            "unsupported version did not fail schema validation",
                        )

    def public() -> None:
        component = provenance("edge")
        # Git/Kustomize may preserve CRLF in the mounted text copy. Permit only
        # that newline representation change, never different ontology content.
        ontology = (ROOT / "config/eirvah-line-a.jsonld").read_bytes().replace(b"\r\n", b"\n")
        expected_hashes = {
            hashlib.sha256(body).hexdigest()
            for body in (ontology, ontology.replace(b"\n", b"\r\n"))
        }
        require(component["ontology_sha256"] in expected_hashes, "receiver ontology differs")
        rows = component["public_cases"]
        complete(
            [r["mode"] for r in rows], plan["public_modes"], "component meaning cases incomplete"
        )
        for row in rows:
            require(
                row["accepted"] == (row["mode"] == "supported"),
                "public parser guard accepted incompatible meaning/version",
            )
        live = data["public_cases"]
        complete([r["mode"] for r in live], plan["public_modes"], "live public cases incomplete")
        require(
            data["decision_identity_after"] == data["component_probes"]["edge"]["identity_before"],
            "live decision receiver changed",
        )
        base = next(r["packet"] for r in live if r["mode"] == "supported")
        for row in live:
            packet = row["packet"]
            require(
                packet["eirvah:correlationId"] != "invalid", "public case lacks correlated identity"
            )
            # Independently derive the named mutation without invoking the capture helper.
            expected = copy.deepcopy(base)
            expected["eirvah:correlationId"] = packet["eirvah:correlationId"]
            mode = row["mode"]
            topic = TOPIC
            if mode == "unsupported_version":
                expected["eirvah:schemaVersion"] = "2.0"
            elif mode == "missing_version":
                expected.pop("eirvah:schemaVersion", None)
            elif mode == "wrong_unit":
                expected["eirvah:unit"] = "rpm"
            elif mode in {"wrong_sensor", "wrong_feature", "wrong_property"}:
                expected[
                    {
                        "wrong_sensor": "sosa:madeBySensor",
                        "wrong_feature": "sosa:hasFeatureOfInterest",
                        "wrong_property": "sosa:observedProperty",
                    }[mode]
                ] = {"@id": "urn:contract-probe:wrong"}
            elif mode == "wrong_type":
                expected["sosa:hasSimpleResult"] = True
            elif mode == "wrong_topic":
                topic = COUNT_TOPIC
            elif mode == "naive_time":
                expected["sosa:resultTime"] = "2026-01-01T00:00:00"
            require(
                packet == expected and row["topic"] == topic,
                "public wire case does not match its named mutation",
            )
            hits = row["receiver_logs"]
            if not hits:
                raise EvidenceGap("public receiver receipt absent")
            expected_event = (
                "observation_contract_valid"
                if mode == "supported"
                else "observation_contract_refused"
            )
            require(
                all(
                    r["correlation_id"] == packet["eirvah:correlationId"]
                    and r["topic"] == topic
                    and r["event"] == expected_event
                    for r in hits
                ),
                "public receiver did not give the expected correlated decision",
            )

    def commands() -> None:
        rows = data["wire_cases"]
        complete([r["name"] for r in rows], plan["wire_cases"], "command wire cases incomplete")
        for row in rows:
            expected_subject = (
                "act.work.validate"
                if row["name"].startswith("validator_")
                else "act.ingress.requested"
                if row["name"].startswith("coordinator_")
                else "act.work.write_signal"
            )
            if row["name"] != "edge_command_version":
                require(row["subject"] == expected_subject, "wrong live receiver subject")
            # Restore placeholder signatures for schema validation only, not authentication.
            clean = json.loads(json.dumps(row["base"]).replace("[redacted]", "0" * 64))
            if row["name"] == "edge_command_version":
                MODELS["command"].model_validate(clean)
            else:
                outer = MODELS["envelope"].model_validate(clean)
                kind = (
                    "authenticated"
                    if row["name"].startswith(("validator_", "coordinator_"))
                    else "approved"
                )
                inner = MODELS[kind].model_validate(outer.payload)
                require(
                    inner.command.correlation_id == outer.correlation_id,
                    "positive control identity mismatch",
                )
            expected = copy.deepcopy(row["base"])
            name = row["name"]
            if name == "edge_command_version" or "envelope_version" in name:
                expected["schema_version"] = "2.0"
            elif "authenticated_version" in name or "approved_version" in name:
                expected["payload"]["schema_version"] = "2.0"
            elif "command_version" in name:
                expected["payload"]["command"]["schema_version"] = "2.0"
            elif "identity_version" in name:
                expected["payload"]["identity"]["schema_version"] = "2.0"
            elif "evidence_version" in name:
                expected["payload"]["approval"]["schema_version"] = "2.0"
            require(
                row["base"]["schema_version"] == "1.0" and row["frame"] == expected,
                "command case is not its declared version mutation",
            )
            require(
                row["frame"]["correlation_id"] == row["correlation_id"],
                "wire case identity mismatch",
            )
            if name == "edge_command_version":
                hits = row["receiver_logs"]
                if not hits:
                    raise EvidenceGap("gateway refusal receipt absent")
                require(
                    all(
                        h["event"] == "broker_request_refused"
                        and h["mode"] == "edge"
                        and h["correlation_id"] == row["correlation_id"]
                        and h["error_type"] == "ValidationError"
                        for h in hits
                    ),
                    "edge broker did not refuse unsupported command schema",
                )
            else:
                reply = row["reply"]
                require(
                    reply["status"] == "error"
                    and reply["error_kind"] == "ValidationError"
                    and reply["correlation_id"] == row["correlation_id"],
                    "receiver did not explicitly refuse the unsupported contract version",
                )

    def isolation() -> None:
        if not data["restored"] or data["errors"]:
            raise EvidenceGap("source restoration not confirmed")
        problems = validate_fence(data["writer_start"], data["writer_end"])
        if problems:
            raise EvidenceGap("writer capture incomplete: " + ",".join(problems))
        source = data["writer_source"]
        expected = package["deployment"]["config"]["edge"]
        require(
            source["component"] == "actuation-signal-publisher"
            and all(source[k] == expected[k] for k in ("context", "namespace")),
            "wrong isolated writer source",
        )
        parent = [s for s in package["segments"] if s["source"].get("uid") == source["uid"]]
        if not parent:
            raise EvidenceGap("isolated writer not in paired route capture")
        window = data["writer_end"]["remote"]
        start_seq = data["writer_start"]["remote"]["record_seq"]
        matching = [
            s
            for s in parent
            if s["end"]["remote"]["process_instance"] == window["process_instance"]
        ]
        if len(matching) != 1:
            raise EvidenceGap("writer process is not uniquely bound to parent capture")
        parent_rows = [
            r
            for r in matching[0]["end"]["remote"]["records"]
            if start_seq < r["record_seq"] <= window["record_seq"]
        ]
        require(
            parent_rows == window["records"], "isolated writer window contradicts paired journal"
        )
        queried = package["run"]["ledger_query_ids"]
        if not set(data["ledger_ids"]).issubset(queried):
            raise EvidenceGap("paired ledger query does not cover negative commands")
        expected_ledger = [
            r
            for r in package["run"]["ledger"]
            if r["command_id"] in data["ledger_ids"] + [data["positive_command_id"]]
        ]
        require(data["ledger"] == expected_ledger, "isolated ledger contradicts paired ledger")
        positive = data["positive_command_id"]
        ids = [r["correlation_id"] for r in data["wire_cases"]]
        complete(data["ledger_ids"], ids, "negative ledger query scope incomplete")
        rows = data["writer_end"]["remote"]["records"]
        require(
            [r["correlation_id"] for r in rows if r["action"] == "write_initiated"] == [positive],
            "invalid contract input or unrelated work initiated an extra native write",
        )
        require(
            not any(r["command_id"] in ids for r in data["ledger"]),
            "invalid contract input entered the command ledger",
        )
        require(
            data["native_after"] == data["positive_native"]
            and data["native_before"] != data["positive_native"],
            "native state does not preserve the distinct positive-control setpoint",
        )
        require(
            data["writes_after"] - data["writes_before"] == 1,
            "native write counter does not match exactly one positive control",
        )
        entries = [
            r for r in package["run"]["commands"] if r["command"]["correlation_id"] == positive
        ]
        if len(entries) != 1:
            raise EvidenceGap("normal positive command route control absent")
        entry = entries[0]
        require(entry["result"]["decision"] == "approve", "positive version-1 command was refused")
        require(
            data["positive_native"] == entry["native"]
            and data["positive_native"]["setpoint"] == entry["command"]["requested_value"],
            "positive native feedback does not match the valid command",
        )
        require(
            data["counter_semantics"] == "observed_setpoint_changes_not_all_native_io",
            "native counter semantics not declared",
        )
        ledger = [r for r in data["ledger"] if r["command_id"] == positive]
        require(
            len(ledger) == 1
            and ledger[0]["state"] == "completed"
            and ledger[0]["digest"]
            == command_digest(ActuationRequest.model_validate(entry["command"])),
            "positive command completion/binding unavailable",
        )

    add(
        "C03.catalogue",
        catalogue,
        "Catalogue versions, sources and receivers match the paired logical model",
    )
    add(
        "C03.installed_versions",
        versions,
        "Both clusters run the selected supported/unsupported/legacy parser matrix",
    )
    add(
        "C03.public_receivers",
        public,
        "Actual MQTT receiver decisions match selected version and meaning mutations; state freshness is a separate policy",
    )
    add(
        "C03.command_receivers",
        commands,
        "Actual broker/NATS command receivers explicitly refuse unsupported schemas",
    )
    add(
        "C12.contract_isolation",
        isolation,
        "Complete writer capture reconciles one positive control and no negative-case writes, with distinct native feedback and one observed setpoint change",
    )
    statuses = [r["status"] for r in results]
    status = "fail" if "fail" in statuses else "unknown" if "unknown" in statuses else "pass"
    results.append(
        {
            "rule": "C03",
            "check": "C03.version_compatibility",
            "status": status,
            "reason": "Finite selected catalogue, receiver and no-unintended-actuation evidence; E2 equivalent native-input semantics remain separate",
            "scope": "selected_two_cluster_contract_catalogue",
            "execution": "executed",
            "evidence": [],
        }
    )
    return results

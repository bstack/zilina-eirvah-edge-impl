"""Read and check bounded two-cluster command evidence without trusting verdicts.

This adapter supplements the pinned architecture rules. It never turns counters,
summary passes or a selected deployment into universal conformance evidence.
"""

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
from typing import Any

from e0_capture import validate_fence
from eirvah_contracts.actuation import ActuationRequest
from eirvah_contracts.authorization import command_digest

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "config/architecture/two-cluster-e0-case.json"


def item(name: str, status: str, reason: str, evidence: Any = None) -> dict[str, Any]:
    return {
        "rule": name.split(".")[0],
        "check": name,
        "status": status,
        "reason": reason,
        "scope": "selected_two_cluster_command_cohort",
        "execution": "executed",
        "evidence": [] if evidence is None else [evidence],
    }


def read_package(path: Path) -> tuple[dict[str, Any], list[Path]]:
    files = [
        path / "report.json",
        path.parent / "deployment.json",
        path.parent / "architecture.json",
        PROFILE,
    ]
    package: dict[str, Any] = {"errors": [], "records": [], "commands": []}
    for key, source in zip(("run", "deployment", "manifest", "profile"), files, strict=True):
        try:
            data = json.loads(source.read_text(encoding="utf-8-sig"))
            if not isinstance(data, dict):
                raise ValueError("JSON object required")
            package[key] = data
        except (OSError, ValueError):
            package["errors"].append("missing or malformed " + source.name)
            package[key] = {}
    package["source"] = str(path.resolve())
    if package["run"].get("kind") == "two_cluster_operations":
        from two_cluster_operations import PROFILE as operations_profile

        package["profile"] = json.loads(operations_profile.read_text())
        package.update(segments=[], entries=[])
        files.append(operations_profile)
        return package, files
    if package["run"].get("kind") == "two_cluster_inspection":
        from two_cluster_inspection_checks import PROFILE as inspection_profile

        package["profile"] = json.loads(inspection_profile.read_text())
        package.update(segments=[], entries=[])
        files.append(inspection_profile)
        return package, files
    if package["run"].get("kind") == "two_cluster_state":
        from two_cluster_state_checks import PROFILE as state_profile

        package["profile"] = json.loads(state_profile.read_text())
        package.update(segments=[], entries=[])
        files.append(state_profile)
        return package, files
    if package["run"].get("kind") == "two_cluster_command_negatives":
        from two_cluster_command_negative_checks import PROFILE as negative_profile

        package["profile"] = json.loads(negative_profile.read_text())
        package.update(segments=[], entries=[])
        files.append(negative_profile)
        return package, files
    if package["run"].get("kind") == "two_cluster_e2":
        from two_cluster_e2_checks import PROFILE as e2_profile

        package["profile"] = json.loads(e2_profile.read_text())
        package.update(segments=[], entries=[])
        files.extend([e2_profile, path / "native-input.json"])
        package["retained_native_input"] = path / "native-input.json"
        return package, files
    if package["run"].get("kind") == "two_cluster_traffic":
        from traffic_checks import PROFILE as traffic_profile

        package["profile"] = json.loads(traffic_profile.read_text())
        package.update(segments=[], entries=[])
        files.append(traffic_profile)
        return package, files
    if package["run"].get("kind") == "two_cluster_faults":
        from two_cluster_faults import PROFILE as fault_profile

        package["profile"] = json.loads(fault_profile.read_text())
        package.update(segments=[], entries=[])
        files.append(fault_profile)
        return package, files
    if package["run"].get("kind") == "two_cluster_recovery":
        from two_cluster_recovery import PROFILE as recovery_profile

        package["profile"] = json.loads(recovery_profile.read_text())
        package.update(segments=[], entries=[])
        files.append(recovery_profile)
        return package, files
    try:
        extract(package)
    except (KeyError, TypeError, ValueError, AttributeError):
        package["errors"].append("malformed command/journal evidence structure")
        package.update(records=[], commands=[], segments=[], entries=[])
    return package, files


def command_from_row(row: dict[str, Any]) -> ActuationRequest:
    return ActuationRequest.model_validate(
        {
            "schema_version": "1.0",
            "correlation_id": row["correlation_id"],
            "requester": row["requester"],
            "target_uns_topic": row["target"],
            "requested_value": row["requested_value"],
            "value_type": row["value_type"],
            "requested_at": row["requested_at"],
            "deadline": row["deadline"],
            # Reason is not part of the trace binding; do not reconstruct a signed digest.
            "reason": "trace identity only",
        }
    )


def trace_binding(command: ActuationRequest) -> str:
    from conformance import binding

    row = command.model_dump(mode="json")
    row["target"] = row["target_uns_topic"]
    return binding(row)


def extract(package: dict[str, Any]) -> None:
    run = package["run"]
    segments = []
    starts = run.get("journal_starts", {})
    inventory = run.get("inventory", {}).get("pods", {})
    for key, end in run.get("journal_ends", {}).items():
        segments.append(
            {
                "kind": "core",
                "source": inventory.get(key, {}),
                "start": starts.get(key, {}),
                "end": end,
            }
        )
    segments.extend(run.get("gateway_segments", []))
    package["segments"] = segments
    for segment in segments:
        source = segment.get("source", {})
        for row in segment.get("end", {}).get("remote", {}).get("records", []):
            package["records"].append({**row, "source": source})
    entries = list(run.get("commands", []))
    if isinstance(run.get("initial_park"), dict):
        entries.append(run["initial_park"])
    package["entries"] = entries
    for entry in entries:
        try:
            package["commands"].append(
                ActuationRequest.model_validate(entry["command"]).model_dump(mode="json")
            )
        except (ValueError, TypeError, KeyError):
            package["errors"].append("invalid submitted command")
    attempted = list(run.get("submitted_commands", []))
    attempted += [row.get("command") for row in run.get("unresolved_transport_attempts", [])]
    if isinstance(run.get("interruption"), dict):
        attempted.append(run["interruption"].get("command"))
    for command in attempted:
        if command is not None:
            try:
                package["commands"].append(
                    ActuationRequest.model_validate(command).model_dump(mode="json")
                )
            except (KeyError, TypeError, ValueError):
                package["errors"].append("invalid submitted transport attempt")
    negative = run.get("invalid_approval")
    if isinstance(negative, dict):
        try:
            package["commands"].append(
                ActuationRequest.model_validate(negative["command"]).model_dump(mode="json")
            )
        except (ValueError, TypeError, KeyError):
            package["errors"].append("invalid direct-refusal command")

    from deployment_timing import calibrate

    package["raw_records"] = package["records"]
    package["records"], package["timing_summary"] = calibrate(package)


def check_package(
    package: dict[str, Any],
    manifest: dict[str, Any],
    *,
    expected_config: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], set[str]]:
    from conformance import binding

    options = {} if expected_config is None else {"expected_config": expected_config}

    if package.get("run", {}).get("kind") == "two_cluster_operations":
        from two_cluster_operations import check_case as operations_checks

        if package.get("errors") or manifest != package.get("manifest"):
            return [
                item(
                    "C12.motor_operations_attribution",
                    "unknown",
                    "Incomplete motor operation inputs",
                )
            ], set()
        return operations_checks(
            package["run"].get("operations", {}),
            package["deployment"],
            manifest,
            **options,
        ), set()
    if package.get("run", {}).get("kind") == "two_cluster_inspection":
        from two_cluster_inspection_checks import check_case as inspection_checks

        if package.get("errors") or manifest != package.get("manifest"):
            return [item("C12.inspection_attribution", "unknown", "Incomplete C06 inputs")], set()
        return inspection_checks(
            package["run"].get("inspection", {}),
            package["deployment"],
            manifest,
            **options,
        ), set()
    if package.get("run", {}).get("kind") == "two_cluster_state":
        from two_cluster_state_checks import check_case as state_checks

        if package.get("errors") or manifest != package.get("manifest"):
            return [item("C12.state_attribution", "unknown", "Incomplete C05 inputs")], set()
        return state_checks(
            package["run"].get("state", {}),
            package["deployment"],
            manifest,
            **options,
        ), set()
    if package.get("run", {}).get("kind") == "two_cluster_command_negatives":
        from two_cluster_command_negative_checks import check_case as negative_checks

        if package.get("errors") or manifest != package.get("manifest"):
            return [
                item(
                    "C12.command_negative_attribution",
                    "unknown",
                    "Incomplete command-negative inputs",
                )
            ], set()
        return negative_checks(
            package["run"].get("negatives", {}),
            package["deployment"],
            manifest,
            **options,
        ), set()
    if package.get("run", {}).get("kind") == "two_cluster_e2":
        from two_cluster_e2_checks import check_case as e2_checks

        if package.get("errors") or manifest != package.get("manifest"):
            return [item("C12.e2_attribution", "unknown", "Incomplete paired E2 inputs")], set()
        return e2_checks(
            package["run"].get("e2", {}),
            package["deployment"],
            manifest,
            **options,
            **(
                {"native_input": package["retained_native_input"]}
                if "retained_native_input" in package
                else {}
            ),
        ), set()
    if package.get("run", {}).get("kind") == "two_cluster_traffic":
        from traffic_checks import check_case as traffic_checks

        if package.get("errors") or manifest != package.get("manifest"):
            return [
                item("C12.traffic_attribution", "unknown", "Incomplete paired traffic inputs")
            ], set()
        return traffic_checks(
            package["run"].get("traffic", {}),
            package["deployment"],
            manifest,
            **options,
        ), set()
    if package.get("run", {}).get("kind") == "two_cluster_faults":
        from two_cluster_faults import check_case

        if package.get("errors") or manifest != package.get("manifest"):
            return [
                item("C12.fault_attribution", "unknown", "Incomplete paired fault inputs")
            ], set()
        return check_case(
            package["run"].get("faults", {}),
            package["deployment"],
            manifest,
            **options,
        ), set()
    if package.get("run", {}).get("kind") == "two_cluster_recovery":
        from two_cluster_recovery import check_case

        if package.get("errors") or manifest != package.get("manifest"):
            return [
                item("C12.recovery_attribution", "unknown", "Incomplete paired recovery inputs")
            ], set()
        return check_case(
            package["run"].get("recovery", {}),
            package["deployment"],
            manifest,
            **options,
        ), set()
    run = package.get("run", {})
    deployment = package.get("deployment", {})
    profile = json.loads(PROFILE.read_text())
    checks = []
    closed: set[str] = set()
    if package.get("errors") or not run or not deployment:
        return [
            item(
                "C12.deployment_input",
                "unknown",
                "Deployment evidence is missing or malformed",
                package.get("errors", []),
            )
        ], closed
    if package.get("manifest") != manifest:
        return [
            item(
                "C13.runtime_placement",
                "fail",
                "The selected manifest does not match the paired deployment manifest",
            )
        ], closed
    if "timing" in run:
        timing = package.get("timing_summary", {})
        checks.append(
            item(
                "C12.timing_calibration",
                timing.get("status", "unknown"),
                "Writer records calibrated from paired causal clock probes under the pinned assumptions",
                timing,
            )
        )
    records = package["records"]
    commands = package["commands"]
    segments = package["segments"]
    config = deployment.get("config", {})
    roles = profile["actors"]
    fence_errors: list[str] = []
    provenance_errors = []
    role_segments: dict[str, list[dict[str, Any]]] = {}
    for segment in segments:
        source = segment.get("source", {})
        role = source.get("component")
        start, end = segment.get("start", {}), segment.get("end", {})
        try:
            problems = validate_fence(start, end)
            if problems:
                fence_errors.extend(role + ": " + p for p in problems)
                continue
            if role not in roles:
                raise ValueError("unregistered actor")
            expected = config[roles[role]["zone"]]
            if any(source.get(k) != expected[k] for k in ("context", "namespace")):
                provenance_errors.append(role + ": wrong cluster or namespace")
            if not source.get("uid") or not source.get("pod"):
                fence_errors.append(role + ": missing pod identity")
            for row in end["remote"]["records"]:
                if row.get("component") != role or row.get("host") != source.get("pod"):
                    provenance_errors.append(role + ": record actor/host mismatch")
            role_segments.setdefault(role, []).append(segment)
        except (KeyError, TypeError, ValueError):
            fence_errors.append(str(role) + ": incomplete capture segment")
    missing = sorted(set(roles) - role_segments.keys())
    checks.append(
        item(
            "C12.route_capture",
            "fail" if provenance_errors else "unknown" if fence_errors or missing else "pass",
            "Sequence-fenced core and gateway segments with attributable actor/cluster identities",
            {
                "missing_actors": missing,
                "fence_errors": fence_errors,
                "provenance_errors": provenance_errors,
            },
        )
    )
    configuration_missing = []
    captured_hashes = run.get("inventory", {}).get("configmap_hashes", {})
    for actor, names in {
        "actuation-event-validator": ["actuation-policy.yaml"],
        "actuation-signal-publisher": [
            "opcua-node-to-uns-mapping.yaml",
            "opcua-node-list.yaml",
            "native-actuation-targets.yaml",
        ],
    }.items():
        data = {
            name: (ROOT / "deploy/k3s/base" / actor / name).read_bytes().decode("utf-8")
            for name in names
        }
        digest = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
        pod: dict[str, Any] = next(
            (
                v
                for v in run.get("inventory", {}).get("pods", {}).values()
                if v.get("component") == actor
            ),
            {},
        )
        expected_keys = [
            pod.get("context", "") + "|" + pod.get("namespace", "") + "|" + name
            for name in pod.get("configmaps", [])
        ]
        if not any(captured_hashes.get(key) == digest for key in expected_keys):
            configuration_missing.append(actor)
    checks.append(
        item(
            "C03.runtime_configuration",
            "unknown" if configuration_missing else "pass",
            "Captured ConfigMap hashes attribute the selected policy and native command bindings to the deployed actors; full receiver/industrial semantics remain separate",
            configuration_missing,
        )
    )
    # Runtime placement covers every declared deployed component, not only the core actors.
    runtime = run.get("runtime_inventory", {})
    placement_errors = []
    placement_missing = []
    declared = manifest.get("placement", {}).get("bindings", {})
    try:
        for component in manifest["components"]:
            if "deployment" not in component:
                continue
            binding_config = declared.get("components", {}).get(
                component["id"], declared["default"]
            )
            for phase in ("start", "end"):
                snapshots = runtime.get(phase, {})
                observations = [
                    p
                    for zone in snapshots.values()
                    for p in zone.get("pods", [])
                    if p.get("component") == component["deployment"]
                    and p.get("context") == binding_config["context"]
                    and p.get("namespace") == binding_config["namespace"]
                ]
                if component["id"] == "actuation-signal-publisher" and len(observations) > 1:
                    placement_errors.append("multiple authoritative writer pods: " + phase)
                if not observations:
                    placement_missing.append(component["id"] + ": " + phase)
                elif any(
                    not p.get("uid")
                    or not p.get("node")
                    or not p.get("ready")
                    or not p.get("containers")
                    or any(not c.get("imageID") for c in p["containers"])
                    for p in observations
                ):
                    placement_missing.append(component["id"] + ": incomplete runtime identity")
        for role, rule in roles.items():
            for phase in runtime.values():
                for zone in phase.values():
                    for pod in zone.get("pods", []):
                        if pod.get("component") == rule["deployment"]:
                            # Gateways have the same deployment name in two clusters.
                            if (
                                rule["deployment"] == "broker-link"
                                and pod.get("namespace") != config[rule["zone"]]["namespace"]
                            ):
                                continue
                            if (
                                pod.get("context") != config[rule["zone"]]["context"]
                                or pod.get("namespace") != config[rule["zone"]]["namespace"]
                            ):
                                placement_errors.append(role + ": unexpected placement")
    except (KeyError, TypeError, ValueError):
        placement_missing.append("incomplete placement mapping")
    checks.append(
        item(
            "C13.runtime_placement",
            "fail"
            if placement_errors
            else "unknown"
            if placement_missing or not runtime
            else "pass",
            "Observed deployment identities at both capture endpoints; independent Kubernetes clusters, not independent physical hardware",
            {"missing": placement_missing, "errors": placement_errors},
        )
    )
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in records:
        grouped.setdefault(row.get("correlation_id", ""), []).append(row)
    submitted: dict[str, set[str]] = {}
    for command in commands:
        cmd = ActuationRequest.model_validate(command)
        submitted.setdefault(cmd.correlation_id, set()).add(trace_binding(cmd))
    binding_errors = []
    for cid, variants in submitted.items():
        for row in grouped.get(cid, []):
            try:
                if binding(row) not in variants:
                    binding_errors.append([cid, row.get("record_id")])
            except (KeyError, TypeError, ValueError):
                fence_errors.append(cid + ": incomplete command fields")
    checks.append(
        item(
            "C03.transport_binding",
            "fail"
            if binding_errors
            else "unknown"
            if not submitted or any(not grouped.get(c) for c in submitted)
            else "pass",
            "Submitted identities, targets, typed values and timestamps match observed forwarded/executed records",
            binding_errors,
        )
    )
    complete = not (missing or fence_errors or provenance_errors)
    negative = run.get("invalid_approval", {})
    negative_id = negative.get("command", {}).get("correlation_id")
    ledger = {
        row["command_id"]: row
        for row in run.get("ledger", [])
        if isinstance(row, dict) and "command_id" in row
    }
    ledger_ids = set(run.get("ledger_query_ids", []))
    verified_negative = False
    if negative_id:
        rows = grouped.get(negative_id, [])
        no_write = not any(r.get("action") == "write_initiated" for r in rows)
        refused = any(
            r.get("component") == "actuation-signal-publisher"
            and r.get("action") == "writer_result"
            and r.get("outcome") == "not_executed"
            for r in rows
        )
        native = negative.get("native_before")
        valid_native = (
            isinstance(native, dict)
            and set(native) == {"setpoint"}
            and type(native["setpoint"]) in (int, float)
            and math.isfinite(native["setpoint"])
        )
        verified_negative = bool(
            complete
            and no_write
            and refused
            and valid_native
            and native == negative.get("native_after")
            and negative_id in ledger_ids
            and negative_id not in ledger
        )
        checks.append(
            item(
                "C02.runtime_boundary",
                "fail" if not no_write else "pass" if verified_negative else "unknown",
                "Selected invalid-approval route refused without observed initiation, ledger claim or native state change; not an OS/network bypass proof",
                [negative_id],
            )
        )
        if verified_negative:
            closed.add(negative_id)
    # Refusals close execution-only implications only with a complete writer capture
    # and an explicit queried ledger scope. Missing data can never close them.
    for cid in submitted:
        rows = grouped.get(cid, [])
        if (
            complete
            and cid in ledger_ids
            and cid not in ledger
            and not any(r.get("action") == "write_initiated" for r in rows)
            and (
                any(
                    r.get("component") == "actuation-event-validator"
                    and r.get("action") == "validation_decided"
                    and r.get("decision") == "reject"
                    for r in rows
                )
                or (
                    any(
                        r.get("component") == "actuation-signal-publisher"
                        and r.get("action") == "writer_result"
                        and r.get("outcome") == "not_executed"
                        for r in rows
                    )
                    and any(
                        r.get("action") == "outcome_published" and r.get("outcome") == "reject"
                        for r in rows
                    )
                )
            )
        ):
            closed.add(cid)
        if cid == negative_id:
            continue
        required = {
            ("broker-link-cloud", "request_received"),
            ("actuation-control-orchestrator", "pipeline_received"),
            ("actuation-event-validator", "validation_decided"),
            ("actuation-control-orchestrator", "outcome_published"),
        }
        if any(r.get("action") == "write_initiated" for r in rows):
            required.add(("broker-link-edge", "approved_write_received"))
        absent = sorted(required - {(r.get("component"), r.get("action")) for r in rows})
        checks.append(
            item(
                "C12.broker_route",
                "unknown" if absent or not complete else "pass",
                "Expected declared actors observed for this command through the broker route",
                {"command_id": cid, "missing": absent},
            )
        )
    route_gaps = [c for c in checks if c["check"] == "C12.broker_route" and c["status"] != "pass"]
    checks.append(
        item(
            "C12.collection_coverage",
            "pass" if complete and submitted and not route_gaps else "unknown",
            "Complete selected command-cohort core/gateway segments and observed routes; excludes other flows, uncaptured restart intervals and absolute clock precision",
            {"command_ids": sorted(submitted), "route_gap_count": len(route_gaps)},
        )
    )
    bad_ledger = []
    missing_ledger = []
    for entry in package["entries"]:
        try:
            command = ActuationRequest.model_validate(entry["command"])
            cid = command.correlation_id
            if entry["result"].get("decision") == "approve":
                row = ledger.get(cid)
                if row is None:
                    missing_ledger.append(cid)
                elif (
                    row.get("digest") != command_digest(command) or row.get("state") != "completed"
                ):
                    bad_ledger.append(cid)
        except (KeyError, TypeError, ValueError):
            missing_ledger.append("invalid command/ledger binding")
    checks.append(
        item(
            "C09.deployment_ledger",
            "fail" if bad_ledger else "unknown" if missing_ledger or not ledger else "pass",
            "Acknowledged selected commands bind to completed retained writer ledger rows; not full retention/restart history",
            {"missing": missing_ledger, "conflicts": bad_ledger},
        )
    )
    native_errors = []
    native_missing = []
    from conformance import aware
    from e0_capture import native_matches

    for entry in package["entries"]:
        try:
            command = ActuationRequest.model_validate(entry["command"])
            decision = entry["result"]["decision"]
            rows = grouped.get(command.correlation_id, [])
            if decision not in {"approve", "reject", "pending", "unknown"}:
                native_errors.append(command.correlation_id + ": unsupported outcome")
                continue
            if not any(
                r.get("action") == "outcome_published" and r.get("outcome") == decision
                for r in rows
            ):
                native_missing.append(
                    command.correlation_id + ": corresponding coordinator outcome absent"
                )
            if decision == "approve":
                row = ledger.get(command.correlation_id)
                if row is None:
                    native_missing.append(command.correlation_id + ": completed ledger row absent")
                    continue
                result = json.loads(row["result"])
                if aware(result["written_at"]) != aware(entry["result"]["written_at"]):
                    native_errors.append(
                        command.correlation_id + ": completion timestamp differs from ledger"
                    )
                if not entry["result"].get("replayed") and not native_matches(
                    command.model_dump(mode="json"), entry["native"]
                ):
                    native_errors.append(command.correlation_id + ": native readback differs")
        except (KeyError, TypeError, ValueError):
            native_missing.append("incomplete native/outcome evidence")
    checks.append(
        item(
            "C10.deployment_outcomes",
            "fail"
            if native_errors
            else "unknown"
            if native_missing or not package["entries"]
            else "pass",
            "Selected reported results reconciled with coordinator outcomes, ledger completion times and fresh native readbacks; replays need not reapply their original value",
            {"missing": native_missing, "errors": native_errors},
        )
    )
    if "contracts" in run:
        from contract_checks import checks as contract_checks

        checks.extend(contract_checks(package))
    if "assurance" in run:
        from two_cluster_assurance import checks as assurance_checks

        checks.extend(assurance_checks(package, checks))
    # Cross-cluster issue-before-write is independently checked by check_execution
    # using the same signed ticket fingerprint and verified writer receipt.
    return checks, closed


def capture_link(config: dict[str, Any], zone: str, after: int = 0) -> dict[str, Any]:
    """Read-only private-journal capture with a fixed, known gateway source path."""
    from e0_capture import JOURNAL_PROBE
    from eirvah_observability.execution import clock_snapshot
    from two_cluster_deployment import kube

    pods = json.loads(
        kube(config[zone], "get", "pods", "-l", "app.kubernetes.io/name=broker-link", "-o", "json")
    )["items"]
    selected = [p for p in pods if not p["metadata"].get("deletionTimestamp")]
    if len(selected) != 1:
        raise ValueError("one gateway process required per placement")
    pod = selected[0]
    script = JOURNAL_PROBE.replace(
        "'services/'+args['component']+'/src/'+args['component'].replace('-','_')+'/service.py'",
        "'services/actuation-control-orchestrator/src/actuation_control_orchestrator/broker_link.py'",
    )
    import subprocess

    prefix = ["kubectl", "--context", config[zone]["context"], "-n", config[zone]["namespace"]]
    before = clock_snapshot()
    raw = subprocess.check_output(
        [*prefix, "exec", "-i", pod["metadata"]["name"], "--", "python", "-c", script],
        input=json.dumps({"component": "broker-link-" + zone, "after": after}),
        text=True,
        encoding="utf-8",
        timeout=30,
    )
    return {
        "source": {
            "component": "broker-link-" + zone,
            "context": config[zone]["context"],
            "namespace": config[zone]["namespace"],
            "pod": pod["metadata"]["name"],
            "uid": pod["metadata"]["uid"],
            "node": pod["spec"]["nodeName"],
        },
        "probe": {
            "client_before": before,
            "client_after": clock_snapshot(),
            "remote": json.loads(raw),
        },
    }


def runtime_inventory(config: dict[str, Any]) -> dict[str, Any]:
    from two_cluster_deployment import kube

    result = {}
    for zone in ("edge", "cloud"):
        pods = json.loads(kube(config[zone], "get", "pods", "-o", "json"))["items"]
        result[zone] = {
            "pods": [
                {
                    "component": p["metadata"].get("labels", {}).get("app.kubernetes.io/name"),
                    "context": config[zone]["context"],
                    "namespace": config[zone]["namespace"],
                    "pod": p["metadata"]["name"],
                    "uid": p["metadata"]["uid"],
                    "node": p["spec"].get("nodeName"),
                    "ready": bool(p.get("status", {}).get("containerStatuses"))
                    and all(c.get("ready") for c in p["status"]["containerStatuses"]),
                    "containers": [
                        {k: c.get(k) for k in ("name", "image", "imageID", "restartCount")}
                        for c in p.get("status", {}).get("containerStatuses", [])
                    ],
                }
                for p in pods
                if not p["metadata"].get("deletionTimestamp")
            ]
        }
    return result

"""Generate a source-pinned campaign registration; never qualifies or deploys a capture."""

from __future__ import annotations

import argparse
from pathlib import Path

from azure_campaign import ROOT, digest, file_hash, pinned_file, read, write
from e2_native import SOURCES


def prepare_output(output, refresh_pending):
    if output.exists():
        if not refresh_pending or {p.name for p in output.iterdir()} != {
            "adapter.json",
            "qualification.json",
        }:
            raise ValueError("Registration destination must be fresh or explicitly pending")
        previous = read(output / "qualification.json")
        if previous.get("status") != "requires_deployment_qualification":
            raise ValueError("Never overwrite an approved qualification record")
    else:
        output.mkdir(parents=True, exist_ok=False)


def registration(output, *, refresh_pending=False, evidence_review=None):
    output = output.resolve()
    if ROOT not in output.parents:
        raise ValueError("Pinned registration records must be inside this checkout")
    own = [
        ROOT / "scripts" / name
        for name in (
            "azure_capture.py",
            "azure_writer_reset.py",
            "azure_capture_fixture.py",
            "azure_capture_worker.py",
            "azure_capture_semantics.py",
            "azure_capture_catalogue.py",
            "azure_campaign.py",
            "azure_calibration.py",
            "azure_campaign_checks.py",
            "azure_campaign_analysis.py",
            "e1_processing.py",
            "e1_completion.py",
            "e1_rehearsal.py",
            "e0_capture.py",
            "campaign_e0.py",
            "azure_e0_collect.py",
            "azure_e0_targets.py",
            "two_cluster_rehearsal.py",
            "two_cluster_state.py",
            "two_cluster_inspection.py",
            "two_cluster_command_negatives.py",
            "two_cluster_e2.py",
            "recovery_case.py",
            "fault_case.py",
            "traffic_case.py",
            "two_cluster_deployment.py",
            "scenario_deployment.py",
            "deployment_topology.py",
            "driver_setup.py",
            "configure_actuation_security.py",
            "split_deployment.py",
            "observation_freshness.py",
            "state_event_case.py",
            "c05_state_probe.py",
            "c06_inspection_probe.py",
            "conformance.py",
            "deployment_evidence.py",
            "deployment_timing.py",
            "assurance_checks.py",
            "assurance_components.py",
            "contract_checks.py",
            "contract_parser_probe.py",
            "data_conformance.py",
            "fault_checks.py",
            "recovery_checks.py",
            "two_cluster_assurance.py",
            "two_cluster_contracts.py",
            "two_cluster_state_checks.py",
            "two_cluster_inspection_checks.py",
            "two_cluster_e2_checks.py",
            "two_cluster_command_negative_checks.py",
            "two_cluster_operations.py",
            "two_cluster_recovery.py",
            "two_cluster_faults.py",
            "traffic_checks.py",
            "e2_command_response.py",
            "e2_semantics.py",
            "d3_pilot.py",
            "d3_pilot_checks.py",
            "d3_pilot_resources.py",
            "study_resources.py",
            "study_reset.py",
            "control.py",
            "scenario.py",
            "study_child.py",
        )
    ]
    own += [
        ROOT / ".gitattributes",
        ROOT / "scripts/azure_capture_capacity.py",
        ROOT / "deploy/k3s/base/actuation-event-validator/actuation-policy.yaml",
        ROOT / "config/deployments/azure/d3.json",
        ROOT / "config/architecture/conformance-reference-v2.2.json",
    ]
    own += list((ROOT / "config/architecture").glob("*.json"))
    review = None
    if evidence_review is not None:
        evidence_review = evidence_review.resolve()
        review_pin = {
            "path": evidence_review.relative_to(ROOT).as_posix(),
            "sha256": file_hash(evidence_review),
        }
        review = read(pinned_file(review_pin, ROOT))
        if (
            review.get("kind") != "engineering_qualification_reconciliation_not_execution_authority"
            or review.get("formal_ready") is not False
            or review.get("deployment_authorized") is not False
            or not isinstance(review.get("remaining"), list)
            or not review["remaining"]
            or any(not isinstance(item, str) or not item.strip() for item in review["remaining"])
        ):
            raise ValueError("Evidence review must retain explicit qualification gaps")
        own.append(evidence_review)
    paths = sorted(set([*SOURCES, *own]))
    inputs = [
        {"path": path.relative_to(ROOT).as_posix(), "sha256": file_hash(path)}
        for path in paths
        if path != ROOT / "scripts/azure_capture.py"
    ]
    entrypoint = {
        "path": "scripts/azure_capture.py",
        "sha256": file_hash(ROOT / "scripts/azure_capture.py"),
    }
    qualification = {
        "schema_version": "1.0",
        "status": "requires_deployment_qualification",
        "scope": "azure_formal",
        "entrypoint_sha256": entrypoint["sha256"],
        "input_sha256": digest(inputs),
        "remaining": [
            "Collect current compatible Azure E0 evidence with original provenance brackets",
            "Verify three 1-vCPU/2-GiB benchmark workers on the selected larger D3 cloud workers",
            "Rehearse the fixtures and protected command/native journal capture on the selected Azure driver",
            "Calibrate common rates and approve/freeze the campaign profile and analysis",
        ],
    }
    if review is not None:
        qualification["evidence_review"] = review_pin
        qualification["remaining"] = review["remaining"]
    prepare_output(output, refresh_pending)
    write(output / "qualification.json", qualification)
    adapter = {
        "scope": "azure_formal",
        "entrypoint": entrypoint,
        "inputs": inputs,
        "qualification": {
            "path": (output / "qualification.json").relative_to(ROOT).as_posix(),
            "sha256": file_hash(output / "qualification.json"),
        },
        "requires_execute": True,
        "control_timeout_s": 120,
        "reset_timeout_s": 180,
        "cancellation_grace_s": 30,
    }
    write(output / "adapter.json", adapter)
    return adapter


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--refresh-pending",
        action="store_true",
        help="Refresh only a previously unqualified registration",
    )
    parser.add_argument(
        "--evidence-review",
        type=Path,
        help="Pin a saved-evidence reconciliation without promoting deployment qualification",
    )
    args = parser.parse_args()
    registration(
        args.output,
        refresh_pending=args.refresh_pending,
        evidence_review=args.evidence_review,
    )
    print("Wrote pinned registration; deployment qualification remains required.")


if __name__ == "__main__":
    main()

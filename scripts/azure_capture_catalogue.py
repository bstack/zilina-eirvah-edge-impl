"""Generate a source-pinned campaign registration; never qualifies or deploys a capture."""

from __future__ import annotations

import argparse
from pathlib import Path

from azure_campaign import ROOT, digest, file_hash, write
from e2_native import SOURCES


def registration(output):
    output = output.resolve()
    if ROOT not in output.parents:
        raise ValueError("Pinned registration records must be inside this checkout")
    own = [
        ROOT / "scripts" / name
        for name in (
            "azure_capture.py",
            "azure_capture_fixture.py",
            "azure_capture_worker.py",
            "azure_capture_semantics.py",
            "azure_capture_catalogue.py",
            "azure_campaign.py",
            "azure_campaign_checks.py",
            "azure_campaign_analysis.py",
            "e1_processing.py",
            "e1_rehearsal.py",
            "e0_capture.py",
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
        ROOT / "deploy/k3s/base/actuation-event-validator/actuation-policy.yaml",
        ROOT / "config/deployments/azure/d3.json",
        ROOT / "config/architecture/conformance-reference-v2.2.json",
    ]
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
            "Complete and connect mandatory E0 provider/mapping",
            "Rehearse the fixtures and protected command/native journal capture on the selected Azure driver",
            "Calibrate common rates and approve/freeze the campaign profile and analysis",
        ],
    }
    output.mkdir(parents=True, exist_ok=False)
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
        "cancellation_grace_s": 30,
    }
    write(output / "adapter.json", adapter)
    return adapter


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    registration(args.output)
    print("Wrote pinned registration; deployment qualification remains required.")


if __name__ == "__main__":
    main()

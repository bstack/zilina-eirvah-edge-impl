"""Collect existing E0 cases on an explicitly selected D3 deployment. Never provisions Azure."""

from __future__ import annotations

import argparse
import copy
import json
import math
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

from azure_campaign import BINDINGS, ROOT, CleanupUnconfirmed, digest, read, write
from azure_e0_targets import paired_config, session
from campaign_e0 import (
    capture_context,
    evaluate_bundle,
    expected_cases,
    load_policy,
    pack,
    snapshot_live,
)
from d3_pilot import preflight
from deployment_evidence import check_package, read_package
from deployment_topology import OVERLAY, load_config
from two_cluster_deployment import architecture, kube

CONFIG = ROOT / "config/deployments/azure/d3.json"
COLLECTORS = {
    "route": (
        "two_cluster_rehearsal.py",
        ["--contracts", "--assurance", "--interrupt-clock-probe", "--coverage-commands", "30"],
    ),
    "recovery": ("recovery_case.py", []),
    "faults": ("fault_case.py", []),
    "traffic": ("traffic_case.py", []),
    "e2": ("two_cluster_e2.py", []),
    "command_negatives": ("two_cluster_command_negatives.py", []),
    "state": ("two_cluster_state.py", []),
    "inspection": ("two_cluster_inspection.py", []),
    "operations": ("two_cluster_operations.py", []),
}


class CollectorFailed(ValueError):
    """The child exited with a nonpassing verdict; cleanup must be checked separately."""


def collection_request(campaign):
    """Build the E0 prerequisite request without requiring calibrated E1/E2 load rates."""
    result = {
        "schema_version": "1.0",
        "scope": "azure_formal",
        "purpose": "azure_d3_e0_collection",
        "bindings": campaign["bindings"],
        "config_sha256": digest(campaign),
        "e0_policy": campaign.get("e0_policy"),
        "mandatory_e0_cases": campaign.get("mandatory_e0_cases"),
    }
    result["request_sha256"] = digest(result)
    return result


def validate(request, config):
    if (
        request.get("schema_version") != "1.0"
        or request.get("scope") != "azure_formal"
        or request.get("bindings") != BINDINGS
    ):
        raise ValueError("An explicit Azure D3 campaign request is required")
    if digest({k: v for k, v in request.items() if k != "request_sha256"}) != request.get(
        "request_sha256"
    ):
        raise ValueError("Request integrity mismatch")
    policy = load_policy(request.get("e0_policy"))
    if request.get("mandatory_e0_cases") != expected_cases(policy):
        raise ValueError("The complete pinned E0 expected-verdict map is required")
    if config["scenario"] != "D3" or config["bindings"] != BINDINGS:
        raise ValueError("Only the reviewed D3 topology is supported")
    return policy


def mapped_architecture(config):
    paired = paired_config(config)
    manifest = architecture(paired)
    manifest.update(
        id="paper1-azure-d3", scope="Selected D3 Azure VM deployment; bounded E0 capture"
    )
    manifest["security"]["setup"] = "scripts/scenario_deployment.py"
    manifest["security"]["limits"] = [
        "Cross-cluster brokers use verified TLS over the scoped WireGuard overlay; in-cluster broker listeners use the declared trusted-network boundary."
    ]
    placement = manifest["placement"]
    placement.update(
        status="selected_azure_d3",
        physical_host_separation="azure_vms_no_physical_host_guarantee",
        note="Separate k3s clusters and VM nodes in one Azure region; no independent-provider or physical-edge claim.",
    )
    baseline = read(ROOT / "config/architecture/local-control.json")
    originals = {c["id"]: c for c in baseline["components"]}
    bindings = placement["bindings"]["components"]
    for component in manifest["components"]:
        if component["id"] in {"prometheus", "grafana", "kube-state-metrics"}:
            component.update(copy.deepcopy(originals[component["id"]]))
            component.pop("availability", None)
            bindings[component["id"]] = copy.deepcopy(BINDINGS["cloud"])
        component["sources"] = [
            "scripts/scenario_deployment.py" if p == "scripts/two_cluster_deployment.py" else p
            for p in component.get("sources", [])
        ]
    for name in ("prometheus", "kube-state-metrics"):
        component = copy.deepcopy(originals[name])
        component["id"] = "edge-" + name
        manifest["components"].append(component)
        bindings[component["id"]] = {**BINDINGS["edge"], "service": name}
    placement["component_hosts"] = {
        c["id"]: [bindings.get(c["id"], BINDINGS["edge"])["context"]]
        for c in manifest["components"]
        if "deployment" in c
    }
    return manifest


def make_plan(request, config, output, native_run):
    policy = validate(request, config)
    return {
        "schema_version": "1.0",
        "scope": "azure_d3_e0",
        "status": "not_executed",
        "bindings": config["bindings"],
        "provisions_resources": False,
        "mandatory_cases": len(policy["cases"]),
        "steps": [
            {
                "package": key,
                "script": script,
                "flags": flags,
                "output": str(output / key / "capture"),
            }
            for key, (script, flags) in COLLECTORS.items()
        ],
        "native_prerequisite": str(native_run / "evidence.json"),
        "note": "Native E2 evidence is an isolated protocol fixture input, not Azure deployment evidence. Collection mutates only the existing D3 research fixture and requires --execute on its prepared Linux driver.",
    }


def replica_state(config):
    return {
        zone: {
            d["metadata"]["name"]: d["spec"].get("replicas", 1)
            for d in json.loads(kube(binding, "get", "deployments", "-o", "json"))["items"]
        }
        for zone, binding in config["bindings"].items()
    }


def run_child(script, arguments, directory, seconds, grace=120):
    cancel = directory / "cancel"
    command = [
        sys.executable,
        str(ROOT / "scripts/study_child.py"),
        "--cancel",
        str(cancel),
        str(ROOT / "scripts" / script),
        *arguments,
    ]
    with (
        (directory / "stdout.log").open("wb") as stdout,
        (directory / "stderr.log").open("wb") as stderr,
    ):
        process = subprocess.Popen(command, cwd=ROOT, stdout=stdout, stderr=stderr, shell=False)
        interrupted = False
        try:
            code = process.wait(timeout=seconds)
        except (subprocess.TimeoutExpired, KeyboardInterrupt) as error:
            interrupted = isinstance(error, KeyboardInterrupt)
            cancel.touch()
            try:
                code = process.wait(timeout=grace)
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                write(
                    directory / "process.json",
                    {"pid": process.pid, "exited": False, "cleanup_confirmed": False},
                )
                raise CleanupUnconfirmed(
                    "Collector is still active; retain deployment lock and inspect private logs"
                ) from None
            write(
                directory / "process.json",
                {"pid": process.pid, "exited": True, "returncode": code, "cancel_requested": True},
            )
            if interrupted:
                raise KeyboardInterrupt from None
            raise TimeoutError("Collector exceeded its time allowance") from None
    write(directory / "process.json", {"exited": True, "returncode": code})
    if code != 0:
        raise CollectorFailed("Collector failed; inspect retained private logs")


def cleanup_receipt(name, report):
    if name == "route":
        return report.get("restored") is True
    data = report.get({"command_negatives": "negatives", "faults": "faults"}.get(name, name), {})
    if name == "recovery":
        return data.get("two_cluster", {}).get("restored") is True
    return data.get("restored") is True and (
        name != "faults" or data.get("two_cluster", {}).get("restored") is True
    )


def collect_one(
    name, request, config, paired, manifest, output, session_path, native_run, remaining
):
    from azure_capture import park_plant

    folder = output / name
    folder.mkdir(mode=0o700)
    write(folder / "deployment.json", paired)
    write(folder / "architecture.json", manifest)
    capture = folder / "capture"
    bracket = folder / "brackets"
    bracket.mkdir(mode=0o700)
    script, flags = COLLECTORS[name]
    argv = [
        "--deployment",
        str(folder),
        "--azure-session",
        str(session_path),
        "--capture-output",
        str(capture),
        "--execute",
        *flags,
    ]
    if name == "e2":
        argv += ["--native-run", str(native_run)]
    counts = replica_state(config)
    active = False
    try:
        with capture_context(request, bracket) as context:
            try:
                run_child(script, argv, folder, remaining)
            except CollectorFailed:
                # Preserve the failed/unknown raw verdict and continue only after
                # independent parking, replica and capture-identity checks pass.
                if not (capture / "report.json").is_file():
                    raise
            except CleanupUnconfirmed:
                active = True
                raise
            finally:
                if not active:
                    (folder / "park").mkdir(mode=0o700)
                    park_plant(request, folder / "park")
            context["cleanup_confirmed"] = (
                cleanup_receipt(name, read(capture / "report.json"))
                and replica_state(config) == counts
            )
            if not context["cleanup_confirmed"]:
                raise CleanupUnconfirmed("Collector restoration was not confirmed")
    finally:
        # These are original brackets recorded around this child, never synthesized/backfilled.
        if capture.is_dir():
            for filename in ("capture-start.json", "capture-end.json", "capture-context.json"):
                if (bracket / filename).is_file():
                    shutil.copyfile(bracket / filename, capture / filename)
    if read(capture / "capture-context.json")["completed"] is not True:
        raise ValueError("Deployment changed during collection")
    package, _ = read_package(capture)
    checks, _ = check_package(package, manifest, expected_config=paired["config"])
    write(folder / "recomputed.json", {"checks": checks, "errors": package["errors"]})
    # Package errors remain in recomputed.json and the final evaluator. They
    # must not be confused with an active process or unsafe restoration.
    return capture


def execute(
    request, config_path, state_dir, driver_prefix, native_run, output, lock_directory, maximum
):
    if not math.isfinite(maximum) or not 1 <= maximum <= 18000:
        raise ValueError("Use a finite collector allowance of at most five hours")
    if output.exists() or ROOT.resolve() in output.resolve().parents:
        raise ValueError("Use a fresh private output outside the checkout")
    if (
        ROOT.resolve() == lock_directory.resolve()
        or ROOT.resolve() in lock_directory.resolve().parents
    ):
        raise ValueError("Use the campaign deployment lock directory outside the checkout")
    config = load_config(config_path)
    plan = make_plan(request, config, output, native_run)
    from e2_native import evaluate as evaluate_native

    native = read(native_run / "evidence.json")
    if evaluate_native(native)["native_case"] != "pass" or not native.get(
        "source_addition_requested"
    ):
        raise ValueError(
            "Current passing native E2/source-addition evidence is required before collection"
        )
    output.parent.mkdir(parents=True, exist_ok=True)
    output.mkdir(mode=0o700)
    session_path = output / "session.json"
    session_path.touch(mode=0o600)
    write(
        session_path,
        {
            "schema_version": "1.0",
            "scope": "azure_d3_e0",
            "config": str(config_path.resolve()),
            "state_dir": str(state_dir.resolve()),
            "driver_prefix": str(driver_prefix.resolve()),
        },
    )
    config, _ = session(session_path)
    # Use the same lock key/location as the campaign runner; no concurrent fault/performance runs.
    lock_directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock = lock_directory / (digest(BINDINGS) + ".lock")
    descriptor = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(descriptor)
    write(lock, {"pid": os.getpid(), "output": str(output), "scope": "azure_d3_e0"})
    clean = False
    started = time.monotonic()
    report = {
        "scope": "azure_d3_e0",
        "status": "incomplete",
        "packages": {},
        "cleanup_confirmed": False,
    }
    try:
        write(output / "plan.json", plan)
        write(output / "request.json", request)
        preflight({**config, "scope": "azure_d3_e0"})
        baseline = snapshot_live(request)
        write(output / "snapshot.json", baseline)
        paired = {
            "config": paired_config(config),
            "scope": "azure_d3_e0",
            "nodes": {z: OVERLAY[z + "-control"] for z in BINDINGS},
            "deployment_fingerprint": digest(baseline["identity"]),
        }
        manifest = mapped_architecture(config)
        # Park/drain through the existing protected command path, never purge queues/journals.
        from azure_capture import park_plant

        clean = False
        (output / "initial-park").mkdir(mode=0o700)
        park_plant(request, output / "initial-park")
        clean = True
        for name in COLLECTORS:
            remaining = maximum - (time.monotonic() - started)
            if remaining <= 0:
                raise TimeoutError("E0 collector session allowance exhausted")
            print("[azure-e0] collecting " + name, flush=True)
            clean = False
            capture = collect_one(
                name, request, config, paired, manifest, output, session_path, native_run, remaining
            )
            clean = True
            report["packages"][name] = str(capture)
            write(output / "collection.json", report)
        index = {
            "deployment_snapshot": str(output / "snapshot.json"),
            "packages": report["packages"],
        }
        write(output / "index.json", index)
        pack(index, output / "bundle")
        verdict = evaluate_bundle(output / "bundle", request, snapshot_live(request))
        write(output / "evaluation.json", verdict)
        report["status"] = "ready" if verdict["ready"] else "evidence_incomplete"
        report["ready"] = verdict["ready"]
        return report
    finally:
        report["cleanup_confirmed"] = clean
        report["elapsed_s"] = time.monotonic() - started
        write(output / "collection.json", report)
        if clean:
            lock.unlink()
        else:
            report["lock_retained"] = True
            write(output / "collection.json", report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "collect"))
    parser.add_argument(
        "--request",
        type=Path,
        help="Optional existing campaign request; otherwise build an E0-only prerequisite request",
    )
    parser.add_argument("--config", type=Path, default=CONFIG)
    parser.add_argument("--state-dir", type=Path)
    parser.add_argument("--driver-prefix", type=Path)
    parser.add_argument("--native-run", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--campaign-config",
        type=Path,
        default=ROOT / "config/experiments/azure-campaign-d3.example.json",
    )
    parser.add_argument("--max-seconds", type=float, default=14400)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    campaign = read(args.campaign_config)
    request = read(args.request) if args.request else collection_request(campaign)
    config = load_config(args.config)
    plan = make_plan(request, config, args.output, args.native_run)
    if args.action == "plan" or not args.execute:
        print(json.dumps(plan, indent=2))
        return
    if args.state_dir is None or args.driver_prefix is None:
        parser.error("Collection requires --state-dir and --driver-prefix")
    if digest(campaign) != request.get("config_sha256") or campaign.get("bindings") != BINDINGS:
        parser.error("Request must match the selected campaign configuration and lock")
    if args.max_seconds > campaign["max_session_s"]:
        parser.error("Collector allowance exceeds the campaign session limit")
    result = execute(
        request,
        args.config,
        args.state_dir,
        args.driver_prefix,
        args.native_run,
        args.output.resolve(),
        Path(campaign["lock_directory"]).resolve(),
        args.max_seconds,
    )
    print(json.dumps(result, indent=2))
    if not result.get("ready"):
        raise SystemExit(2)


if __name__ == "__main__":
    main()

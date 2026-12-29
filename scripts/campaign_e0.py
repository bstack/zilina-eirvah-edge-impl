"""Read-only C01-C13 campaign evidence provider. Never executes fault experiments."""

from __future__ import annotations

import argparse
import copy
import json
import re
from collections import Counter
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath

import yaml
from azure_campaign import BINDINGS, ROOT, digest, file_hash, pinned_file, read, write
from conformance import check_bindings, check_structure
from deployment_evidence import check_package, read_package
from e0_capture import Cluster

POLICY = ROOT / "config/architecture/campaign-e0.json"
REFERENCE = ROOT / "config/architecture/conformance-reference-v2.2.json"
POLICIES = ROOT / "deploy/k3s/base/actuation-event-validator/actuation-policy.yaml"


def instant(value):
    at = datetime.fromisoformat(value)
    if at.tzinfo is None:
        raise ValueError("Evidence capture time must include a timezone")
    return at


def safe(root, relative):
    if not isinstance(relative, str) or "\\" in relative or ":" in relative:
        raise ValueError("Evidence paths must be relative POSIX paths")
    path = PurePosixPath(relative)
    if path.is_absolute() or not path.parts or any(p in {".", ".."} for p in path.parts):
        raise ValueError("Unsafe evidence path")
    selected = root.joinpath(*path.parts)
    if root.resolve() not in selected.resolve().parents or any(
        p.is_symlink() or getattr(p, "is_junction", lambda: False)()
        for p in (selected, *selected.parents)
    ):
        raise ValueError("Evidence path escapes its bundle")
    return selected


def load_policy(spec=None):
    policy = read(pinned_file(spec) if spec else POLICY)
    if policy["schema_version"] != "1.0" or set(policy["packages"]) != {
        "route",
        "recovery",
        "faults",
        "traffic",
        "e2",
        "command_negatives",
        "state",
        "inspection",
        "operations",
    }:
        raise ValueError("Unsupported E0 policy")
    identifiers = [case["id"] for case in policy["cases"]]
    if len(identifiers) != len(set(identifiers)) or {i.split(".")[0] for i in identifiers} != {
        f"C{i:02d}" for i in range(1, 14)
    }:
        raise ValueError("Incomplete/duplicate mandatory E0 inventory")
    for case in policy["cases"]:
        if not re.fullmatch(r"C\d{2}\.[A-Za-z0-9_.-]+", case["id"]):
            raise ValueError("Invalid E0 case identity")
        if (
            case["expected"] not in {"pass", "fail"}
            or type(case["minimum_instances"]) is not int
            or case["minimum_instances"] < 1
        ):
            raise ValueError("Invalid E0 expectation")
        if case["source"] not in {*policy["packages"], "static", "core", "negative"}:
            raise ValueError("Unknown E0 evidence source")
    if type(policy["maximum_age_s"]) is not int or not 0 < policy["maximum_age_s"] <= 86400:
        raise ValueError("Evidence freshness must be bounded and explicit")
    return policy


def expected_cases(policy):
    return {case["id"]: case["expected"] for case in policy["cases"]}


def stable_spec(spec):
    value = copy.deepcopy(spec)
    value.pop("replicas", None)
    annotations = value.get("template", {}).get("metadata", {}).get("annotations", {})
    annotations.pop("kubectl.kubernetes.io/restartedAt", None)
    if not annotations:
        value.get("template", {}).get("metadata", {}).pop("annotations", None)
    return value


def snapshot_live(request):
    """Record stable deployment identity; transient pod/process histories remain in raw captures."""
    identity = {}
    for zone, binding in request["bindings"].items():
        cluster = Cluster(**binding)
        namespace = read_json(cluster, "namespace", binding["namespace"])
        nodes = read_json(cluster, "nodes")["items"]
        deployments = read_json(cluster, "deployments")["items"]
        configs = read_json(cluster, "configmaps")["items"]
        secrets = read_json(cluster, "secrets")["items"]
        claims = read_json(cluster, "pvc")["items"]
        templates = {d["metadata"]["name"]: digest(stable_spec(d["spec"])) for d in deployments}
        identity[zone] = {
            "binding": binding,
            "namespace_uid": namespace["metadata"]["uid"],
            "nodes": {
                n["metadata"]["uid"]: {
                    "name": n["metadata"]["name"],
                    "runtime": n["status"]["nodeInfo"],
                }
                for n in nodes
            },
            "deployment_specs": templates,
            "configuration": {
                c["metadata"]["name"]: digest(
                    {"data": c.get("data", {}), "binaryData": c.get("binaryData", {})}
                )
                for c in configs
                if c["metadata"]["name"] != "kube-root-ca.crt"
            },
            "secret_versions": {
                s["metadata"]["name"]: {
                    "uid": s["metadata"]["uid"],
                    "version": s["metadata"]["resourceVersion"],
                }
                for s in secrets
                if s.get("type") != "kubernetes.io/service-account-token"
            },
            "journals": {
                p["metadata"]["name"]: {
                    "uid": p["metadata"]["uid"],
                    "volume": p["spec"].get("volumeName"),
                    "phase": p.get("status", {}).get("phase"),
                }
                for p in claims
            },
        }
    return {
        "schema_version": "1.0",
        "scope": "azure_d3_e0",
        "bindings": request["bindings"],
        "identity": identity,
        "captured_at": datetime.now(UTC).isoformat(),
    }


def read_json(cluster, *args):
    return json.loads(cluster.run("get", *args, "-o", "json"))


def static_checks(manifest, reference):
    policies = yaml.safe_load(POLICIES.read_text())["policies"]
    return check_structure(manifest, reference) + check_bindings(manifest, reference, policies)


def core_checks(package, reference):
    from conformance import evaluate

    report = evaluate(
        package["manifest"],
        reference,
        records=package["records"],
        policies=yaml.safe_load(POLICIES.read_text())["policies"],
        collection_errors=package["errors"],
        commands=package["commands"],
        deployment_evidence=package,
    )
    return [check for rule in report["rules"] for check in rule["checks"]]


def negative_checks(name, manifest, reference):
    changed = copy.deepcopy(manifest)
    if name == "missing_endpoint":
        changed["edges"][0]["target"] = "absent-vertex"
    elif name == "wrong_contract_kind":
        changed["contracts"][0]["kind"] = "invalid_contract_kind"
    elif name == "missing_route":
        changed["required_routes"] = []
    elif name == "direct_bypass":
        changed["edges"].append(
            {
                "id": "e0-bypass",
                "source": "manual-decision",
                "target": "s7-physical",
                "flow": "command",
                "contract": "native-write",
                "channels": ["s7-write"],
            }
        )
    elif name == "empty_placement":
        changed["placement"]["component_hosts"]["actuation-signal-publisher"] = []
    else:
        raise ValueError("Unregistered negative control")
    return check_structure(changed, reference)


def verify_inventory(root, bundle):
    entries = bundle["files"]
    paths = [entry["path"] for entry in entries]
    if len(paths) != len(set(paths)) or not entries or len(entries) > 10000:
        raise ValueError("Missing/duplicate/oversized E0 file inventory")
    if sum(entry["bytes"] for entry in entries) > 256 * 1024 * 1024:
        raise ValueError("E0 bundle exceeds the reviewed memory allowance")
    for entry in entries:
        path = safe(root, entry["path"])
        if (
            not path.is_file()
            or path.stat().st_size != entry["bytes"]
            or file_hash(path) != entry["sha256"]
        ):
            raise ValueError("E0 input bytes missing or changed")
    actual = set()
    for path in root.rglob("*"):
        if path.is_symlink() or getattr(path, "is_junction", lambda: False)():
            raise ValueError("Linked E0 evidence is not supported")
        if path.is_file() and path != root / "bundle.json":
            actual.add(path.relative_to(root).as_posix())
    if actual != set(paths):
        raise ValueError("Uninventoried E0 inputs")
    return set(paths)


def evaluate_bundle(root, request, live, *, policy=None, now=None):
    """Recompute each package separately. A saved summary never establishes a verdict."""
    policy = load_policy() if policy is None else policy
    now = datetime.now(UTC) if now is None else now
    report = {
        "schema_version": "1.0",
        "scope": "selected_campaign_e0",
        "request_sha256": request["request_sha256"],
        "evaluated_at": now.isoformat(),
        "deployment_fingerprint": digest(live["identity"]),
        "policy_sha256": digest(policy),
        "cases": [],
        "errors": [],
        "packages": {},
    }
    checks = {}
    try:
        if request.get("scope") != "azure_formal" or request.get("bindings") != BINDINGS:
            raise ValueError("E0 qualification is restricted to the selected Azure D3 bindings")
        bundle = read(root / "bundle.json")
        files = verify_inventory(root, bundle)
        if bundle["schema_version"] != "1.0" or bundle["scope"] != "azure_d3_e0":
            raise ValueError("Local/historical evidence cannot qualify an Azure campaign")
        if bundle["reference_sha256"] != file_hash(REFERENCE) or bundle["policy_sha256"] != digest(
            policy
        ):
            raise ValueError("E0 reference or obligation inventory revision mismatch")
        snapshot_path = safe(root, bundle["deployment_snapshot"])
        snapshot = read(snapshot_path)
        if (
            bundle["deployment_snapshot"] not in files
            or snapshot["scope"] != "azure_d3_e0"
            or snapshot["bindings"] != request["bindings"]
            or snapshot["identity"] != live["identity"]
        ):
            raise ValueError("E0 evidence belongs to a different deployment/configuration")
        if set(bundle["packages"]) != set(policy["packages"]):
            raise ValueError("Mandatory E0 package set incomplete")
        reference = read(REFERENCE)
        common_manifest = None
        for name, spec in bundle["packages"].items():
            selected = safe(root, spec["path"])
            if not selected.is_dir():
                raise ValueError("Missing raw E0 package")
            context_path = selected / "capture-context.json"
            if context_path.relative_to(root).as_posix() not in files:
                raise ValueError("Capture-time provenance missing")
            context = read(context_path)
            started, ended = instant(context["started_at"]), instant(context["ended_at"])
            if (
                context["scope"] != "azure_d3_e0"
                or context["bindings"] != request["bindings"]
                or context["deployment_fingerprint"] != report["deployment_fingerprint"]
            ):
                raise ValueError("Capture provenance does not match the live deployment")
            if (
                ended < started
                or ended > now
                or (now - started).total_seconds() > policy["maximum_age_s"]
            ):
                raise ValueError("E0 capture is stale, future-dated or interrupted")
            for bracket in ("capture-start.json", "capture-end.json"):
                if (selected / bracket).relative_to(root).as_posix() not in files:
                    raise ValueError("Original capture brackets are missing")
            capture_start = read(selected / "capture-start.json")
            capture_end = read(selected / "capture-end.json")
            if (
                digest(capture_start["snapshot"]["identity"]) != report["deployment_fingerprint"]
                or digest(capture_end["identity"]) != report["deployment_fingerprint"]
            ):
                raise ValueError("Capture deployment changed across its brackets")
            if (
                not instant(capture_start["snapshot"]["captured_at"])
                <= started
                <= instant(capture_end["captured_at"])
                <= ended
            ):
                raise ValueError("Capture timestamps do not fit their original brackets")
            if context.get("completed") is not True or context.get("cleanup_confirmed") is not True:
                raise ValueError("E0 capture/cleanup remains incomplete")
            package, dependencies = read_package(selected)
            if package["errors"]:
                raise ValueError("Incomplete raw E0 package")
            for dependency in dependencies:
                in_config = ROOT / "config" in dependency.parents
                in_bundle = root.resolve() in dependency.resolve().parents
                if not in_config and (
                    not in_bundle or dependency.relative_to(root).as_posix() not in files
                ):
                    raise ValueError("E0 evaluator dependency escapes the retained bundle")
            if common_manifest is not None and package["manifest"] != common_manifest:
                raise ValueError("E0 packages declare different architectures")
            common_manifest = package["manifest"]
            deployment = package["deployment"]
            expected_config = deployment["config"]
            if any(
                {k: expected_config[zone][k] for k in ("context", "namespace")} != binding
                for zone, binding in request["bindings"].items()
            ):
                raise ValueError("Raw capture targets differ from the selected deployment")
            kind = package["run"].get("kind", "two_cluster_rehearsal")
            if kind != policy["packages"][name]["kind"]:
                raise ValueError("E0 package kind mismatch")
            found, _ = check_package(package, package["manifest"], expected_config=expected_config)
            checks[name] = found
            report["packages"][name] = {
                "kind": kind,
                "started_at": context["started_at"],
                "ended_at": context["ended_at"],
                "path": spec["path"],
                "checks": found,
            }
            if name == "route":
                checks["static"] = static_checks(package["manifest"], reference)
                checks["core"] = core_checks(package, reference)
                for case in policy["cases"]:
                    if case["source"] == "negative":
                        checks[case["id"]] = negative_checks(
                            case["mutation"], package["manifest"], reference
                        )
        report["bundle_sha256"] = file_hash(root / "bundle.json")
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as error:
        report["errors"].append(str(error))
    for case in policy["cases"]:
        source = case["id"] if case["source"] == "negative" else case["source"]
        matched = [check for check in checks.get(source, []) if check["check"] == case["check"]]
        if (
            report["errors"]
            or len(matched) < case["minimum_instances"]
            or any(c.get("execution") != "executed" for c in matched)
        ):
            observed = "unknown"
        else:
            statuses = {c["status"] for c in matched}
            observed = (
                "fail"
                if "fail" in statuses
                else "unknown"
                if "unknown" in statuses or not statuses
                else "pass"
            )
        report["cases"].append(
            {
                "id": case["id"],
                "expected": case["expected"],
                "observed": observed,
                "source": case["source"],
                "instances": len(matched),
                "minimum_instances": case["minimum_instances"],
                "scope": "offline_counterexample_detection"
                if case["source"] == "negative"
                else "separately_scoped_raw_capture",
            }
        )
    report["ready"] = not report["errors"] and all(
        row["observed"] == row["expected"] for row in report["cases"]
    )
    report["counts"] = dict(Counter(row["observed"] for row in report["cases"]))
    return report


def provide(request, output, live):
    spec = request.get("e0_policy")
    policy = load_policy(spec)
    if request.get("mandatory_e0_cases") != expected_cases(policy):
        raise ValueError("Campaign mandatory E0 map differs from the pinned policy")
    source = request.get("adapter_options", {}).get("e0_bundle")
    if not source:
        raise ValueError("Select the private retained E0 bundle")
    root = Path(source).resolve()
    if (
        root == output.resolve()
        or root in output.resolve().parents
        or output.resolve() in root.parents
    ):
        raise ValueError("Input evidence and preflight output must be separate")
    bundle = read(root / "bundle.json")
    verify_inventory(root, bundle)
    destination = output / "e0"
    destination.mkdir(mode=0o700, exist_ok=False)
    retained = destination / "source"
    retained.mkdir(mode=0o700)
    for relative in ["bundle.json", *[f["path"] for f in bundle["files"]]]:
        path = safe(root, relative)
        target = retained / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(path.read_bytes())
    # Evaluate the retained copy: a source changing during copying cannot establish readiness.
    report = evaluate_bundle(retained, request, live, policy=policy)
    write(destination / "live-snapshot.json", live)
    write(destination / "policy.json", policy)
    write(destination / "report.json", report)
    rows = []
    for case in report["cases"]:
        relative = "e0/proofs/" + case["id"] + ".json"
        target = output / relative
        target.parent.mkdir(mode=0o700, exist_ok=True)
        proof = {
            "schema_version": "1.0",
            "case_id": case["id"],
            "expected": case["expected"],
            "observed": case["observed"],
            "request_sha256": request["request_sha256"],
            "policy_sha256": report["policy_sha256"],
            "deployment_fingerprint": report["deployment_fingerprint"],
            "evaluation": "e0/report.json",
            "source_bundle": "e0/source/bundle.json",
            "source_capture": "route"
            if case["source"] in {"static", "core", "negative"}
            else case["source"],
            "source_kind": case["source"],
            "instances": case["instances"],
        }
        write(target, proof)
        rows.append({**case, "evidence_path": relative, "evidence_sha256": file_hash(target)})
    return {
        "ready": report["ready"],
        "e0_cases": rows,
        "e0_report_path": "e0/report.json",
        "e0_status": "recomputed",
    }


@contextmanager
def capture_context(request, directory):
    """For collectors: record real bracketing identity, times and actual cleanup, never backfill."""
    path = directory / "capture-context.json"
    if (
        path.exists()
        or (directory / "capture-start.json").exists()
        or (directory / "report.json").exists()
    ):
        raise ValueError("Cannot relabel an existing capture")
    before = snapshot_live(request)
    started = datetime.now(UTC).isoformat()
    write(directory / "capture-start.json", {"snapshot": before, "started_at": started})
    state = {"cleanup_confirmed": False}
    completed = False
    try:
        yield state
        completed = True
    finally:
        after = snapshot_live(request)
        context = {
            "schema_version": "1.0",
            "scope": "azure_d3_e0",
            "bindings": request["bindings"],
            "started_at": started,
            "ended_at": datetime.now(UTC).isoformat(),
            "deployment_fingerprint": digest(before["identity"]),
            "completed": completed and before["identity"] == after["identity"],
            "cleanup_confirmed": state.get("cleanup_confirmed") is True,
        }
        write(path, context)
        write(directory / "capture-end.json", after)


def pack(index, output):
    """Copy explicit raw inputs plus capture-time contexts. Never invent missing provenance."""
    if output.exists():
        raise ValueError("Bundle destination must be fresh")
    policy = load_policy()
    if set(index["packages"]) != set(policy["packages"]):
        raise ValueError("Supply every mandatory E0 package")
    snapshot = read(Path(index["deployment_snapshot"]))
    if snapshot.get("scope") != "azure_d3_e0":
        raise ValueError("An Azure capture-time snapshot is required")
    output.mkdir(mode=0o700, parents=True)
    write(output / "snapshot.json", snapshot)
    packages = {}
    for name, value in index["packages"].items():
        source = Path(value).resolve()
        report = source / "report.json"
        context = source / "capture-context.json"
        if not context.is_file():
            raise ValueError(
                "Legacy captures without bracketing provenance cannot be repackaged as Azure"
            )
        destination = output / name / "capture"
        destination.mkdir(parents=True)
        for filename, target in (
            (report, destination / "report.json"),
            (context, destination / "capture-context.json"),
            (source.parent / "deployment.json", destination.parent / "deployment.json"),
            (source.parent / "architecture.json", destination.parent / "architecture.json"),
        ):
            if filename.is_symlink() or any(p.is_symlink() for p in filename.parents):
                raise ValueError("Linked raw evidence is not supported")
            target.write_bytes(filename.read_bytes())
        for name_in_capture in ("capture-start.json", "capture-end.json"):
            original = source / name_in_capture
            if original.is_symlink():
                raise ValueError("Linked capture brackets are not supported")
            (destination / name_in_capture).write_bytes(original.read_bytes())
        if (source / "native-input.json").exists():
            (destination / "native-input.json").write_bytes(
                (source / "native-input.json").read_bytes()
            )
        packages[name] = {"path": destination.relative_to(output).as_posix()}
    files = [
        {
            "path": p.relative_to(output).as_posix(),
            "sha256": file_hash(p),
            "bytes": p.stat().st_size,
        }
        for p in sorted(output.rglob("*"))
        if p.is_file()
    ]
    write(
        output / "bundle.json",
        {
            "schema_version": "1.0",
            "scope": "azure_d3_e0",
            "reference_sha256": file_hash(REFERENCE),
            "policy_sha256": digest(policy),
            "deployment_snapshot": "snapshot.json",
            "packages": packages,
            "files": files,
        },
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("pack", "evaluate"))
    parser.add_argument("--index", type=Path)
    parser.add_argument("--bundle", type=Path)
    parser.add_argument("--request", type=Path)
    parser.add_argument("--snapshot", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.command == "pack":
        if args.index is None:
            parser.error("pack requires --index")
        pack(read(args.index), args.output)
        return 0
    if args.bundle is None or args.request is None or args.snapshot is None:
        parser.error("evaluate requires --bundle, --request and --snapshot")
    if args.output.exists():
        raise ValueError("Evaluation output must be fresh")
    args.output.mkdir(mode=0o700, parents=True)
    report = evaluate_bundle(args.bundle, read(args.request), read(args.snapshot))
    write(args.output / "report.json", report)
    print(
        json.dumps(
            {"ready": report["ready"], "counts": report["counts"], "errors": report["errors"]},
            indent=2,
        )
    )
    return 0 if report["ready"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

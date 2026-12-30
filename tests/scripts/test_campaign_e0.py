from __future__ import annotations

import copy
from datetime import UTC, datetime, timedelta

import pytest
from azure_campaign import (
    BINDINGS,
    DEFAULT_PROFILE,
    ROOT,
    digest,
    file_hash,
    make_plan,
    read,
    request_for,
    write,
)
from campaign_e0 import (
    POLICY,
    REFERENCE,
    capture_context,
    evaluate_bundle,
    expected_cases,
    load_policy,
    negative_checks,
    pack,
    provide,
    safe,
    static_checks,
)


def inventory(root):
    bundle = read(root / "bundle.json")
    bundle["files"] = [
        {"path": p.relative_to(root).as_posix(), "sha256": file_hash(p), "bytes": p.stat().st_size}
        for p in sorted(root.rglob("*"))
        if p.is_file() and p != root / "bundle.json"
    ]
    write(root / "bundle.json", bundle)


@pytest.fixture
def evidence(tmp_path, monkeypatch):
    policy = load_policy()
    now = datetime.now(UTC)
    root = tmp_path / "bundle"
    root.mkdir()
    snapshot = {
        "schema_version": "1.0",
        "scope": "azure_d3_e0",
        "bindings": copy.deepcopy(BINDINGS),
        "identity": {
            "edge": {"namespace_uid": "edge-test"},
            "cloud": {"namespace_uid": "cloud-test"},
        },
        "captured_at": (now - timedelta(seconds=60)).isoformat(),
    }
    live = copy.deepcopy(snapshot)
    live["captured_at"] = now.isoformat()
    write(root / "snapshot.json", snapshot)
    packages = {}
    graph = read(ROOT / "config/architecture/local-control.json")
    for name, spec in policy["packages"].items():
        selected = root / name / "capture"
        selected.mkdir(parents=True)
        controls = {}
        for case in policy["cases"]:
            if case["source"] == name or (name == "route" and case["source"] == "core"):
                controls[case["check"]] = [
                    {"sent": 1, "received": 1, "contiguous": True}
                    for _ in range(case["minimum_instances"])
                ]
        write(
            selected / "report.json",
            {"kind": spec["kind"], "raw_controls": controls, "checks": [{"status": "pass"}]},
        )
        write(selected.parent / "architecture.json", graph)
        write(
            selected.parent / "deployment.json",
            {"config": {"edge": BINDINGS["edge"], "cloud": BINDINGS["cloud"]}},
        )
        context = {
            "schema_version": "1.0",
            "scope": "azure_d3_e0",
            "bindings": copy.deepcopy(BINDINGS),
            "deployment_fingerprint": digest(live["identity"]),
            "started_at": (now - timedelta(seconds=50)).isoformat(),
            "ended_at": (now - timedelta(seconds=10)).isoformat(),
            "completed": True,
            "cleanup_confirmed": True,
        }
        write(selected / "capture-context.json", context)
        write(
            selected / "capture-start.json",
            {"snapshot": snapshot, "started_at": context["started_at"]},
        )
        ended = copy.deepcopy(snapshot)
        ended["captured_at"] = (now - timedelta(seconds=20)).isoformat()
        write(selected / "capture-end.json", ended)
        packages[name] = {"path": selected.relative_to(root).as_posix()}
    write(
        root / "bundle.json",
        {
            "schema_version": "1.0",
            "scope": "azure_d3_e0",
            "reference_sha256": file_hash(REFERENCE),
            "policy_sha256": digest(policy),
            "deployment_snapshot": "snapshot.json",
            "packages": packages,
            "files": [],
        },
    )
    inventory(root)

    def package_reader(selected):
        return {
            "errors": [],
            "run": read(selected / "report.json"),
            "manifest": read(selected.parent / "architecture.json"),
            "deployment": read(selected.parent / "deployment.json"),
        }, [
            selected / "report.json",
            selected.parent / "architecture.json",
            selected.parent / "deployment.json",
        ]

    def oracle(package, manifest, *, expected_config=None):
        assert expected_config == package["deployment"]["config"]
        found = []
        for name, rows in package["run"]["raw_controls"].items():
            for row in rows:
                found.append(
                    {
                        "check": name,
                        "status": "pass"
                        if row["sent"] == row["received"] and row["contiguous"]
                        else "fail",
                        "execution": "executed",
                    }
                )
        return found, set()

    def static(*args):
        return [
            {"check": c["check"], "status": "pass", "execution": "executed"}
            for c in policy["cases"]
            if c["source"] == "static"
        ]

    def negative(name, *args):
        return [
            {"check": c["check"], "status": "fail", "execution": "executed"}
            for c in policy["cases"]
            if c.get("mutation") == name
        ]

    monkeypatch.setattr("campaign_e0.read_package", package_reader)
    monkeypatch.setattr("campaign_e0.check_package", oracle)
    monkeypatch.setattr(
        "campaign_e0.core_checks",
        lambda package, reference: oracle(
            package, package["manifest"], expected_config=package["deployment"]["config"]
        )[0],
    )
    monkeypatch.setattr("campaign_e0.static_checks", static)
    monkeypatch.setattr("campaign_e0.negative_checks", negative)
    request = {
        "scope": "azure_formal",
        "bindings": copy.deepcopy(BINDINGS),
        "request_sha256": "test-request",
        "e0_policy": {"path": POLICY.relative_to(ROOT).as_posix(), "sha256": file_hash(POLICY)},
        "mandatory_e0_cases": expected_cases(policy),
        "adapter_options": {"e0_bundle": str(root)},
    }
    return root, request, live, policy, now


def test_catalogue_explicitly_covers_every_family_and_negative_controls():
    policy = load_policy()

    cases = expected_cases(policy)

    assert len(cases) == 204
    assert {name.split(".")[0] for name in cases} == {f"C{i:02d}" for i in range(1, 14)}
    assert sum(value == "fail" for value in cases.values()) == 5
    assert (
        next(c for c in policy["cases"] if c["source"] == "core" and c["check"] == "C08.deadline")[
            "minimum_instances"
        ]
        == 30
    )


def test_complete_matching_raw_packages_pass_even_though_negative_verdicts_are_fail(evidence):
    root, request, live, policy, now = evidence

    result = evaluate_bundle(root, request, live, policy=policy, now=now)

    assert result["ready"] is True, result
    assert len(result["cases"]) == 204
    assert sum(c["observed"] == "fail" for c in result["cases"]) == 5
    assert all(c["observed"] == c["expected"] for c in result["cases"])
    assert len(result["packages"]) == 9


@pytest.mark.parametrize(
    "damage",
    [
        "missing-package",
        "changed-input",
        "stale",
        "future",
        "wrong-deployment",
        "wrong-reference",
        "local-scope",
        "wrong-target",
        "interrupted",
        "missing-brackets",
        "changed-mapping",
        "extra-file",
        "duplicate-inventory",
    ],
)
def test_incomplete_or_incompatible_evidence_stops_readiness(evidence, damage):
    root, request, live, policy, now = evidence
    selected = root / "state/capture/capture-context.json"
    context = read(selected)
    bundle = read(root / "bundle.json")
    if damage == "missing-package":
        del bundle["packages"]["state"]
    elif damage == "changed-input":
        (root / "state/capture/report.json").write_text("{}")
    elif damage == "stale":
        context["started_at"] = (now - timedelta(days=2)).isoformat()
    elif damage == "future":
        context["ended_at"] = (now + timedelta(days=1)).isoformat()
    elif damage == "wrong-deployment":
        live["identity"]["edge"]["namespace_uid"] = "new-deployment"
    elif damage == "wrong-reference":
        bundle["reference_sha256"] = "0" * 64
    elif damage == "local-scope":
        bundle["scope"] = "local_rehearsal"
    elif damage == "wrong-target":
        context["bindings"]["edge"]["context"] = "kind-local"
    elif damage == "interrupted":
        context["cleanup_confirmed"] = False
    elif damage == "missing-brackets":
        (root / "state/capture/capture-start.json").unlink()
    elif damage == "changed-mapping":
        bundle["policy_sha256"] = "0" * 64
    elif damage == "extra-file":
        (root / "unlisted.json").write_text("{}")
    else:
        bundle["files"].append(bundle["files"][0])
    write(selected, context)
    write(root / "bundle.json", bundle)
    if damage not in {"changed-input", "extra-file", "duplicate-inventory"}:
        inventory(root)

    result = evaluate_bundle(root, request, live, policy=policy, now=now)

    assert result["ready"] is False
    assert result["errors"]
    assert all(c["observed"] == "unknown" for c in result["cases"])


def test_pass_summary_cannot_hide_a_raw_control_failure(evidence):
    root, request, live, policy, now = evidence
    path = root / "route/capture/report.json"
    raw = read(path)
    selected = next(iter(raw["raw_controls"]))
    raw["raw_controls"][selected][0]["received"] = 0
    write(path, raw)
    inventory(root)

    result = evaluate_bundle(root, request, live, policy=policy, now=now)

    assert result["ready"] is False
    assert any(c["observed"] == "fail" and c["source"] == "route" for c in result["cases"])
    assert raw["checks"][0]["status"] == "pass"


def test_minimum_repeated_deadline_coverage_cannot_be_removed(evidence):
    root, request, live, policy, now = evidence
    path = root / "route/capture/report.json"
    raw = read(path)
    raw["raw_controls"]["C08.deadline"] = raw["raw_controls"]["C08.deadline"][:1]
    write(path, raw)
    inventory(root)

    result = evaluate_bundle(root, request, live, policy=policy, now=now)

    selected = next(c for c in result["cases"] if c["id"] == "C08.core.deadline")
    assert selected["observed"] == "unknown"
    assert selected["instances"] == 1
    assert result["ready"] is False


def test_preflight_copies_raw_evidence_and_creates_request_bound_proofs(evidence, tmp_path):
    root, request, live, policy, _ = evidence
    destination = tmp_path / "preflight"
    destination.mkdir()

    result = provide(request, destination, live)

    assert result["ready"] is True
    assert len(result["e0_cases"]) == 204
    assert (destination / "e0/source/route/capture/report.json").read_bytes() == (
        root / "route/capture/report.json"
    ).read_bytes()
    for row in result["e0_cases"]:
        path = destination / row["evidence_path"]
        assert file_hash(path) == row["evidence_sha256"]
        proof = read(path)
        assert proof["request_sha256"] == request["request_sha256"]
        assert proof["policy_sha256"] == digest(policy)


def test_missing_or_reduced_mandatory_map_is_rejected_before_copying(evidence, tmp_path):
    _, request, live, _, _ = evidence
    request["mandatory_e0_cases"].pop(next(iter(request["mandatory_e0_cases"])))

    with pytest.raises(ValueError, match="mandatory"):
        provide(request, tmp_path, live)

    assert not (tmp_path / "e0").exists()


@pytest.mark.parametrize("path", ["../outside", "/absolute", "C:/outside", "a\\b", "a/../../b"])
def test_unsafe_bundle_paths_are_rejected(tmp_path, path):
    with pytest.raises(ValueError):
        safe(tmp_path, path)


def test_real_structural_oracles_detect_registered_negative_controls():
    # This test executes the existing architecture evaluators, not the bundle-test stubs.
    graph = read(ROOT / "config/architecture/local-control.json")
    reference = read(REFERENCE)
    baseline = static_checks(graph, reference)
    assert all(
        c["status"] == "pass"
        for c in baseline
        if c["check"] not in {"C03.full_semantics", "C13.runtime_placement"}
    )

    observed = {
        case["mutation"]: negative_checks(case["mutation"], graph, reference)
        for case in load_policy()["cases"]
        if case["source"] == "negative"
    }

    for case in load_policy()["cases"]:
        if case["source"] == "negative":
            assert (
                next(c["status"] for c in observed[case["mutation"]] if c["check"] == case["check"])
                == "fail"
            )


def test_capture_context_cannot_be_added_to_an_existing_report(tmp_path):
    write(tmp_path / "report.json", {"status": "old"})

    with pytest.raises(ValueError, match="relabel"), capture_context({}, tmp_path):
        pytest.fail("must not stamp old evidence")


def test_pack_copies_provenance_without_altering_capture_times(evidence, tmp_path):
    root, _, _, _, _ = evidence
    index = {
        "deployment_snapshot": str(root / "snapshot.json"),
        "packages": {name: str(root / name / "capture") for name in load_policy()["packages"]},
    }
    destination = tmp_path / "exported"

    pack(index, destination)

    assert read(destination / "state/capture/capture-context.json") == read(
        root / "state/capture/capture-context.json"
    )
    assert read(destination / "bundle.json")["scope"] == "azure_d3_e0"


def test_actual_capture_preflight_uses_provider_and_never_resets_or_faults(
    evidence, tmp_path, monkeypatch
):
    import azure_capture

    root, _, live, _, _ = evidence
    profile = read(DEFAULT_PROFILE)
    profile["run_design"]["steady_rates"] = [1, 2, 3, 4]
    config = read(ROOT / "config/experiments/azure-campaign-d3.example.json")
    config["adapter_options"]["e0_bundle"] = str(root)
    plan = make_plan(profile, config)
    request = request_for(plan, plan["cases"][0], profile, config, "synthetic-preflight-test")
    output = tmp_path / "actual-preflight"
    output.mkdir()
    monkeypatch.setattr(
        azure_capture.Fixtures, "capacity", lambda *a: {"status": "pass", "reason": "unit fixture"}
    )
    monkeypatch.setattr(
        azure_capture.Cluster,
        "run",
        lambda *a, **k: pytest.fail("Offline preflight test must not access Kubernetes"),
    )
    monkeypatch.setattr(azure_capture, "preflight", lambda *a: {"checked": "unit fixture"})
    monkeypatch.setattr(
        azure_capture,
        "images_from_deployment",
        lambda *a: {"application": "r/app@sha256:" + "a" * 64, "nats": "r/nats@sha256:" + "a" * 64},
    )
    monkeypatch.setattr("campaign_e0.snapshot_live", lambda *a: live)
    monkeypatch.setattr(
        azure_capture, "park_plant", lambda *a: pytest.fail("preflight must stay read-only")
    )
    monkeypatch.setattr(
        azure_capture.Fixtures, "prepare", lambda *a: pytest.fail("must not create fixtures")
    )

    result = azure_capture.action(request, "preflight", output)

    assert result["ready"] is True
    assert result["cleanup_confirmed"] is True
    assert len(result["e0_cases"]) == 204
    assert read(output / "e0/report.json")["request_sha256"] == request["request_sha256"]


def test_expected_negative_that_is_not_detected_blocks_preflight(evidence, monkeypatch):
    root, request, live, policy, now = evidence
    monkeypatch.setattr(
        "campaign_e0.negative_checks",
        lambda name, *a: [
            {"check": case["check"], "status": "pass", "execution": "executed"}
            for case in policy["cases"]
            if case.get("mutation") == name
        ],
    )

    report = evaluate_bundle(root, request, live, policy=policy, now=now)

    assert report["ready"] is False
    assert all(c["observed"] == "pass" for c in report["cases"] if c["source"] == "negative")


def test_rollout_restart_marker_is_not_a_software_revision_but_image_change_is():
    from campaign_e0 import stable_spec

    before = {
        "replicas": 1,
        "template": {
            "metadata": {"annotations": {"kubectl.kubernetes.io/restartedAt": "old"}},
            "spec": {"containers": [{"image": "r/image@sha256:a"}]},
        },
    }
    restarted = copy.deepcopy(before)
    restarted["replicas"] = 0
    restarted["template"]["metadata"]["annotations"]["kubectl.kubernetes.io/restartedAt"] = "new"
    changed = copy.deepcopy(before)
    changed["template"]["spec"]["containers"][0]["image"] = "r/image@sha256:b"

    no_marker = copy.deepcopy(before)
    no_marker["template"]["metadata"].pop("annotations")
    same = stable_spec(before) == stable_spec(restarted) == stable_spec(no_marker)
    different = stable_spec(before) != stable_spec(changed)

    assert same
    assert different


def test_registration_refresh_never_overwrites_approved_qualification(tmp_path):
    from azure_capture_catalogue import prepare_output

    write(tmp_path / "adapter.json", {"scope": "azure_formal"})
    write(tmp_path / "qualification.json", {"status": "qualified"})

    with pytest.raises(ValueError, match="approved"):
        prepare_output(tmp_path, True)

    assert read(tmp_path / "qualification.json")["status"] == "qualified"


def test_registration_can_explicitly_refresh_a_pending_record(tmp_path):
    from azure_capture_catalogue import prepare_output

    write(tmp_path / "adapter.json", {"scope": "azure_formal"})
    write(tmp_path / "qualification.json", {"status": "requires_deployment_qualification"})

    prepare_output(tmp_path, True)

    assert read(tmp_path / "qualification.json")["status"] == "requires_deployment_qualification"


def test_explicit_deployment_target_does_not_skip_other_oracle_attribution_checks(monkeypatch):
    import two_cluster_state_checks as checks

    deployment = {"config": {"edge": BINDINGS["edge"], "cloud": BINDINGS["cloud"]}}
    manifest = {"id": "synthetic"}
    data = {
        "profile_sha256": file_hash(checks.PROFILE),
        "deployment": deployment,
        "manifest": manifest,
        "errors": [],
        "source_hashes": {},
    }
    monkeypatch.setattr(
        checks,
        "load",
        lambda *a: pytest.fail("explicit oracle target must not read the local default"),
    )

    valid = checks.attribution(data, deployment, manifest, expected_config=deployment["config"])

    assert valid is False


def test_live_local_capture_guard_still_refuses_azure_targets_before_accessing_cluster(
    tmp_path, monkeypatch
):
    import two_cluster_recovery as collector

    write(
        tmp_path / "deployment.json",
        {"config": {"edge": BINDINGS["edge"], "cloud": BINDINGS["cloud"]}},
    )
    monkeypatch.setattr(
        collector, "owned_secret", lambda *a: pytest.fail("must refuse before cluster access")
    )

    with pytest.raises(ValueError, match="owned local configuration"):
        collector.prepare(tmp_path)

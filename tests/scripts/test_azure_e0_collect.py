"""Offline collector integration; these tests never access Azure or Kubernetes."""

from __future__ import annotations

import copy
import importlib
import json
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import azure_e0_collect as collect
import azure_e0_targets as targets
import campaign_e0
import pytest
from azure_campaign import BINDINGS, CleanupUnconfirmed, digest, file_hash, read, write
from deployment_topology import load_config
from two_cluster_e2_checks import native_input_matches


@pytest.fixture
def config():
    return load_config(collect.CONFIG)


@pytest.fixture
def campaign_request(config):
    policy = campaign_e0.load_policy()
    result = {
        "schema_version": "1.0",
        "scope": "azure_formal",
        "bindings": config["bindings"],
        "mandatory_e0_cases": campaign_e0.expected_cases(policy),
    }
    result["request_sha256"] = digest(result)
    return result


def test_plan_lists_all_nine_reused_collectors_without_cluster_access(
    config, campaign_request, tmp_path, monkeypatch
):
    monkeypatch.setattr(collect, "session", lambda *a: pytest.fail("Plan must remain offline"))
    monkeypatch.setattr(collect, "kube", lambda *a: pytest.fail("Plan must remain offline"))

    plan = collect.make_plan(
        campaign_request, config, tmp_path / "not-created", tmp_path / "native"
    )

    assert {s["package"] for s in plan["steps"]} == set(campaign_e0.load_policy()["packages"])
    assert plan["mandatory_cases"] == 204
    assert plan["provisions_resources"] is False
    assert plan["status"] == "not_executed"
    assert not (tmp_path / "not-created").exists()


@pytest.mark.parametrize("mutation", ["binding", "scope", "hash", "case", "topology"])
def test_invalid_capture_request_is_rejected_offline(config, campaign_request, mutation):
    if mutation == "binding":
        campaign_request["bindings"] = {
            **campaign_request["bindings"],
            "edge": {"context": "unrelated"},
        }
    elif mutation == "scope":
        campaign_request["scope"] = "local_rehearsal"
    elif mutation == "hash":
        campaign_request["request_sha256"] = "0" * 64
    elif mutation == "case":
        campaign_request["mandatory_e0_cases"].pop(
            next(iter(campaign_request["mandatory_e0_cases"]))
        )
        campaign_request["request_sha256"] = digest(
            {k: v for k, v in campaign_request.items() if k != "request_sha256"}
        )
    else:
        config["scenario"] = "D2"

    with pytest.raises(ValueError):
        collect.make_plan(campaign_request, config, Path("unused"), Path("unused-native"))


@pytest.mark.parametrize("name", list(collect.COLLECTORS))
def test_each_azure_collector_requires_execute_before_access(name, tmp_path, monkeypatch):
    script, flags = collect.COLLECTORS[name]
    module = importlib.import_module(Path(script).stem)
    argv = [
        script,
        "--deployment",
        str(tmp_path),
        "--azure-session",
        str(tmp_path / "private.json"),
        *flags,
    ]
    if name == "e2":
        argv += ["--native-run", str(tmp_path)]
    monkeypatch.setattr(sys, "argv", argv)
    monkeypatch.setattr(
        targets, "session", lambda *a: pytest.fail("Must reject before session/cluster access")
    )

    with pytest.raises(ValueError, match="require --execute"):
        module.main()


def test_local_security_path_keeps_the_existing_ownership_guard(monkeypatch):
    expected = {"metadata": {"uid": "local"}}
    binding = {"context": "kind-eirvah-link-edge", "namespace": "eirvah-split-link-edge"}
    seen = []
    monkeypatch.setattr(targets, "owned_secret", lambda b: seen.append(b) or expected)

    result = targets.security(binding)

    assert result is expected
    assert seen == [binding]


@pytest.fixture
def security(config, monkeypatch):
    data = {
        k: targets.b64(k + "-secret")
        for k in ("experiment-amqp-url", "link-amqp-url", "ingress-key", "approval-key")
    }
    trust = {
        "zones": {
            "cloud": {
                "actuation": {"data": data},
                "tls": {"ca.crt": targets.b64("cloud-ca")},
                "mqtt": {"observer": "observer-secret"},
            }
        }
    }
    live = {
        "metadata": {
            "namespace": BINDINGS["cloud"]["namespace"],
            "labels": {"eirvah.uniza/purpose": "eirvah-azure-study", "eirvah.uniza/scenario": "D3"},
        },
        "data": {**data, "server-ca.crt": targets.b64("cloud-ca")},
    }
    monkeypatch.setattr(targets, "session", lambda *a: (config, trust))
    monkeypatch.setattr(targets, "kube", lambda *a: json.dumps(live))
    return live


def test_azure_security_normalizes_existing_credentials_only_in_memory(security):
    original = copy.deepcopy(security)

    result = targets.security(BINDINGS["cloud"], Path("private-session"))

    assert result["data"]["ca.crt"] == targets.b64("cloud-ca")
    assert result["data"]["mqtt-observer-password"] == targets.b64("observer-secret")
    assert security == original
    assert "mqtt-observer-password" not in security["data"]


@pytest.mark.parametrize("field", ["owner", "scenario", "namespace", "key", "ca", "binding"])
def test_azure_credentials_cannot_be_taken_from_other_deployments(security, field):
    binding = BINDINGS["cloud"]
    if field == "owner":
        security["metadata"]["labels"]["eirvah.uniza/purpose"] = "other"
    elif field == "scenario":
        security["metadata"]["labels"]["eirvah.uniza/scenario"] = "D2"
    elif field == "namespace":
        security["metadata"]["namespace"] = "other"
    elif field == "key":
        security["data"]["approval-key"] = targets.b64("different")
    elif field == "ca":
        security["data"]["server-ca.crt"] = targets.b64("different")
    else:
        binding = {"context": "other", "namespace": "other"}

    with pytest.raises(ValueError):
        targets.security(binding, Path("private-session"))


def test_azure_prepare_reuses_owned_deployment_preflight(config, tmp_path, monkeypatch):
    import d3_pilot
    import two_cluster_recovery

    deployment = {"config": targets.paired_config(config), "scope": "azure_d3_e0"}
    write(tmp_path / "deployment.json", deployment)
    seen = []
    monkeypatch.setattr(targets, "session", lambda *a: (config, {}))
    monkeypatch.setattr(targets, "security", lambda b, *a: seen.append(b))
    monkeypatch.setattr(d3_pilot, "preflight", lambda c: seen.append(c["scope"]))

    actual, routing = two_cluster_recovery.prepare(tmp_path, azure_session=Path("private-session"))

    assert actual == deployment
    assert seen == ["azure_d3_e0", BINDINGS["edge"], BINDINGS["cloud"]]
    assert routing["components"]["actuation-event-validator"] == BINDINGS["cloud"]
    assert "decision-agent-stub" not in routing["components"]


def test_azure_prepare_refuses_relabelled_local_metadata(config, tmp_path, monkeypatch):
    write(tmp_path / "deployment.json", {"config": targets.paired_config(config), "scope": "local"})
    monkeypatch.setattr(targets, "session", lambda *a: (config, {}))
    monkeypatch.setattr(targets, "security", lambda *a: pytest.fail("Refuse before cluster access"))

    with pytest.raises(ValueError, match="original Azure"):
        targets.prepare(tmp_path, Path("private-session"))


def test_azure_architecture_mapping_passes_selected_static_rules(config):
    manifest = collect.mapped_architecture(config)

    checks = campaign_e0.static_checks(manifest, read(campaign_e0.REFERENCE))

    deferred = {"C03.full_semantics", "C13.runtime_placement"}
    assert all(c["status"] == "pass" for c in checks if c["check"] not in deferred)
    placement = manifest["placement"]["bindings"]["components"]
    assert placement["grafana"] == BINDINGS["cloud"]
    assert placement["edge-prometheus"]["context"] == BINDINGS["edge"]["context"]
    assert manifest["placement"]["physical_host_separation"] != "exercised"


@pytest.mark.parametrize("name", list(collect.COLLECTORS))
def test_cleanup_requires_explicit_restoration_receipts(name):
    assert (
        collect.cleanup_receipt(name, {"outcome": "pass", "checks": [{"status": "pass"}]}) is False
    )


@pytest.fixture
def capture_environment(tmp_path, monkeypatch, config):
    import azure_capture

    live = {
        "scope": "azure_d3_e0",
        "bindings": BINDINGS,
        "identity": {"edge": {"namespace_uid": "edge"}, "cloud": {"namespace_uid": "cloud"}},
    }

    def snapshot(*a):
        return {**copy.deepcopy(live), "captured_at": datetime.now(UTC).isoformat()}

    monkeypatch.setattr(campaign_e0, "snapshot_live", snapshot)
    monkeypatch.setattr(collect, "replica_state", lambda *a: {"edge": {"decision-agent-stub": 1}})
    parks = []
    monkeypatch.setattr(
        azure_capture, "park_plant", lambda campaign_request, path: parks.append(path)
    )
    monkeypatch.setattr(collect, "read_package", lambda *a: ({"errors": []}, []))
    monkeypatch.setattr(collect, "check_package", lambda *a, **k: ([], set()))
    return live, parks


def test_collection_brackets_the_child_and_retains_original_provenance(
    capture_environment, campaign_request, config, tmp_path, monkeypatch
):
    live, parks = capture_environment

    def child(script, argv, directory, seconds):
        assert (directory / "brackets/capture-start.json").is_file()
        assert "--azure-session" in argv and "--execute" in argv
        out = Path(argv[argv.index("--capture-output") + 1])
        out.mkdir()
        write(out / "report.json", {"state": {"restored": True, "errors": []}})

    monkeypatch.setattr(collect, "run_child", child)

    capture = collect.collect_one(
        "state",
        campaign_request,
        config,
        {"config": targets.paired_config(config)},
        {},
        tmp_path,
        tmp_path / "session",
        tmp_path / "native",
        60,
    )

    context = read(capture / "capture-context.json")
    assert context["completed"] is True
    assert context["cleanup_confirmed"] is True
    assert context["deployment_fingerprint"] == digest(live["identity"])
    assert file_hash(capture / "capture-start.json") == file_hash(
        capture.parent / "brackets/capture-start.json"
    )
    assert len(parks) == 1


@pytest.mark.parametrize("failure", ["child", "restoration", "replicas", "identity", "active"])
def test_failed_collection_stays_incomplete_and_stops(
    capture_environment, campaign_request, config, tmp_path, monkeypatch, failure
):
    live, parks = capture_environment

    def child(script, argv, directory, seconds):
        out = Path(argv[argv.index("--capture-output") + 1])
        out.mkdir()
        write(out / "report.json", {"state": {"restored": failure != "restoration", "errors": []}})
        if failure == "identity":
            live["identity"]["edge"]["namespace_uid"] = "replaced"
        if failure == "child":
            raise ValueError("Child failed")
        if failure == "active":
            raise CleanupUnconfirmed("still active")

    monkeypatch.setattr(collect, "run_child", child)
    if failure == "replicas":
        counts = iter([{"replicas": 1}, {"replicas": 0}])
        monkeypatch.setattr(collect, "replica_state", lambda *a: next(counts))

    with pytest.raises((ValueError, CleanupUnconfirmed)):
        collect.collect_one(
            "state",
            campaign_request,
            config,
            {"config": targets.paired_config(config)},
            {},
            tmp_path,
            tmp_path / "session",
            tmp_path / "native",
            60,
        )

    context = read(tmp_path / "state/capture/capture-context.json")
    assert context["completed"] is False
    assert len(parks) == (0 if failure == "active" else 1)
    if failure != "identity":
        assert context["cleanup_confirmed"] is False


@pytest.mark.parametrize("stuck", [False, True])
def test_child_timeout_requests_cooperative_cleanup_before_continuing(tmp_path, monkeypatch, stuck):
    waits = []

    class Process:
        pid = 123

        def wait(self, timeout):
            waits.append(timeout)
            if len(waits) == 1 or stuck:
                raise subprocess.TimeoutExpired("collector", timeout)
            assert (tmp_path / "cancel").exists()
            return 130

    monkeypatch.setattr(collect.subprocess, "Popen", lambda *a, **k: Process())

    with pytest.raises(CleanupUnconfirmed if stuck else TimeoutError):
        collect.run_child("two_cluster_state.py", [], tmp_path, 5, grace=10)

    assert waits == [5, 10]
    process = read(tmp_path / "process.json")
    assert process["exited"] is not stuck
    if stuck:
        assert process["cleanup_confirmed"] is False


def test_exported_native_input_is_checked_without_following_the_old_machine_path(tmp_path):
    native = {"rows": [{"value": 0.4}]}
    retained = tmp_path / "native-input.json"
    write(retained, native)
    data = {
        "native": native,
        "native_content_sha256": __import__("hashlib")
        .sha256(json.dumps(native, sort_keys=True).encode())
        .hexdigest(),
        "commands": {
            "native_input": "/nonexistent-original-machine/evidence.json",
            "native_sha256": file_hash(retained),
        },
    }

    actual = native_input_matches(data, retained)
    write(retained, {"rows": [{"value": 9}]})
    changed = native_input_matches(data, retained)

    assert actual is True
    assert changed is False


def test_exported_e2_command_response_uses_the_retained_native_file(tmp_path, monkeypatch):
    import e2_command_response

    from tests.scripts.test_e2_command_response import paired_evidence

    data = paired_evidence.__wrapped__(tmp_path, monkeypatch)
    original = Path(data["native_input"])
    retained = tmp_path / "retained-native.json"
    original.rename(retained)

    verdict = e2_command_response.evaluate(data, native_input=retained)
    missing = e2_command_response.evaluate(data)

    assert verdict["command_case"] == "pass"
    assert missing["command_case"] == "unknown"


def test_e2_package_dispatches_the_retained_input_without_rewriting_raw_paths(
    tmp_path, monkeypatch
):
    import deployment_evidence
    import two_cluster_e2_checks

    capture = tmp_path / "capture"
    capture.mkdir()
    native = capture / "native-input.json"
    write(native, {"isolated": "fixture"})
    write(
        capture / "report.json",
        {
            "kind": "two_cluster_e2",
            "e2": {"commands": {"native_input": "/original-host/file.json"}},
        },
    )
    write(tmp_path / "deployment.json", {"config": {}})
    write(tmp_path / "architecture.json", {"id": "synthetic"})
    seen = []

    def evaluate(data, deployment, manifest, **options):
        seen.append((data["commands"]["native_input"], read(options["native_input"])))
        return []

    monkeypatch.setattr(two_cluster_e2_checks, "check_case", evaluate)

    package, dependencies = deployment_evidence.read_package(capture)
    deployment_evidence.check_package(package, package["manifest"], expected_config={})

    assert seen == [("/original-host/file.json", {"isolated": "fixture"})]
    assert native in dependencies


def test_collect_without_execute_only_prints_a_plan(
    campaign_request, tmp_path, monkeypatch, capsys
):
    request_path = tmp_path / "request.json"
    write(request_path, campaign_request)
    output = tmp_path / "unused-output"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "azure_e0_collect.py",
            "collect",
            "--request",
            str(request_path),
            "--native-run",
            str(tmp_path / "not-read"),
            "--output",
            str(output),
        ],
    )
    monkeypatch.setattr(
        collect, "execute", lambda *a: pytest.fail("Missing --execute must never run collectors")
    )

    collect.main()

    assert json.loads(capsys.readouterr().out)["status"] == "not_executed"
    assert not output.exists()


@pytest.mark.parametrize("maximum", [float("nan"), float("inf"), 0, 18001])
def test_invalid_session_allowance_is_rejected_before_io(tmp_path, maximum):
    with pytest.raises(ValueError, match="allowance"):
        collect.execute(
            {},
            Path("missing"),
            Path("missing"),
            Path("missing"),
            Path("missing"),
            tmp_path / "out",
            tmp_path / "locks",
            maximum,
        )
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize("failure", [False, True])
def test_session_uses_the_campaign_lock_and_retains_it_on_incomplete_collection(
    config, campaign_request, tmp_path, monkeypatch, failure
):
    import azure_capture
    import e2_native

    native = tmp_path / "native"
    native.mkdir()
    write(native / "evidence.json", {"source_addition_requested": True})
    monkeypatch.setattr(e2_native, "evaluate", lambda *a: {"native_case": "pass"})
    monkeypatch.setattr(collect, "session", lambda *a: (config, {}))
    monkeypatch.setattr(collect, "preflight", lambda *a: None)
    monkeypatch.setattr(collect, "snapshot_live", lambda *a: {"identity": {"edge": "synthetic"}})
    monkeypatch.setattr(azure_capture, "park_plant", lambda *a: None)
    calls = []

    def collector(name, *args):
        calls.append(name)
        if failure:
            raise CleanupUnconfirmed("fixture restoration unconfirmed")
        return tmp_path / name

    monkeypatch.setattr(collect, "collect_one", collector)
    monkeypatch.setattr(collect, "pack", lambda *a: None)
    monkeypatch.setattr(collect, "evaluate_bundle", lambda *a: {"ready": False})
    out, locks = tmp_path / "out", tmp_path / "locks"

    if failure:
        with pytest.raises(CleanupUnconfirmed):
            collect.execute(
                campaign_request,
                collect.CONFIG,
                tmp_path / "trust",
                tmp_path / "driver",
                native,
                out,
                locks,
                60,
            )
    else:
        result = collect.execute(
            campaign_request,
            collect.CONFIG,
            tmp_path / "trust",
            tmp_path / "driver",
            native,
            out,
            locks,
            60,
        )
        assert result["ready"] is False
        assert result["status"] == "evidence_incomplete"

    lock = locks / (digest(BINDINGS) + ".lock")
    assert lock.exists() is failure
    assert calls == (["route"] if failure else list(collect.COLLECTORS))
    assert read(out / "collection.json")["cleanup_confirmed"] is not failure


def test_e0_prerequisite_request_does_not_depend_on_calibrated_load_rates(config, tmp_path):
    campaign = read(collect.ROOT / "config/experiments/azure-campaign-d3.example.json")

    generated = collect.collection_request(campaign)
    plan = collect.make_plan(generated, config, tmp_path / "unused", tmp_path / "native")

    assert generated["config_sha256"] == digest(campaign)
    assert "expected_counts" not in generated
    route = next(step for step in plan["steps"] if step["package"] == "route")
    assert route["flags"][route["flags"].index("--coverage-commands") + 1] == "30"
    assert plan["mandatory_cases"] == 204


@pytest.mark.parametrize("name", ["state", "route"])
def test_nonpassing_child_with_verified_restoration_retains_verdict_and_allows_next_capture(
    capture_environment, campaign_request, config, tmp_path, monkeypatch, name
):
    _live, parks = capture_environment

    def child(script, argv, directory, seconds):
        out = Path(argv[argv.index("--capture-output") + 1])
        out.mkdir()
        report = (
            {"outcome": "failed", "restored": True}
            if name == "route"
            else {"state": {"restored": True, "errors": ["test failed"]}, "outcome": "unknown"}
        )
        write(out / "report.json", report)
        raise collect.CollectorFailed("nonpassing child")

    monkeypatch.setattr(collect, "run_child", child)
    monkeypatch.setattr(collect, "read_package", lambda *a: ({"errors": ["incomplete checks"]}, []))

    capture = collect.collect_one(
        name,
        campaign_request,
        config,
        {"config": targets.paired_config(config)},
        {},
        tmp_path,
        tmp_path / "session",
        tmp_path / "native",
        60,
    )

    assert read(capture / "report.json")["outcome"] != "pass"
    assert read(capture / "capture-context.json")["completed"] is True
    assert read(capture / "capture-context.json")["cleanup_confirmed"] is True
    assert read(capture.parent / "recomputed.json")["errors"] == ["incomplete checks"]
    assert len(parks) == 1


@pytest.mark.parametrize("name", ["route", "state", "inspection", "recovery", "faults"])
def test_summary_pass_never_substitutes_for_explicit_cleanup(name):
    report = {"outcome": "pass", name: {"outcome": "pass"}}

    restored = collect.cleanup_receipt(name, report)

    assert restored is False


@pytest.mark.parametrize("matches", [True, False])
def test_probe_uses_existing_owned_publisher_without_changing_permissions(
    config, monkeypatch, matches
):
    trust = {"zones": {"edge": {"mqtt": {"publisher": "private-publisher"}}}}
    metadata = {
        "namespace": BINDINGS["edge"]["namespace"],
        "labels": {"eirvah.uniza/purpose": "eirvah-azure-study", "eirvah.uniza/scenario": "D3"},
    }
    secret = {
        "metadata": metadata,
        "data": {"publisher-password": targets.b64("private-publisher" if matches else "other")},
    }
    calls = []
    monkeypatch.setattr(targets, "session", lambda *a: (config, trust))
    monkeypatch.setattr(targets, "kube", lambda *a: calls.append(a) or json.dumps(secret))

    if matches:
        result = targets.mqtt_publisher(Path("private-session"))
    else:
        with pytest.raises(ValueError, match="publisher credentials differ"):
            targets.mqtt_publisher(Path("private-session"))

    if matches:
        assert result == {"username": "publisher", "password": "private-publisher"}
    assert len(calls) == 1
    assert calls[0][1:] == ("get", "secret", "mqtt-clients", "-o", "json")

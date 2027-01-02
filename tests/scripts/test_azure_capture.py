from __future__ import annotations

import copy
import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from azure_campaign import BINDINGS, DEFAULT_PROFILE, digest, make_plan, read, request_for
from azure_capture import main, processing_span, schedules, validate_request, window_record_count
from azure_capture_fixture import Fixtures, documents, labels
from azure_capture_semantics import Meanings, assets
from e2_native import selected_cases
from eirvah_contracts.ulid import generate_correlation_id


@pytest.fixture
def request_data():
    profile = read(DEFAULT_PROFILE)
    profile["run_design"]["steady_rates"] = [1, 2, 3, 4]
    config = {
        "schema_version": "1.0",
        "scenario": "D3",
        "scope": "azure_formal",
        "bindings": copy.deepcopy(BINDINGS),
        "seed": 1,
        "adapter": None,
        "analysis": {},
        "mandatory_e0_cases": None,
    }
    plan = make_plan(profile, config)
    return request_for(plan, plan["cases"][0], profile, config, "local-software-validation")


@pytest.mark.parametrize("variant", ["canonical", "source_specific"])
@pytest.mark.parametrize("stage", ["before", "after"])
@pytest.mark.parametrize("protocol", ["opcua", "modbus", "s7"])
def test_production_meanings_preserve_native_identity_units_types_and_proposals(
    tmp_path, variant, stage, protocol
):
    for name, value in assets(variant, stage).items():
        (tmp_path / name).write_text(value)
    engine = Meanings(tmp_path)
    signals = selected_cases(engine.profile)[1]
    payload = {
        "protocol": protocol,
        "variant": variant,
        "observed_at": datetime.now(UTC).isoformat(),
        "native_values": {key: value[protocol] for key, value in signals.items()},
    }

    result = engine.evaluate(payload, generate_correlation_id())

    for key in ("identity", "unit", "type", "behaviour"):
        assert result[key + "_expected"] == result[key + "_observed"]
    assert result["behaviour_observed"]["command"]["value"] == 26.0


def test_source_addition_preserves_canonical_consumer_but_changes_real_source_specific_mapping():
    canonical_before = assets("canonical", "before")
    canonical_after = assets("canonical", "after")
    native_before = assets("source_specific", "before")
    native_after = assets("source_specific", "after")

    assert canonical_before["consumer-hashes.json"] == canonical_after["consumer-hashes.json"]
    assert native_before["consumer-hashes.json"] != native_after["consumer-hashes.json"]
    assert native_before["consumer.json"] != native_after["consumer.json"]
    assert canonical_before["conversion.yaml"] != canonical_after["conversion.yaml"]


def test_source_specific_after_cannot_work_without_the_added_consumer_mapping(tmp_path):
    for name, value in assets("source_specific", "after").items():
        (tmp_path / name).write_text(value)
    (tmp_path / "consumer.json").write_text(assets("source_specific", "before")["consumer.json"])
    engine = Meanings(tmp_path)
    sample = selected_cases(engine.profile)[1]
    payload = {
        "protocol": "modbus",
        "variant": "source_specific",
        "observed_at": datetime.now(UTC).isoformat(),
        "native_values": {k: v["modbus"] for k, v in sample.items()},
    }

    with pytest.raises(KeyError):
        engine.evaluate(payload, generate_correlation_id())


def test_fixture_is_private_digest_pinned_and_matches_requested_replica_budget(request_data):
    request_data["case"].update(variant="three", family="fixed")
    images = {key: "example.org/" + key + "@sha256:" + "a" * 64 for key in ("application", "nats")}

    rendered = documents(request_data, images)

    for docs in rendered.values():
        assert any(d["kind"] == "NetworkPolicy" for d in docs)
        assert all(
            d.get("spec", {}).get("type", "ClusterIP") == "ClusterIP"
            for d in docs
            if d["kind"] == "Service"
        )
        for doc in docs:
            if doc["kind"] == "Deployment":
                assert doc["spec"]["template"]["spec"]["automountServiceAccountToken"] is False
                assert all(
                    "@sha256:" in c["image"] for c in doc["spec"]["template"]["spec"]["containers"]
                )
    worker = next(
        d
        for d in rendered["cloud"]
        if d["kind"] == "Deployment" and d["metadata"]["name"] == "worker"
    )
    assert worker["spec"]["replicas"] == 3
    assert (
        worker["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"]["cpu"] == "1"
    )


def test_fixture_refuses_tags_and_foreign_namespace_before_any_mutation(request_data, monkeypatch):
    with pytest.raises(ValueError, match="digest"):
        documents(request_data, {"application": "app:latest", "nats": "nats:latest"})
    mutations = []

    class FakeCluster:
        def __init__(self, context, namespace):
            self.context, self.namespace = context, namespace

        def run(self, *args, **kwargs):
            if args[:2] == ("get", "namespace"):
                own = labels(request_data)
                if self.context.endswith("cloud"):
                    own["eirvah.uniza/campaign"] = "someone-else"
                return json.dumps({"metadata": {"labels": own}})
            mutations.append(args)
            raise AssertionError("must not mutate")

    monkeypatch.setattr("azure_capture_fixture.Cluster", FakeCluster)
    fixture = Fixtures(request_data)

    with pytest.raises(ValueError, match="foreign"):
        fixture.remove()

    assert mutations == []


def test_adapter_without_execute_never_reads_or_mutates_a_cluster(
    request_data, tmp_path, monkeypatch, capsys
):
    path = tmp_path / "request.json"
    path.write_text(json.dumps(request_data))
    monkeypatch.setattr("azure_capture.preflight", lambda *a: pytest.fail("no cluster access"))

    status = main(["--action", "capture", "--request", str(path), "--output", str(tmp_path)])

    assert status == 0
    assert json.loads(capsys.readouterr().out)["status"] == "NOT EXECUTED"
    assert not (tmp_path / "evidence.json").exists()


def test_request_hash_and_local_fixture_cannot_be_promoted_to_azure(request_data):
    request_data["scope"] = "local_validation"
    request_data["request_sha256"] = digest(
        {k: v for k, v in request_data.items() if k != "request_sha256"}
    )

    with pytest.raises(ValueError, match="Azure D3"):
        validate_request(request_data)


def test_worker_span_is_correlated_and_never_uses_driver_absolute_clock():
    headers = {
        "X-Eirvah-Processing-Start-Ns": "9000000000000",
        "X-Eirvah-Processing-End-Ns": "9000020000000",
        "X-Eirvah-Worker": "pod-1",
        "X-Eirvah-Processing-Clock": "worker-monotonic:pod-1",
        "X-Eirvah-Correlation": "id-1",
    }

    result = processing_span(SimpleNamespace(headers=headers), "id-1")

    assert (result["end_ns"] - result["start_ns"]) / 1e9 == 0.02
    with pytest.raises(ValueError, match="Unbound"):
        processing_span(SimpleNamespace(headers=headers), "other-id")


def test_scheduler_preserves_waveform_shape_and_fixed_offered_count(request_data):
    request_data["case"]["segments"] = [
        {"seconds": 200, "rate": 1},
        {"seconds": 200, "rate": 4},
        {"seconds": 200, "rate": 1},
    ]

    jobs = schedules(request_data, 600)

    assert len([j for j in jobs if j[1] == "data"]) == 1200
    assert sum(200 <= t < 400 for t, f in jobs if f == "data") == 800
    assert len([j for j in jobs if j[1] == "command"]) == 600


def test_failed_capture_attempts_worker_stop_and_authority_restore_without_false_receipt(
    request_data, tmp_path, monkeypatch
):
    import azure_capture

    operations = []

    class Fixture:
        def __init__(self, request):
            pass

        def owned(self, zone):
            return True

        def verify(self, images):
            return True

    class Controller:
        def __init__(self, **kwargs):
            assert kwargs["namespace"] == BINDINGS["edge"]["namespace"]

        def run(self, *args, **kwargs):
            operations.append(args)
            if args[:2] == ("get", "deployment"):
                return json.dumps({"spec": {"replicas": 1}})
            if args[:2] == ("get", "pods"):
                return json.dumps({"items": []})
            return ""

    async def broken(*args):
        raise TimeoutError("capture failed")

    monkeypatch.setattr(azure_capture, "Fixtures", Fixture)
    monkeypatch.setattr(azure_capture, "Cluster", Controller)
    monkeypatch.setattr(azure_capture, "preflight", lambda *a: {})
    monkeypatch.setattr(
        azure_capture,
        "images_from_deployment",
        lambda *a: {"application": "r/app@sha256:" + "a" * 64, "nats": "r/nats@sha256:" + "a" * 64},
    )
    monkeypatch.setattr(azure_capture, "measure", broken)
    monkeypatch.setattr(
        azure_capture, "stop_workers", lambda *a: operations.append(("stop-workers",))
    )

    with pytest.raises(TimeoutError):
        azure_capture.action(request_data, "capture", tmp_path)

    assert ("stop-workers",) in operations
    assert ("scale", "deployment/decision-agent-stub", "--replicas=1") in operations
    assert read(tmp_path / "evidence.json")["cleanup_confirmed"] is False


def test_foreign_fixture_is_refused_before_parking_the_existing_plant(
    request_data, tmp_path, monkeypatch
):
    import azure_capture

    class Foreign:
        def __init__(self, request):
            pass

        def owned(self, zone):
            raise ValueError("foreign")

        def remove(self):
            raise ValueError("foreign")

    monkeypatch.setattr(azure_capture, "Fixtures", Foreign)
    monkeypatch.setattr(azure_capture, "preflight", lambda *a: {})
    monkeypatch.setattr(
        azure_capture,
        "images_from_deployment",
        lambda *a: {"application": "r/app@sha256:" + "a" * 64, "nats": "r/nats@sha256:" + "a" * 64},
    )
    monkeypatch.setattr(
        azure_capture, "park_plant", lambda *a: pytest.fail("must not mutate plant")
    )

    with pytest.raises(ValueError, match="foreign"):
        azure_capture.action(request_data, "reset", tmp_path)

    assert read(tmp_path / "evidence.json")["cleanup_confirmed"] is False


def test_missing_resource_metrics_preserve_expected_pods_instead_of_filling_zero(
    request_data, monkeypatch
):
    from types import SimpleNamespace

    from azure_capture import resource_sample

    class Reader:
        def __init__(self, **kwargs):
            pass

        def run(self, *args):
            return json.dumps(
                {
                    "items": [
                        {
                            "metadata": {"uid": "pod-missing"},
                            "spec": {"containers": [{"name": "app"}]},
                        }
                    ]
                }
            )

    fixture = SimpleNamespace(
        clusters={
            "edge": SimpleNamespace(namespace="edge-fixture"),
            "cloud": SimpleNamespace(namespace="cloud-fixture"),
        }
    )
    monkeypatch.setattr("azure_capture.Cluster", Reader)
    monkeypatch.setattr("azure_capture.sample_binding", lambda *a: {"values": []})

    result = resource_sample(request_data, fixture, "edge", 0)

    assert "pod-missing" in result["expected_pod_uids"]
    assert result["pods"] == {}


def test_completed_native_ack_requires_a_complete_contiguous_writer_fence(monkeypatch):
    from azure_capture import journal_effects

    monkeypatch.setattr("azure_capture.validate_fence", lambda *a: [])
    before = {}
    after = {
        "remote": {
            "records": [
                {
                    "action": "write_initiated",
                    "correlation_id": "id-1",
                    "approval_verified": True,
                    "record_id": "a",
                }
            ]
        }
    }
    rows = [{"id": "id-1", "flow": "command"}]

    with pytest.raises(ValueError, match="unresolved"):
        journal_effects(before, after, rows)


def test_worker_clock_span_is_accepted_by_independent_evaluator():
    from azure_campaign_checks import processing_duration

    row = {
        "id": "command-1",
        "processing_span": {
            "start_ns": 1000000000,
            "end_ns": 1010000000,
            "worker": "p1",
            "clock_domain": "worker-monotonic:p1",
            "correlation_id": "command-1",
        },
        "processing_request_s": 0,
        "processing_reply_s": 0.02,
    }

    duration = processing_duration(row, "azure_formal")

    assert duration == pytest.approx(0.01)


@pytest.mark.parametrize(
    "field,value",
    [
        ("clock_domain", "other-host"),
        ("correlation_id", "wrong-id"),
        ("end_ns", 100000000),
        ("end_ns", 2000000000),
    ],
)
def test_independent_evaluator_refuses_unbound_or_impossible_processing_span(field, value):
    from azure_campaign_checks import processing_duration

    row = {
        "id": "command-1",
        "processing_span": {
            "start_ns": 1000000000,
            "end_ns": 1010000000,
            "worker": "p1",
            "clock_domain": "worker-monotonic:p1",
            "correlation_id": "command-1",
        },
        "processing_request_s": 0,
        "processing_reply_s": 0.02,
    }
    row["processing_span"][field] = value

    with pytest.raises(ValueError):
        processing_duration(row, "azure_formal")


def test_hpa_response_includes_detection_delay_from_the_offered_load_step(request_data):
    from azure_capture import hpa_ready_events

    request_data["case"]["segments"] = [
        {"seconds": 200, "rate": 1},
        {"seconds": 200, "rate": 4},
        {"seconds": 200, "rate": 1},
    ]
    samples = [
        {"t_s": 230, "status": {"desiredReplicas": 3}, "available_replicas": 1},
        {"t_s": 250, "status": {"desiredReplicas": 3}, "available_replicas": 3},
        {"t_s": 440, "status": {"desiredReplicas": 1}, "available_replicas": 3},
        {"t_s": 470, "status": {"desiredReplicas": 1}, "available_replicas": 1},
    ]

    result = hpa_ready_events(request_data, samples)

    assert result["up"][0]["ready_s"] - result["up"][0]["trigger_s"] == 50
    assert result["down"][0]["ready_s"] - result["down"][0]["trigger_s"] == 70


def test_image_discovery_uses_edge_application_and_cloud_nats(monkeypatch, request_data):
    import azure_capture as capture

    images = {
        "uns-auto-contextualizer": "ghcr.io/example/app@sha256:" + "a" * 64,
        "nats": "nats@sha256:" + "b" * 64,
    }
    calls = []

    class Deployed:
        def __init__(self, **binding):
            self.binding = binding

        def run(self, *args):
            name = args[2]
            calls.append((self.binding, name))
            return json.dumps(
                {"spec": {"template": {"spec": {"containers": [{"image": images[name]}]}}}}
            )

    monkeypatch.setattr(capture, "Cluster", Deployed)

    result = capture.images_from_deployment(request_data)

    assert result == {"application": images["uns-auto-contextualizer"], "nats": images["nats"]}
    assert calls == [
        (request_data["bindings"]["edge"], "uns-auto-contextualizer"),
        (request_data["bindings"]["cloud"], "nats"),
    ]


@pytest.mark.parametrize("autocrlf", ["true", "false"])
def test_source_checkout_preserves_exact_lf_bytes(tmp_path, autocrlf):
    import hashlib
    import subprocess
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    (tmp_path / ".gitattributes").write_bytes((root / ".gitattributes").read_bytes())
    source = tmp_path / "source.py"
    expected = b"value = 1\n"
    source.write_bytes(b"value = 1\r\n")

    def git(*args):
        return subprocess.run(["git", "-C", str(tmp_path), *args], check=True, capture_output=True)

    git("init", "--quiet")
    git("config", "core.autocrlf", autocrlf)
    git("add", ".gitattributes", "source.py")
    source.unlink()

    git("checkout-index", "--all", "--force")

    assert source.read_bytes() == expected
    assert hashlib.sha256(source.read_bytes()).digest() == hashlib.sha256(expected).digest()


def test_pinned_source_rejects_line_ending_changes(tmp_path):
    from azure_campaign import file_hash, pinned_file

    source = tmp_path / "source.py"
    source.write_bytes(b"value = 1\n")
    pin = {"path": "source.py", "sha256": file_hash(source)}
    source.write_bytes(b"value = 1\r\n")

    with pytest.raises(ValueError, match="Pinned adapter source changed"):
        pinned_file(pin, root=tmp_path)


def test_catalogue_json_write_has_portable_lf_bytes(tmp_path):
    from azure_campaign import write

    path = tmp_path / "qualification.json"

    write(path, {"status": "requires_deployment_qualification"})

    assert path.read_bytes() == b'{\n  "status": "requires_deployment_qualification"\n}\n'


@pytest.mark.parametrize(
    "variant", ["one", "three", "hpa", "shared", "separate", "canonical", "source_specific"]
)
def test_worker_variants_keep_equal_cpu_memory_and_worker_only_placement(request_data, variant):
    request_data["case"].update(
        variant=variant, family="e2" if variant in {"canonical", "source_specific"} else "fixed"
    )
    images = {key: "example.org/" + key + "@sha256:" + "a" * 64 for key in ("application", "nats")}

    request_data["case"]["workload"] = "before"
    docs = documents(request_data, images)["cloud"]

    worker = next(
        d for d in docs if d["kind"] == "Deployment" and d["metadata"]["name"] == "worker"
    )
    spec = worker["spec"]["template"]["spec"]
    assert spec["containers"][0]["resources"] == {
        "requests": {"cpu": "1", "memory": "2Gi"},
        "limits": {"cpu": "1", "memory": "2Gi"},
    }
    terms = spec["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"][
        "nodeSelectorTerms"
    ][0]["matchExpressions"]
    assert {t["key"] for t in terms if t["operator"] == "DoesNotExist"} == {
        "node-role.kubernetes.io/control-plane",
        "node-role.kubernetes.io/master",
    }
    assert "preferredDuringSchedulingIgnoredDuringExecution" in spec["affinity"]["podAntiAffinity"]


def test_insufficient_fixture_capacity_refuses_mutation(request_data, monkeypatch):
    fixture = Fixtures(request_data)
    images = {key: "example.org/" + key + "@sha256:" + "a" * 64 for key in ("application", "nats")}
    operations = []
    monkeypatch.setattr(fixture, "owned", lambda zone: False)
    monkeypatch.setattr(
        fixture, "capacity", lambda: {"status": "fail", "reason": "insufficient test nodes"}
    )
    for cluster in fixture.clusters.values():
        monkeypatch.setattr(cluster, "run", lambda *a, **k: operations.append(a))

    with pytest.raises(ValueError, match="capacity preflight failed"):
        fixture.prepare(images)

    assert operations == []


@pytest.mark.parametrize("drift", ["memory", "placement"])
def test_fixture_verification_refuses_changed_memory_or_worker_placement(
    request_data, monkeypatch, drift
):
    images = {key: "example.org/" + key + "@sha256:" + "a" * 64 for key in ("application", "nats")}
    rendered = documents(request_data, images)
    observed = copy.deepcopy(rendered)
    worker = next(
        d
        for d in observed["cloud"]
        if d["kind"] == "Deployment" and d["metadata"]["name"] == "worker"
    )
    if drift == "memory":
        worker["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"]["memory"] = (
            "512Mi"
        )
    else:
        worker["spec"]["template"]["spec"].pop("affinity")
    fixture = Fixtures(request_data)
    for zone, cluster in fixture.clusters.items():

        def read(*args, zone=zone, **kwargs):
            doc = next(
                d
                for d in observed[zone]
                if d["kind"].lower() == args[1] and d["metadata"]["name"] == args[2]
            )
            return json.dumps(doc)

        monkeypatch.setattr(cluster, "run", read)

    with pytest.raises(ValueError, match=r"Fixture (deployment|scheduling) drift"):
        fixture.verify(images)


def test_reset_retains_capacity_failure_without_parking_or_removing_fixture(
    request_data, tmp_path, monkeypatch
):
    import azure_capture

    operations = []

    class Full:
        def __init__(self, request):
            pass

        def owned(self, zone):
            return True

        def capacity(self):
            return {"status": "fail", "reason": "insufficient capacity"}

        def remove(self):
            operations.append("remove")

    monkeypatch.setattr(azure_capture, "Fixtures", Full)
    monkeypatch.setattr(azure_capture, "preflight", lambda *a: {})
    monkeypatch.setattr(
        azure_capture,
        "images_from_deployment",
        lambda *a: {
            key: "example.org/" + key + "@sha256:" + "a" * 64 for key in ("application", "nats")
        },
    )
    monkeypatch.setattr(azure_capture, "park_plant", lambda *a: operations.append("park"))

    with pytest.raises(ValueError, match="capacity preflight failed"):
        azure_capture.action(request_data, "reset", tmp_path)

    assert operations == []
    assert read(tmp_path / "fixture-capacity.json")["status"] == "fail"
    assert read(tmp_path / "evidence.json")["error_type"] == "ValueError"


@pytest.mark.parametrize("pending", [128, 17426, 32767])
def test_generator_keeps_offering_during_bounded_hpa_backlog(pending):
    from azure_capture import admission_refusal

    refusal = admission_refusal(90, 420, pending)

    assert refusal is None


@pytest.mark.parametrize(
    "elapsed,pending,reason",
    [(90, 32768, "in_flight_limit"), (420, 10, "measurement_window_elapsed")],
)
def test_generator_records_why_a_request_cannot_be_submitted(elapsed, pending, reason):
    from azure_capture import admission_refusal

    refusal = admission_refusal(elapsed, 420, pending)

    assert refusal == reason


@pytest.mark.parametrize("duration", [30, 120, 600, 720])
def test_guard_counts_actual_multisegment_and_extended_schedules(request_data, duration):
    # Arrange: exercise truncation, a segment boundary and last-rate extension.
    request_data["case"]["segments"] = [
        {"seconds": 120, "rate": 3.2},
        {"seconds": 480, "rate": 7.1},
    ]

    # Act.
    count = window_record_count(request_data, duration)

    # Assert: admission must count exactly what production will allocate.
    assert count == len(schedules(request_data, duration))


def test_memory_probe_rows_do_not_share_mutable_native_state():
    from azure_capture_memory import clone_row

    # Arrange.
    template = {
        "flow": "data",
        "native_input": {"native_values": {"speed": 0.7}},
        "worker": "worker-123",
    }

    # Act.
    first = clone_row(template, 1, 0.0)
    second = clone_row(template, 2, 0.1)
    first["native_input"]["native_values"]["speed"] = 0.4

    # Assert: a small shared dictionary must not artificially reduce probe memory.
    assert second["native_input"]["native_values"]["speed"] == 0.7
    assert template["native_input"]["native_values"]["speed"] == 0.7
    assert first["id"] != second["id"]
    assert len(first["id"]) == 26
    assert first["native_input"]["observed_at"] != second["native_input"]["observed_at"]


@pytest.mark.parametrize("count", [250001, 1000000, 1000001])
def test_measured_record_guard_accepts_only_the_reviewed_finite_bound(request_data, count):
    # Arrange: no large list is needed to exercise the exact guard boundary.
    request_data.update(
        measurement_s=600,
        warmup_s=120,
        command_rate_per_s=1,
        expected_counts={"data": count - 600, "command": 600},
    )
    request_data["case"]["segments"] = [{"seconds": 600, "rate": (count - 600) / 600}]
    request_data["request_sha256"] = digest(
        {k: v for k, v in request_data.items() if k != "request_sha256"}
    )

    # Act / Assert.
    if count <= 1000000:
        validate_request(request_data)
    else:
        with pytest.raises(ValueError, match="1000000-ID"):
            validate_request(request_data)


def test_burst_warmup_cannot_bypass_the_retained_record_limit(request_data, tmp_path, monkeypatch):
    # Arrange: fewer than a million measured IDs, but excessive retained warmup.
    request_data.update(measurement_s=600, warmup_s=120, command_rate_per_s=1)
    request_data["case"]["segments"] = [{"seconds": 60, "rate": 15000}, {"seconds": 540, "rate": 1}]
    request_data["expected_counts"] = {"data": 900540, "command": 600}
    request_data["request_sha256"] = digest(
        {k: v for k, v in request_data.items() if k != "request_sha256"}
    )
    path = tmp_path / "request.json"
    path.write_text(json.dumps(request_data))
    monkeypatch.setattr("azure_capture.action", lambda *a: pytest.fail("must refuse before I/O"))

    # Act / Assert: no fixture, network or scheduler list may be allocated first.
    with pytest.raises(ValueError, match="plus warmup"):
        main(
            ["--action", "capture", "--execute", "--request", str(path), "--output", str(tmp_path)]
        )
    assert not (tmp_path / "evidence.json").exists()


def test_signed_underreported_counts_do_not_bypass_the_memory_guard(request_data):
    # Arrange.
    request_data["expected_counts"]["data"] = 0
    request_data["request_sha256"] = digest(
        {k: v for k, v in request_data.items() if k != "request_sha256"}
    )

    # Act / Assert.
    with pytest.raises(ValueError, match="differ from the capture schedule"):
        validate_request(request_data)


def test_data_record_allowance_does_not_authorise_a_million_native_commands(request_data):
    # Arrange: command acknowledgements have a heavier record shape than data.
    request_data.update(measurement_s=600, warmup_s=120, command_rate_per_s=2)
    request_data["expected_counts"] = {
        "data": window_record_count({**request_data, "command_rate_per_s": 0}, 600),
        "command": 1200,
    }
    request_data["request_sha256"] = digest(
        {k: v for k, v in request_data.items() if k != "request_sha256"}
    )

    # Act / Assert.
    with pytest.raises(ValueError, match="720-command"):
        validate_request(request_data)


@pytest.mark.parametrize("fail_reset", [False, True])
def test_run_reset_archives_writer_before_fixture_preparation_and_blocks_on_failure(
    request_data, tmp_path, monkeypatch, fail_reset
):
    import azure_capture

    operations = []

    class Fixture:
        def __init__(self, request):
            pass

        def owned(self, zone):
            return False

        def prepare(self, images):
            operations.append("prepare")

        def remove(self):
            operations.append("remove")

    def reset(request, output):
        operations.append("writer-reset")
        if fail_reset:
            raise ValueError("ledger not preserved")
        return {"status": "pass", "ledger_preserved": True, "fresh_journal": True}

    monkeypatch.setattr(azure_capture, "Fixtures", Fixture)
    monkeypatch.setattr(azure_capture, "preflight", lambda *a: {})
    monkeypatch.setattr(
        azure_capture,
        "images_from_deployment",
        lambda *a: {"application": "r/app@sha256:" + "a" * 64, "nats": "r/nats@sha256:" + "a" * 64},
    )
    monkeypatch.setattr(azure_capture, "check_fixture_capacity", lambda *a: {})
    monkeypatch.setattr(azure_capture, "park_plant", lambda *a: operations.append("park"))
    monkeypatch.setattr(azure_capture, "reset_writer", reset)

    if fail_reset:
        with pytest.raises(ValueError, match="ledger not preserved"):
            azure_capture.action(request_data, "reset", tmp_path)
    else:
        azure_capture.action(request_data, "reset", tmp_path)

    receipt = read(tmp_path / "evidence.json")
    assert operations == ["park", "writer-reset"] + ([] if fail_reset else ["prepare"])
    assert receipt["cleanup_confirmed"] is (not fail_reset)
    assert (receipt.get("reset") == "pass") is (not fail_reset)


def test_catalogue_pins_saved_review_without_promoting_qualification(tmp_path, monkeypatch):
    import azure_capture_catalogue as catalogue
    from azure_campaign import file_hash

    monkeypatch.setattr(catalogue, "ROOT", tmp_path)
    monkeypatch.setattr(catalogue, "SOURCES", [])
    monkeypatch.setattr(
        catalogue, "file_hash", lambda path: file_hash(path) if path.is_file() else "0" * 64
    )
    review_path = tmp_path / "review.json"
    review = {
        "kind": "engineering_qualification_reconciliation_not_execution_authority",
        "formal_ready": False,
        "deployment_authorized": False,
        "remaining": ["Confirm automated reset on the actual deployment"],
    }
    review_path.write_text(json.dumps(review), encoding="utf-8")

    adapter = catalogue.registration(tmp_path / "catalogue", evidence_review=review_path)

    qualification = read(tmp_path / "catalogue/qualification.json")
    assert "scripts/e1_completion.py" in {item["path"] for item in adapter["inputs"]}
    assert qualification["status"] == "requires_deployment_qualification"
    assert qualification["remaining"] == review["remaining"]
    assert qualification["evidence_review"] == {
        "path": "review.json",
        "sha256": file_hash(review_path),
    }
    assert qualification["evidence_review"] in adapter["inputs"]
    assert adapter["qualification"]["sha256"] == file_hash(
        tmp_path / "catalogue/qualification.json"
    )


@pytest.mark.parametrize(
    "field,value", [("formal_ready", True), ("deployment_authorized", True), ("remaining", [])]
)
def test_catalogue_refuses_review_that_claims_readiness_or_omits_gaps(
    tmp_path, monkeypatch, field, value
):
    import azure_capture_catalogue as catalogue
    from azure_campaign import file_hash

    monkeypatch.setattr(catalogue, "ROOT", tmp_path)
    monkeypatch.setattr(catalogue, "SOURCES", [])
    monkeypatch.setattr(
        catalogue, "file_hash", lambda path: file_hash(path) if path.is_file() else "0" * 64
    )
    review = {
        "kind": "engineering_qualification_reconciliation_not_execution_authority",
        "formal_ready": False,
        "deployment_authorized": False,
        "remaining": ["Current deployment checks"],
        field: value,
    }
    review_path = tmp_path / "review.json"
    review_path.write_text(json.dumps(review), encoding="utf-8")

    with pytest.raises(ValueError, match="qualification gaps"):
        catalogue.registration(tmp_path / "catalogue", evidence_review=review_path)

    assert not (tmp_path / "catalogue").exists()


def test_fixture_enables_capture_bound_worker_tracking_and_mounts_its_helper(request_data):
    images = {k: "example.org/" + k + "@sha256:" + "a" * 64 for k in ("application", "nats")}

    rendered = documents(request_data, images)

    worker = next(
        d
        for d in rendered["cloud"]
        if d["kind"] == "Deployment" and d["metadata"]["name"] == "worker"
    )
    env = {
        v["name"]: v["value"] for v in worker["spec"]["template"]["spec"]["containers"][0]["env"]
    }
    code = next(
        d
        for d in rendered["cloud"]
        if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "capture-code"
    )
    assert env["E1_CAPTURE_ID"] == request_data["request_sha256"]
    assert "e1_completion.py" in code["data"]

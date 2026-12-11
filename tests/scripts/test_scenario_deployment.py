"""D1-D3 render/transport checks run offline and do not touch Kubernetes or Azure."""

import copy
import json
from pathlib import Path

import pytest
from scenario_deployment import (
    authority,
    build_plan,
    load_config,
    mqtt_password_hash,
    new_trust,
    validate_images,
)


@pytest.mark.parametrize(
    "scenario,zones,command,monitor",
    [
        ("D1", {"edge", "private"}, "private", "private"),
        ("D2", {"edge", "private", "cloud"}, "private", "cloud"),
        ("D3", {"edge", "cloud"}, "cloud", "cloud"),
    ],
)
def test_scenario_has_agreed_placements(scenario, zones, command, monitor):
    cfg = load_config(Path(f"config/deployments/azure/{scenario.lower()}.json"))
    plan = build_plan(cfg)
    assert set(plan["zones"]) == zones
    assert authority(cfg) == command
    assert plan["monitoring"] == monitor
    assert "actuation-signal-publisher" in plan["zones"]["edge"]
    assert "actuation-event-validator" in plan["zones"][command]
    if scenario == "D2":
        assert "actuation-event-validator" not in plan["zones"]["cloud"]
        assert plan["mqtt_links"][1]["topics"] == cfg["public_mqtt_topics"]


def test_forbid_wildcard_export_of_all_private_topics():
    cfg = load_config(Path("config/deployments/azure/d2.json"))
    cfg["public_mqtt_topics"] = ["#"]
    with pytest.raises(ValueError):
        build_plan(cfg)


def test_all_remote_services_are_inside_the_protected_overlay():
    cfg = load_config(Path("config/deployments/azure/d3.json"))
    plan = build_plan(cfg)
    assert all(
        f["destination"].startswith("10.200.")
        for f in plan["flows"]
        if f["purpose"] != "openstack-api"
    )
    assert not any(f["port"] == 4222 for f in plan["flows"])
    assert not any(f["port"] == 5672 for f in plan["flows"])


def test_image_catalogue_requires_immutable_references():
    images = {
        k: "example.invalid/" + k + "@sha256:" + "1" * 64
        for k in [
            "application",
            "nats",
            "nats-exporter",
            "rabbitmq",
            "mosquitto",
            "prometheus",
            "grafana",
            "kube-state-metrics",
        ]
    }
    validate_images(images)
    images["application"] = "eirvah:latest"
    with pytest.raises(ValueError):
        validate_images(images)


def test_mosquitto_password_hash_is_native_pbkdf2_without_plaintext():
    value = mqtt_password_hash("test-account", "a-long-random-test-password")
    assert value.startswith("test-account:$7$100000$")
    assert "a-long-random-test-password" not in value


def test_trust_keeps_approval_private_and_removes_dev_accounts():
    cfg = load_config(Path("config/deployments/azure/d2.json"))
    state = new_trust(cfg)
    assert "actuation" not in state["zones"]["cloud"]
    assert (
        state["zones"]["edge"]["actuation"]["data"]["approval-key"]
        == state["zones"]["private"]["actuation"]["data"]["approval-key"]
    )
    for z in ("edge", "private"):
        import base64

        definitions = json.loads(
            base64.b64decode(state["zones"][z]["actuation"]["data"]["definitions.json"])
        )
        assert "eirvah" not in {u["name"] for u in definitions["users"]}
        assert all(u.get("tags") != "administrator" for u in definitions["users"])


@pytest.mark.parametrize("scenario", ["D1", "D2", "D3"])
def test_rendered_manifests_match_plan_without_development_credentials(scenario):
    from scenario_deployment import documents

    cfg = load_config(Path(f"config/deployments/azure/{scenario.lower()}.json"))
    images = {
        k: "example.invalid/" + k + "@sha256:" + "1" * 64
        for k in [
            "application",
            "nats",
            "nats-exporter",
            "rabbitmq",
            "mosquitto",
            "prometheus",
            "grafana",
            "kube-state-metrics",
        ]
    }
    rendered = documents(cfg, images, new_trust(cfg))
    plan = build_plan(cfg)
    for zone, docs in rendered.items():
        assert {d["metadata"]["name"] for d in docs if d["kind"] == "Deployment"} == set(
            plan["zones"][zone]
        )
        assert "eirvah-dev-password" not in json.dumps(docs)
        assert "eirvah-dev-grafana" not in json.dumps(docs)
        for doc in docs:
            if doc["kind"] == "Service" and doc["spec"].get("type") == "NodePort":
                assert all(p["targetPort"] not in (1883, 5672, 4222) for p in doc["spec"]["ports"])
            if doc["kind"] == "Deployment":
                assert all(
                    "@sha256:" in c["image"] for c in doc["spec"]["template"]["spec"]["containers"]
                )
    if scenario == "D2":
        public = " ".join(d["metadata"]["name"] for d in rendered["cloud"])
        assert "actuation-security" not in public
        assert "actuation-event-validator" not in public


@pytest.fixture(scope="module")
def d2_bundle():
    from scenario_deployment import documents

    cfg = load_config(Path("config/deployments/azure/d2.json"))
    images = {
        k: "example.invalid/" + k + "@sha256:" + "1" * 64
        for k in [
            "application",
            "nats",
            "nats-exporter",
            "rabbitmq",
            "mosquitto",
            "prometheus",
            "grafana",
            "kube-state-metrics",
        ]
    }
    state = new_trust(cfg)
    return cfg, state, documents(cfg, images, state)


def test_every_object_is_owned_and_secret_references_resolve(d2_bundle):
    _cfg, _state, rendered = d2_bundle
    for _zone, docs in rendered.items():
        secrets = {d["metadata"]["name"]: d["data"] for d in docs if d["kind"] == "Secret"}
        ids = [(d["kind"], d["metadata"]["name"]) for d in docs]
        assert len(ids) == len(set(ids))
        for d in docs:
            assert d["metadata"]["labels"]["eirvah.uniza/purpose"] == "eirvah-azure-study"
            if d["kind"] == "Deployment":
                spec = d["spec"]["template"]["spec"]
                for c in spec["containers"]:
                    for entry in c.get("env", []):
                        ref = entry.get("valueFrom", {}).get("secretKeyRef")
                        if ref:
                            assert ref["key"] in secrets[ref["name"]]
                for volume in spec.get("volumes", []):
                    if "secret" in volume:
                        reference = volume["secret"]
                        assert reference["secretName"] in secrets
                        for item in reference.get("items", []):
                            assert item["key"] in secrets[reference["secretName"]]


def test_mqtt_bridge_is_one_way_verified_and_public_filter_is_specific(d2_bundle):
    import base64

    _cfg, _state, rendered = d2_bundle
    for zone, expected in [("edge", "10.200.0.30:30883"), ("private", "10.200.0.20:30883")]:
        secret = next(
            d
            for d in rendered[zone]
            if d["kind"] == "Secret" and d["metadata"]["name"] == "mqtt-link"
        )
        conf = base64.b64decode(secret["data"]["mosquitto.conf"]).decode()
        assert expected in conf
        assert "bridge_insecure false" in conf
        assert " out 1" in conf and " both " not in conf
        assert "bridge-ca.crt" in secret["data"]
        if zone == "private":
            assert "topic uniza/zilina/factory1/line_a/#" not in conf
    public = next(
        d
        for d in rendered["cloud"]
        if d["kind"] == "Secret" and d["metadata"]["name"] == "mqtt-link"
    )
    acl = base64.b64decode(public["data"]["acl"]).decode()
    assert "topic write uniza/zilina/factory1/line_a/#" not in acl


def test_hybrid_metrics_export_keeps_only_aggregates(d2_bundle):
    import yaml

    _cfg, _state, rendered = d2_bundle
    for zone in ("edge", "private"):
        data = next(
            d
            for d in rendered[zone]
            if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "prometheus-config"
        )["data"]
        prom = yaml.safe_load(data["prometheus.yml"])
        rules = yaml.safe_load(data["export-rules.yml"])
        filters = prom["remote_write"][0]["write_relabel_configs"]
        assert filters[0]["action"] == "keep"
        assert filters[1]["regex"] == "__name__|container|placement|scenario"
        assert all("sum by (container)" in r["expr"] for r in rules["groups"][0]["rules"])
        assert prom["remote_write"][0]["url"].startswith("http://10.200.0.20:30909/")


def test_repeated_apply_accepts_retained_credentials_but_refuses_changes(d2_bundle):
    from scenario_deployment import validate_existing

    cfg, _state, rendered = d2_bundle
    desired = rendered["edge"]
    validate_existing(cfg, "edge", copy.deepcopy(desired), desired)
    changed = copy.deepcopy(
        next(
            d
            for d in desired
            if d["kind"] == "Secret" and d["metadata"]["name"] == "actuation-security"
        )
    )
    changed["data"]["approval-key"] = "changed"
    with pytest.raises(ValueError, match="credentials"):
        validate_existing(cfg, "edge", [changed], desired)
    foreign = copy.deepcopy(desired[0])
    foreign["metadata"]["labels"] = {}
    with pytest.raises(ValueError, match="owned"):
        validate_existing(cfg, "edge", [foreign], desired)


def test_cluster_guard_rejects_default_context_and_other_realizations():
    from scenario_deployment import validate_cluster

    cfg = load_config(Path("config/deployments/azure/d3.json"))
    nodes = [
        {
            "metadata": {
                "name": "edge-" + suffix,
                "labels": {"eirvah.uniza/placement": "edge", "eirvah.uniza/scenario": "D3"},
            },
            "status": {"conditions": [{"type": "Ready", "status": "True"}]},
        }
        for suffix in ("control", "worker-1", "worker-2")
    ]
    validate_cluster(cfg, "edge", "https://10.200.0.10:6443", nodes)
    with pytest.raises(ValueError):
        validate_cluster(cfg, "edge", "https://127.0.0.1:6443", nodes)
    nodes[0]["metadata"]["labels"]["eirvah.uniza/scenario"] = "D1"
    with pytest.raises(ValueError):
        validate_cluster(cfg, "edge", "https://10.200.0.10:6443", nodes)


def test_apply_without_execution_flag_does_not_invoke_kubectl(monkeypatch):
    from scenario_deployment import main

    monkeypatch.setattr(
        "scenario_deployment.subprocess.run", lambda *a, **k: pytest.fail("must remain offline")
    )
    monkeypatch.setattr(
        "scenario_deployment.retained_trust", lambda *a, **k: pytest.fail("must not create trust")
    )
    assert main(["apply", "--config", "config/deployments/azure/d3.json"]) == 0


def test_private_output_is_restricted_and_retained_trust_does_not_rotate(tmp_path):
    from scenario_deployment import ROOT, private_directory, retained_trust

    with pytest.raises(ValueError):
        private_directory(ROOT / "deploy/bootstrap/generated-test-secret")
    cfg = load_config(Path("config/deployments/azure/d3.json"))
    first = retained_trust(cfg, tmp_path)
    assert retained_trust(cfg, tmp_path) == first
    cfg["id"] = "another-session"
    with pytest.raises(ValueError):
        retained_trust(cfg, tmp_path)


def test_native_password_format_matches_independent_pbkdf2_check():
    import base64
    import hashlib

    encoded = mqtt_password_hash("account", "test-password")
    _, mode, iterations, salt, digest = encoded.split(":", 1)[1].split("$")
    assert mode == "7"
    assert hashlib.pbkdf2_hmac(
        "sha512", b"test-password", base64.b64decode(salt), int(iterations), 64
    ) == base64.b64decode(digest)


def test_configuration_ids_cannot_inject_broker_directives():
    cfg = load_config(Path("config/deployments/azure/d3.json"))
    cfg["id"] = "session\nallow_anonymous true"
    with pytest.raises(ValueError):
        build_plan(cfg)


def test_repository_root_cannot_be_a_secret_directory():
    from scenario_deployment import ROOT, private_directory

    with pytest.raises(ValueError):
        private_directory(ROOT)


def test_multi_cluster_apply_preflights_every_cluster_before_mutation(d2_bundle, monkeypatch):
    from scenario_deployment import OVERLAY, apply

    cfg, _, rendered = d2_bundle
    cfg = copy.deepcopy(cfg)
    cfg["public_exports_approved"] = True
    calls = []

    def fake_invoke(config, zone, *args, payload=None, timeout=120):
        calls.append((zone, args[0], payload))
        if args[0] == "config":
            return "https://" + OVERLAY[zone + "-control"] + ":6443"
        if args[:2] == ("get", "nodes"):
            nodes = [
                {
                    "metadata": {
                        "name": zone + "-" + suffix,
                        "labels": {"eirvah.uniza/placement": zone, "eirvah.uniza/scenario": "D2"},
                    },
                    "status": {"conditions": [{"type": "Ready", "status": "True"}]},
                }
                for suffix in ("control", "worker-1", "worker-2")
            ]
            return json.dumps({"items": nodes})
        if args[0] == "get":
            return json.dumps({"items": []})
        return ""

    monkeypatch.setattr("scenario_deployment.sys.platform", "linux")
    monkeypatch.setattr("scenario_deployment.invoke", fake_invoke)
    apply(cfg, rendered, execute=True)
    first = next(i for i, (_, command, _) in enumerate(calls) if command == "apply")
    assert {zone for zone, command, _ in calls[:first] if command == "config"} == {
        "edge",
        "private",
        "cloud",
    }
    assert [zone for zone, command, _ in calls if command == "apply"] == [
        "cloud",
        "private",
        "edge",
    ]
    assert all(c[1] not in ("delete", "replace") for c in calls)


def test_hybrid_apply_refuses_unapproved_exports_before_network_calls(d2_bundle, monkeypatch):
    from scenario_deployment import apply

    cfg, _, rendered = d2_bundle
    monkeypatch.setattr("scenario_deployment.sys.platform", "linux")
    monkeypatch.setattr(
        "scenario_deployment.invoke",
        lambda *a, **k: pytest.fail("must refuse before network calls"),
    )
    with pytest.raises(ValueError, match="export policy"):
        apply(cfg, rendered, execute=True)

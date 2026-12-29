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


def selected_nodes(zone="cloud", scenario="D3"):
    octet = {"edge": 100, "cloud": 102, "private": 104}[zone]
    return [
        {
            "metadata": {
                "name": zone + "-" + suffix,
                "labels": {"eirvah.uniza/placement": zone, "eirvah.uniza/scenario": scenario},
            },
            "spec": {
                "podCIDR": f"10.{octet}.{index}.0/24",
                "podCIDRs": [f"10.{octet}.{index}.0/24"],
            },
            "status": {"conditions": [{"type": "Ready", "status": "True"}]},
        }
        for suffix, index in zip(("control", "worker-1", "worker-2"), (0, 7, 53), strict=True)
    ]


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
            nodes = selected_nodes(zone, "D2")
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
    for zone, command, payload in calls:
        if command == "apply":
            policy = next(d for d in payload["items"] if d["kind"] == "NetworkPolicy")
            sources = policy["spec"]["ingress"][1]["from"][2:]
            assert {p["ipBlock"]["cidr"] for p in sources} == {
                n["spec"]["podCIDR"].replace("/24", "/32") for n in selected_nodes(zone, "D2")
            }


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


@pytest.mark.parametrize("zone", ["edge", "private", "cloud"])
def test_nodeport_sources_use_actual_sparse_node_allocations_only(d2_bundle, zone):
    from scenario_deployment import bind_nodeport_sources

    docs = copy.deepcopy(d2_bundle[2][zone])
    policy = next(d for d in docs if d["kind"] == "NetworkPolicy")
    original = copy.deepcopy(policy["spec"])
    nodes = selected_nodes(zone, "D2")

    bind_nodeport_sources(zone, nodes, docs)

    ingress = policy["spec"]["ingress"]
    assert ingress[0] == original["ingress"][0]
    assert ingress[1]["ports"] == original["ingress"][1]["ports"]
    assert ingress[1]["from"][:2] == original["ingress"][1]["from"]
    assert {p["ipBlock"]["cidr"] for p in ingress[1]["from"][2:]} == {
        n["spec"]["podCIDR"].replace("/24", "/32") for n in nodes
    }


@pytest.mark.parametrize(
    "bad_cidr", [None, "invalid", "10.102.0.1/24", "10.102.0.0/25", "10.100.0.0/24", "fd00::/64"]
)
def test_nodeport_sources_reject_unknown_or_wrong_allocations(d2_bundle, bad_cidr):
    from scenario_deployment import bind_nodeport_sources

    docs = copy.deepcopy(d2_bundle[2]["cloud"])
    original = copy.deepcopy(docs)
    nodes = selected_nodes()
    nodes[0]["spec"] = {"podCIDR": bad_cidr}

    with pytest.raises(ValueError):
        bind_nodeport_sources("cloud", nodes, docs)

    assert docs == original


@pytest.mark.parametrize("mutation", ["duplicate", "dual-stack", "missing-node"])
def test_nodeport_sources_reject_ambiguous_node_allocations(d2_bundle, mutation):
    from scenario_deployment import bind_nodeport_sources

    docs = copy.deepcopy(d2_bundle[2]["cloud"])
    nodes = selected_nodes()
    if mutation == "duplicate":
        nodes[1]["spec"] = copy.deepcopy(nodes[0]["spec"])
    elif mutation == "dual-stack":
        nodes[0]["spec"]["podCIDRs"].append("fd00::/64")
    else:
        nodes.pop()

    with pytest.raises(ValueError):
        bind_nodeport_sources("cloud", nodes, docs)


def test_nodeport_sources_replace_stale_gateways_on_reapply(d2_bundle):
    from scenario_deployment import bind_nodeport_sources

    docs = copy.deepcopy(d2_bundle[2]["cloud"])
    bind_nodeport_sources("cloud", selected_nodes(), docs)
    new_nodes = selected_nodes()
    new_nodes[1]["spec"] = {"podCIDR": "10.102.19.0/24"}

    bind_nodeport_sources("cloud", new_nodes, docs)

    policy = next(d for d in docs if d["kind"] == "NetworkPolicy")
    sources = {e["ipBlock"]["cidr"] for e in policy["spec"]["ingress"][1]["from"]}
    assert "10.102.19.0/32" in sources
    assert "10.102.7.0/32" not in sources
    assert len(sources) == 5


def test_nodeport_sources_refuse_changed_port_boundary(d2_bundle):
    from scenario_deployment import bind_nodeport_sources

    docs = copy.deepcopy(d2_bundle[2]["cloud"])
    policy = next(d for d in docs if d["kind"] == "NetworkPolicy")
    policy["spec"]["ingress"][1]["ports"].append({"protocol": "TCP", "port": 5672})

    with pytest.raises(ValueError, match="ports require review"):
        bind_nodeport_sources("cloud", selected_nodes(), docs)


def test_apply_aborts_before_any_mutation_if_last_cluster_has_no_pod_cidr(d2_bundle, monkeypatch):
    from scenario_deployment import OVERLAY, apply

    cfg = copy.deepcopy(d2_bundle[0])
    cfg["public_exports_approved"] = True
    original = copy.deepcopy(d2_bundle[2])
    reads = []

    def fake_invoke(config, zone, *args, **kwargs):
        reads.append((zone, args[0]))
        if args[0] == "config":
            return f"https://{OVERLAY[zone + '-control']}:6443"
        if args[:2] == ("get", "nodes"):
            nodes = selected_nodes(zone, "D2")
            if zone == "cloud":
                nodes[0].pop("spec")
            return json.dumps({"items": nodes})
        if args[0] == "get":
            return json.dumps({"items": []})
        pytest.fail("No mutations allowed after incomplete inventory")

    monkeypatch.setattr("scenario_deployment.sys.platform", "linux")
    monkeypatch.setattr("scenario_deployment.invoke", fake_invoke)

    with pytest.raises(ValueError, match="advertise an IPv4"):
        apply(cfg, d2_bundle[2], execute=True)

    assert all(command in ("config", "get") for _, command in reads)
    assert d2_bundle[2] == original


def test_apply_without_execution_never_discovers_node_addresses(d2_bundle, monkeypatch, capsys):
    from scenario_deployment import apply

    monkeypatch.setattr(
        "scenario_deployment.invoke", lambda *a, **k: pytest.fail("Must remain offline")
    )

    apply(d2_bundle[0], d2_bundle[2], execute=False)

    assert "NOT EXECUTED" in capsys.readouterr().out


def test_mqtt_acl_is_mounted_as_a_real_readonly_file_in_every_zone(d2_bundle):
    import base64

    rendered = d2_bundle[2]

    configs = []
    for docs in rendered.values():
        deployment = next(
            d for d in docs if d["kind"] == "Deployment" and d["metadata"]["name"] == "mosquitto"
        )
        secret = next(
            d for d in docs if d["kind"] == "Secret" and d["metadata"]["name"] == "mqtt-link"
        )
        configs.append(
            (
                deployment["spec"]["template"]["spec"]["containers"][0],
                base64.b64decode(secret["data"]["mosquitto.conf"]).decode(),
            )
        )

    for container, config in configs:
        assert "acl_file /run/mqtt-acl\n" in config
        assert [m for m in container["volumeMounts"] if m["mountPath"] == "/run/mqtt-acl"] == [
            {"name": "link-tls", "mountPath": "/run/mqtt-acl", "subPath": "acl", "readOnly": True}
        ]


def test_inspection_receipts_use_scoped_credentials_and_exact_publish_topic(d2_bundle):
    import base64

    edge = d2_bundle[2]["edge"]
    deployment = next(
        d
        for d in edge
        if d["kind"] == "Deployment" and d["metadata"]["name"] == "modbus-data-subscriber"
    )
    secret = next(d for d in edge if d["kind"] == "Secret" and d["metadata"]["name"] == "mqtt-link")

    env = {e["name"]: e for e in deployment["spec"]["template"]["spec"]["containers"][0]["env"]}
    acl = base64.b64decode(secret["data"]["acl"]).decode()
    consumer = acl.split("user consumer\n", 1)[1].split("user ", 1)[0]

    assert env["MODBUS_DATA_SUBSCRIBER_MQTT_USERNAME"]["value"] == "consumer"
    assert env["MODBUS_DATA_SUBSCRIBER_MQTT_PASSWORD"]["valueFrom"] == {
        "secretKeyRef": {"name": "mqtt-clients", "key": "consumer-password"}
    }
    assert [line for line in consumer.splitlines() if line.startswith("topic write")] == [
        "topic write uniza/zilina/factory1/line_a/inspector/inspector_01/inspection_receipt"
    ]


def test_rabbitmq_restarts_preserve_cookie_contents_but_restore_owner_only_access(d2_bundle):
    docs = d2_bundle[2]["private"]
    deployment = next(
        d for d in docs if d["kind"] == "Deployment" and d["metadata"]["name"] == "rabbitmq"
    )

    pod = deployment["spec"]["template"]["spec"]
    init = next(c for c in pod["initContainers"] if c["name"] == "rabbitmq-cookie-permissions")

    assert pod["securityContext"]["fsGroupChangePolicy"] == "OnRootMismatch"
    assert init["image"] == pod["containers"][0]["image"]
    assert init["securityContext"] == {"runAsUser": 999, "runAsGroup": 999}
    assert init["command"] == [
        "sh",
        "-ec",
        "if [ -f /var/lib/rabbitmq/.erlang.cookie ]; then chmod 600 /var/lib/rabbitmq/.erlang.cookie; fi",
    ]
    assert init["volumeMounts"] == [{"name": "broker-storage", "mountPath": "/var/lib/rabbitmq"}]

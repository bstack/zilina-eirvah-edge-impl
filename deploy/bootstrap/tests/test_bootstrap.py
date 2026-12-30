"""Inventory generation and invocation must remain offline until explicitly executed."""

import json
from pathlib import Path

import pytest
from infra_bootstrap import build_inventory, build_variables, main


def azure(scenario="D3"):
    nodes = {
        "driver": dict(
            group="driver",
            role="experiment_driver",
            private_ip="10.80.40.10",
            public_ip="192.0.2.10",
            username="researcher",
        )
    }
    groups = ["edge"] + (["cloud"] if scenario != "D1" else [])
    for group in groups:
        for suffix, role, last in [
            ("control", "control_plane", 10),
            ("worker-1", "worker", 11),
            ("worker-2", "worker", 12),
        ]:
            nodes[f"{group}-{suffix}"] = dict(
                group=group,
                role=role,
                private_ip=f"10.80.{10 if group == 'edge' else 20}.{last}",
                public_ip="192.0.2.20",
                username="researcher",
            )
    if scenario != "D3":
        nodes["openstack"] = dict(
            group="openstack",
            role="openstack_host",
            private_ip="10.80.30.10",
            public_ip="192.0.2.30",
            username="researcher",
        )
    return dict(scenario=scenario, nodes=nodes, ssh_jump_host="192.0.2.10")


def private():
    return {
        name: dict(role=role, private_ip=f"10.92.0.{last}", lab_floating_ip=f"10.90.0.{last}")
        for name, role, last in [
            ("control", "control_plane", 10),
            ("worker-1", "worker", 11),
            ("worker-2", "worker", 12),
        ]
    }


def test_d3_builds_two_clusters_and_no_openstack():
    inventory = build_inventory(azure())
    assert len(inventory["all"]["children"]["k3s_servers"]["hosts"]) == 2
    assert len(inventory["all"]["children"]["k3s_agents"]["hosts"]) == 4
    assert inventory["all"]["children"]["openstack_hosts"]["hosts"] == {}
    host = inventory["all"]["children"]["k3s_servers"]["hosts"]["edge-control"]
    assert "ProxyJump=researcher@192.0.2.10" in host["ansible_ssh_common_args"]
    assert host["k3s_node_ip"] == "10.80.10.10"


def test_d1_can_render_before_private_guests_exist():
    inventory = build_inventory(azure("D1"))
    assert len(inventory["all"]["children"]["k3s_servers"]["hosts"]) == 1
    assert "openstack" in inventory["all"]["children"]["openstack_hosts"]["hosts"]


def test_hybrid_private_guests_use_two_hop_ssh_but_private_node_ips():
    inventory = build_inventory(azure("D2"), private())
    host = inventory["all"]["children"]["k3s_servers"]["hosts"]["private-control"]
    assert host["ansible_host"] == "10.90.0.10"
    assert host["k3s_node_ip"] == "10.92.0.10"
    assert host["ansible_user"] == "ubuntu"
    assert "192.0.2.10,researcher@10.80.30.10" in host["ansible_ssh_common_args"]
    assert len(inventory["all"]["children"]["k3s_servers"]["hosts"]) == 3


@pytest.mark.parametrize("mutation", ["scenario", "missing", "role", "loopback", "user", "jump"])
def test_rejects_mismatched_or_unsafe_host_inventory(mutation):
    data = azure()
    if mutation == "scenario":
        data["scenario"] = "D4"
    elif mutation == "missing":
        del data["nodes"]["edge-worker-2"]
    elif mutation == "role":
        data["nodes"]["edge-control"]["role"] = "worker"
    elif mutation == "loopback":
        data["nodes"]["edge-control"]["private_ip"] = "127.0.0.1"
    elif mutation == "user":
        data["nodes"]["driver"]["username"] = "bad;command"
    elif mutation == "jump":
        data["ssh_jump_host"] = "192.0.2.99"
    with pytest.raises(ValueError):
        build_inventory(data)


def test_rejects_private_guests_in_public_only_scenario():
    with pytest.raises(ValueError, match="D3"):
        build_inventory(azure(), private())


def test_rejects_overlapping_or_wrong_private_addresses():
    data = private()
    data["worker-1"]["private_ip"] = "10.80.10.11"
    with pytest.raises(ValueError):
        build_inventory(azure("D1"), data)


def test_variables_are_pinned_and_disk_formatting_is_opt_in():
    variables = build_variables("D1")
    assert variables["k3s_version"].startswith("v1.")
    assert len(variables["k3s_sha256"]) == 64
    assert variables["openstack_format_blank_disk"] is False
    assert "password" not in json.dumps(variables).lower()


def test_run_defaults_to_printing_without_running_a_process(tmp_path, monkeypatch, capsys):
    inventory = tmp_path / "inventory.json"
    variables = tmp_path / "vars.json"
    inventory.write_text(json.dumps(build_inventory(azure())))
    variables.write_text(json.dumps(build_variables("D3")))
    monkeypatch.setattr(
        "infra_bootstrap.subprocess.run", lambda *a, **k: pytest.fail("must stay offline")
    )
    assert (
        main(
            ["run", "--inventory", str(inventory), "--vars-file", str(variables), "--stage", "k3s"]
        )
        == 0
    )
    assert "ansible-playbook" in capsys.readouterr().out


def test_missing_inputs_are_reported_without_execution(tmp_path):
    assert (
        main(
            [
                "run",
                "--inventory",
                str(tmp_path / "missing"),
                "--vars-file",
                str(tmp_path / "missing-vars"),
                "--stage",
                "k3s",
            ]
        )
        == 2
    )


def test_render_refuses_to_partially_overwrite_an_existing_directory(tmp_path):
    source = tmp_path / "azure.json"
    source.write_text(json.dumps(azure()))
    output = tmp_path / "rendered"
    output.mkdir()
    (output / "bootstrap-vars.json").write_text("existing")
    assert main(["render", "--azure-output", str(source), "--output-dir", str(output)]) == 2
    assert not (output / "inventory.json").exists()
    assert (output / "bootstrap-vars.json").read_text() == "existing"


def test_private_scenario_requires_guest_inventory_before_k3s(tmp_path):
    inventory = tmp_path / "inventory.json"
    variables = tmp_path / "vars.json"
    inventory.write_text(json.dumps(build_inventory(azure("D1"))))
    variables.write_text(json.dumps(build_variables("D1")))
    assert (
        main(
            ["run", "--inventory", str(inventory), "--vars-file", str(variables), "--stage", "k3s"]
        )
        == 2
    )


def test_explicit_execution_is_still_refused_on_windows(tmp_path, monkeypatch):
    inventory = tmp_path / "inventory.json"
    variables = tmp_path / "vars.json"
    inventory.write_text(json.dumps(build_inventory(azure())))
    variables.write_text(json.dumps(build_variables("D3")))
    monkeypatch.setattr("infra_bootstrap.sys.platform", "win32")
    monkeypatch.setattr(
        "infra_bootstrap.subprocess.run", lambda *a, **k: pytest.fail("must stay offline")
    )
    assert (
        main(
            [
                "run",
                "--inventory",
                str(inventory),
                "--vars-file",
                str(variables),
                "--stage",
                "k3s",
                "--execute",
            ]
        )
        == 2
    )


def test_render_reads_powershell_utf16_output(tmp_path):
    source = tmp_path / "azure.json"
    source.write_text(json.dumps(azure()), encoding="utf-16")
    output = tmp_path / "inputs"
    assert main(["render", "--azure-output", str(source), "--output-dir", str(output)]) == 0
    assert json.loads((output / "inventory.json").read_text())["all"]["vars"]["scenario"] == "D3"


def test_templates_keep_tokens_private_and_match_kvm_tls_profile():
    import base64

    import jinja2
    import yaml

    environment = jinja2.Environment(undefined=jinja2.StrictUndefined)
    environment.filters["to_json"] = json.dumps
    environment.filters["b64decode"] = lambda s: base64.b64decode(s).decode()
    root = Path("deploy/bootstrap/roles")
    context = {
        **build_variables("D1"),
        "inventory_hostname": "edge-control",
        "protected_ip": "10.200.0.10",
        "expected_role": "control_plane",
        "cluster_name": "edge",
        "k3s_node_ip": "10.80.10.10",
        "k3s_cluster_cidr": "10.100.0.0/16",
        "k3s_service_cidr": "10.101.0.0/16",
        "k3s_server_ip": "10.80.10.10",
        "k3s_server_host": "edge-control",
        "hostvars": {
            "edge-control": {
                "k3s_join_token": {"content": base64.b64encode(b"test-join-token").decode()}
            }
        },
    }
    context.update(
        {
            "protected_private_key": {"content": base64.b64encode(b"test-private-key").decode()},
            "protected_hub_endpoint": "192.0.2.10",
            "groups": {"protected_nodes": ["driver", "edge-control"]},
        }
    )
    context["hostvars"]["driver"] = {
        "protected_public_key": {"stdout": "test-public-key"},
        "protected_ip": "10.200.0.1",
    }
    context["hostvars"]["edge-control"].update(
        {"protected_ip": "10.200.0.10", "protected_public_key": {"stdout": "test-public-key"}}
    )
    rendered = {}
    for path in root.rglob("*.j2"):
        text = environment.from_string(path.read_text(encoding="utf-8")).render(context)
        if path.name.endswith(("yaml.j2", "yml.j2")):
            rendered[path.name] = yaml.safe_load(text)
    assert rendered["agent.yaml.j2"]["token"] == "test-join-token"
    assert rendered["agent.yaml.j2"]["server"] == "https://10.80.10.10:6443"
    assert rendered["server.yaml.j2"]["write-kubeconfig-mode"] == "0600"
    assert "token" not in rendered["server.yaml.j2"]
    assert rendered["globals.yml.j2"]["openstack_tag"] == "2026.2-ubuntu-noble"
    assert rendered["globals.yml.j2"]["nova_compute_virt_type"] == "kvm"
    assert rendered["globals.yml.j2"]["kolla_enable_tls_internal"] is True
    assert rendered["globals.yml.j2"]["neutron_external_interface"] != "eth0"


def test_kolla_rerun_preserves_existing_secrets_and_ca():
    import yaml

    tasks = yaml.safe_load(Path("deploy/bootstrap/roles/openstack/tasks/main.yml").read_text())
    password_copy = next(t for t in tasks if t["name"].startswith("Copy upstream password"))
    certificate = next(t for t in tasks if t["name"].startswith("Generate the internal CA"))
    assert password_copy["ansible.builtin.copy"]["force"] is False
    assert password_copy["no_log"] is True
    assert (
        certificate["ansible.builtin.command"]["creates"]
        == "/etc/kolla/certificates/haproxy-internal.pem"
    )
    assert certificate["no_log"] is True


def test_all_playbooks_and_role_tasks_are_valid_yaml():
    import yaml

    paths = list(Path("deploy/bootstrap").rglob("*.yml"))
    assert len(paths) >= 8
    for path in paths:
        parsed = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert isinstance(parsed, list), path
        assert all(isinstance(item, dict) and "name" in item for item in parsed), path


def test_driver_controller_mode_avoids_a_self_ssh_jump():
    inv = build_inventory(azure("D2"), private(), controller_on_driver=True)
    children = inv["all"]["children"]
    assert children["driver_hosts"]["hosts"]["driver"]["ansible_connection"] == "local"
    assert "ansible_ssh_common_args" not in children["k3s_servers"]["hosts"]["edge-control"]
    assert (
        children["k3s_servers"]["hosts"]["private-control"]["ansible_ssh_common_args"]
        == "-o ProxyJump=researcher@10.80.30.10"
    )
    assert children["k3s_servers"]["hosts"]["private-control"]["protected_ip"] == "10.200.0.30"


def test_protected_flow_plan_never_opens_nats_or_plain_amqp():
    variables = build_variables("D2")
    assert not any(flow["port"] in (4222, 5672, 1883) for flow in variables["protected_flows"])
    assert any(
        flow["destination"] == "10.89.0.3" and flow["port"] == 5000
        for flow in variables["protected_flows"]
    )


@pytest.mark.parametrize(
    "size,enabled",
    [
        ("Standard_D2s_v6", True),
        ("Standard_D4s_v6", True),
        ("Standard_D2s_v5", False),
        ("Standard_E8s_v5", False),
        (None, False),
    ],
)
def test_vxlan_correction_is_selected_by_verified_azure_host_size(size, enabled):
    source = azure()
    for node in source["nodes"].values():
        node["size"] = size

    inventory = build_inventory(source)

    assert inventory["all"]["vars"]["k3s_disable_vxlan_tx_checksum_offload"] is False
    groups = inventory["all"]["children"]
    hosts = {**groups["k3s_servers"]["hosts"], **groups["k3s_agents"]["hosts"]}
    assert len(hosts) == 6
    assert all(h["k3s_disable_vxlan_tx_checksum_offload"] is enabled for h in hosts.values())
    assert "k3s_disable_vxlan_tx_checksum_offload" not in groups["driver_hosts"]["hosts"]["driver"]


def test_vxlan_correction_does_not_spread_to_other_sizes_or_private_guests():
    source = azure("D2")
    source["nodes"]["edge-control"]["size"] = "Standard_D2s_v6"

    inventory = build_inventory(source, private())

    groups = inventory["all"]["children"]
    hosts = {**groups["k3s_servers"]["hosts"], **groups["k3s_agents"]["hosts"]}
    assert {
        name for name, h in hosts.items() if h.get("k3s_disable_vxlan_tx_checksum_offload", False)
    } == {"edge-control"}


def test_vxlan_persistent_rule_targets_only_the_known_interface_and_feature():
    import shlex

    rule = Path(
        "deploy/bootstrap/roles/k3s_network/files/90-eirvah-flannel-checksum.rules"
    ).read_text()

    action = next(line for line in rule.splitlines() if line.startswith("ACTION"))
    command = action.split('RUN+="', 1)[1].rstrip('"')

    assert 'SUBSYSTEM=="net"' in action
    assert 'KERNEL=="flannel.1"' in action
    assert shlex.split(command) == [
        "/usr/sbin/ethtool",
        "-K",
        "%k",
        "tx-checksum-ip-generic",
        "off",
    ]


def test_vxlan_setup_runs_after_workers_join_and_before_cluster_verification():
    import yaml

    plays = yaml.safe_load(Path("deploy/bootstrap/k3s.yml").read_text())

    network_index = next(
        i
        for i, play in enumerate(plays)
        if any(
            isinstance(role, dict) and role.get("role") == "k3s_network"
            for role in play.get("roles", [])
        )
    )

    assert plays[network_index - 1]["hosts"] == "k3s_agents"
    assert plays[network_index + 1]["roles"] == ["k3s_verify"]
    assert plays[network_index]["hosts"] == "k3s_nodes"
    assert (
        plays[network_index]["roles"][0]["when"]
        == "k3s_disable_vxlan_tx_checksum_offload | default(false) | bool"
    )


def test_vxlan_verify_does_not_repair_or_install_settings():
    import yaml

    tasks = yaml.safe_load(Path("deploy/bootstrap/roles/k3s_network/tasks/verify.yml").read_text())

    commands = [t["ansible.builtin.command"] for t in tasks if "ansible.builtin.command" in t]

    assert commands == ["/usr/sbin/ethtool --show-features flannel.1"]
    assert all("ansible.builtin.apt" not in t and "ansible.builtin.copy" not in t for t in tasks)
    assert any("ansible.builtin.slurp" in t for t in tasks)
    assert any("ansible.builtin.assert" in t for t in tasks)


@pytest.mark.parametrize(
    "case,allowed",
    [
        ("clean", True),
        ("imds", True),
        ("nested-imds", True),
        ("unknown-warning", False),
        ("mixed-warning", False),
        ("error", False),
        ("nested-error", False),
        ("severity", False),
        ("running", False),
        ("disabled", False),
        ("fatal-exit", False),
        ("unexplained-exit-two", False),
        ("other-cloud", False),
        ("missing-errors", False),
        ("bad-warning-type", False),
    ],
)
def test_cloud_init_policy_is_applied_by_the_actual_preflight_expression(case, allowed):
    import importlib.util

    import jinja2
    import yaml

    plugin = Path("deploy/bootstrap/filter_plugins/eirvah_cloud_init.py")
    spec = importlib.util.spec_from_file_location("eirvah_cloud_init", plugin)
    policy = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(policy)
    status = {"status": "done", "errors": [], "recoverable_errors": {}, "datasource": "azure"}
    rc = 0
    if case in {"imds", "nested-imds", "mixed-warning", "other-cloud"}:
        status["recoverable_errors"] = {"WARNING": [policy.IMDS_WARNING]}
        rc = 2
    if case == "nested-imds":
        status["init"] = {"errors": [], "recoverable_errors": {"WARNING": [policy.IMDS_WARNING]}}
    elif case == "unknown-warning":
        status["recoverable_errors"] = {"WARNING": ["Some other recoverable warning"]}
    elif case == "mixed-warning":
        status["recoverable_errors"]["WARNING"].append("Permission denied")
    elif case == "error":
        status["errors"] = ["Package install failed"]
    elif case == "nested-error":
        status["modules-final"] = {"errors": ["runcmd failed"]}
    elif case == "severity":
        status["recoverable_errors"] = {"ERROR": []}
    elif case in {"running", "disabled"}:
        status["status"] = case
    elif case == "fatal-exit":
        rc = 1
    elif case == "unexplained-exit-two":
        rc = 2
    elif case == "other-cloud":
        status["datasource"] = "nocloud"
    elif case == "missing-errors":
        del status["errors"]
    elif case == "bad-warning-type":
        status["recoverable_errors"] = {"WARNING": policy.IMDS_WARNING}
    tasks = yaml.safe_load(Path("deploy/bootstrap/roles/preflight/tasks/main.yml").read_text())
    wait = next(t for t in tasks if t["name"] == "Wait for first-boot cloud-init")
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    env.filters["from_json"] = json.loads
    env.filters.update(policy.FilterModule().filters())
    expression = env.compile_expression(wait["failed_when"])

    failed = expression(bootstrap_cloud_init={"rc": rc, "stdout": json.dumps(status)})

    assert failed is not allowed
    assert wait["ansible.builtin.command"] == "cloud-init status --wait --format json"
    assert wait["changed_when"] is False


def test_accepted_cloud_init_diagnostics_remain_private_and_follow_host_ownership_checks():
    import yaml

    tasks = yaml.safe_load(Path("deploy/bootstrap/roles/preflight/tasks/main.yml").read_text())

    retained = next(t for t in tasks if t["name"].startswith("Retain completed cloud-init"))
    ownership = next(
        t for t in tasks if t["name"] == "Refuse hosts outside the selected scenario and role"
    )

    assert tasks.index(retained) > tasks.index(ownership)
    assert retained["ansible.builtin.copy"]["mode"] == "0600"
    assert retained["ansible.builtin.copy"]["dest"] == "/var/lib/eirvah-bootstrap/cloud-init.json"
    assert "bootstrap_cloud_init.rc" in retained["ansible.builtin.copy"]["content"]
    assert "bootstrap_cloud_init.stdout" in retained["ansible.builtin.copy"]["content"]


def test_malformed_cloud_init_output_is_not_accepted_by_the_preflight_expression():
    import importlib.util

    import jinja2
    import yaml

    spec = importlib.util.spec_from_file_location(
        "eirvah_cloud_init", Path("deploy/bootstrap/filter_plugins/eirvah_cloud_init.py")
    )
    policy = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(policy)
    tasks = yaml.safe_load(Path("deploy/bootstrap/roles/preflight/tasks/main.yml").read_text())
    wait = next(t for t in tasks if t["name"] == "Wait for first-boot cloud-init")
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    env.filters["from_json"] = json.loads
    env.filters.update(policy.FilterModule().filters())
    expression = env.compile_expression(wait["failed_when"])

    with pytest.raises(json.JSONDecodeError):
        expression(bootstrap_cloud_init={"rc": 0, "stdout": "status: done"})


@pytest.mark.parametrize(
    "value,allowed",
    [(0, True), (2, True), (1, False), (3, False), (-1, False), (False, False), (0.0, False)],
)
def test_cloud_init_return_codes_accept_integer_wrappers_but_not_coercible_values(value, allowed):
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "eirvah_cloud_init", Path("deploy/bootstrap/filter_plugins/eirvah_cloud_init.py")
    )
    policy = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(policy)

    class WrappedInt(int):
        pass

    code = WrappedInt(value) if type(value) is int else value
    status = {
        "status": "done",
        "errors": [],
        "datasource": "azure",
        "recoverable_errors": {"WARNING": [policy.IMDS_WARNING]},
    }

    accepted = policy.acceptable(status, code)

    assert accepted is allowed

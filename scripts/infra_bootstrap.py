"""Render installation inputs offline; remote execution requires an explicit flag."""

from __future__ import annotations

import argparse
import ipaddress
import json
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

from deployment_topology import OVERLAY, build_plan, load_config

ROOT = Path(__file__).resolve().parents[1]
BOOTSTRAP = ROOT / "deploy" / "bootstrap"
CLUSTERS = {
    "edge": ("10.80.10.0/24", "10.100.0.0/16", "10.101.0.0/16"),
    "cloud": ("10.80.20.0/24", "10.102.0.0/16", "10.103.0.0/16"),
    "private": ("10.92.0.0/24", "10.104.0.0/16", "10.105.0.0/16"),
}


def _address(value: object, network: str | None = None) -> str:
    try:
        address = ipaddress.IPv4Address(str(value))
    except ipaddress.AddressValueError as exc:
        raise ValueError("Inventory must contain concrete IPv4 addresses") from exc
    if (
        address.is_loopback
        or address.is_unspecified
        or address.is_multicast
        or address.is_link_local
    ):
        raise ValueError("Refusing local, link-local or non-unicast installation target")
    if network and address not in ipaddress.IPv4Network(network):
        raise ValueError(f"Address {address} does not match planned subnet {network}")
    return str(address)


def _user(value: object) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[a-z_][a-z0-9_-]{0,31}", value):
        raise ValueError("Invalid SSH username")
    return value


def build_inventory(
    azure: dict, private: dict | None = None, *, controller_on_driver: bool = False
) -> dict:
    scenario = azure.get("scenario")
    if scenario not in ("D1", "D2", "D3"):
        raise ValueError("Expected D1, D2 or D3 Terraform inventory")
    nodes = azure.get("nodes", {})
    expected = {"driver": ("driver", "experiment_driver")}
    for group in ["edge"] + (["cloud"] if scenario != "D1" else []):
        for suffix, role in [
            ("control", "control_plane"),
            ("worker-1", "worker"),
            ("worker-2", "worker"),
        ]:
            expected[f"{group}-{suffix}"] = (group, role)
    if scenario != "D3":
        expected["openstack"] = ("openstack", "openstack_host")
    if set(nodes) != set(expected):
        raise ValueError("Terraform inventory does not contain exactly the expected scenario hosts")
    for name, (group, role) in expected.items():
        if (nodes[name].get("group"), nodes[name].get("role")) != (group, role):
            raise ValueError(f"Unexpected role for {name}")
    driver = nodes["driver"]
    driver_ip = _address(driver["public_ip"])
    if driver_ip != azure.get("ssh_jump_host"):
        raise ValueError("Jump host must match the Terraform driver")
    driver_user = _user(driver["username"])
    children = {
        name: {"hosts": {}}
        for name in ("k3s_servers", "k3s_agents", "openstack_hosts", "driver_hosts")
    }
    children["k3s_nodes"] = {"children": {"k3s_servers": {}, "k3s_agents": {}}}
    all_vars = {
        "scenario": scenario,
        "ansible_python_interpreter": "/usr/bin/python3",
        "protected_ingress_configured": azure.get("protected_overlay_enabled", False),
        "k3s_disable_vxlan_tx_checksum_offload": False,
    }
    inventory = {"all": {"vars": all_vars, "children": children}}
    for name, node in nodes.items():
        if name == "driver":
            _address(node["private_ip"], "10.80.40.0/24")
            children["driver_hosts"]["hosts"]["driver"] = {
                "ansible_host": driver_ip,
                "ansible_user": driver_user,
                "expected_role": "experiment_driver",
                "protected_ip": OVERLAY["driver"],
                "protected_hub_endpoint": driver_ip,
            }
            continue
        group = node["group"]
        node_ip = _address(
            node["private_ip"], CLUSTERS[group][0] if group in CLUSTERS else "10.80.30.0/24"
        )
        host = {
            "ansible_host": node_ip,
            "ansible_user": _user(node["username"]),
            "ansible_ssh_common_args": f"-o ProxyJump={driver_user}@{driver_ip}",
            "expected_role": node["role"],
            "protected_ip": OVERLAY[name],
            "protected_hub_endpoint": driver_ip,
        }
        if group == "openstack":
            children["openstack_hosts"]["hosts"][name] = host
        else:
            host["k3s_disable_vxlan_tx_checksum_offload"] = node.get("size") in {
                "Standard_D2s_v6",
                "Standard_D4s_v6",
            }
            _cluster_host(children, name, host, group, node_ip)
    if private is not None:
        if scenario == "D3":
            raise ValueError("D3 has no private/OpenStack cluster")
        if set(private) != {"control", "worker-1", "worker-2"}:
            raise ValueError("Expected exactly three OpenStack guests")
        parent = nodes["openstack"]
        parent_user = _user(parent["username"])
        parent_ip = _address(parent["private_ip"], "10.80.30.0/24")
        for name, node in private.items():
            role = "control_plane" if name == "control" else "worker"
            if node.get("role") != role:
                raise ValueError("Unexpected private guest role")
            host = {
                "ansible_host": _address(node["lab_floating_ip"], "10.90.0.0/24"),
                "ansible_user": "ubuntu",
                "ansible_ssh_common_args": f"-o ProxyJump={driver_user}@{driver_ip},{parent_user}@{parent_ip}",
                "expected_role": role,
                "protected_ip": OVERLAY[f"private-{name}"],
                "protected_hub_endpoint": driver_ip,
            }
            _cluster_host(
                children,
                f"private-{name}",
                host,
                "private",
                _address(node["private_ip"], CLUSTERS["private"][0]),
            )
    children["protected_nodes"] = {
        "children": {"k3s_nodes": {}, "openstack_hosts": {}, "driver_hosts": {}}
    }
    addresses = [
        h["ansible_host"] for group in children.values() for h in group.get("hosts", {}).values()
    ]
    if len(addresses) != len(set(addresses)):
        raise ValueError("Duplicate installation targets")
    if controller_on_driver:
        children["driver_hosts"]["hosts"]["driver"]["ansible_connection"] = "local"
        for group in children.values():
            for name, host in group.get("hosts", {}).items():
                if name == "driver":
                    continue
                if name.startswith("private-"):
                    host["ansible_ssh_common_args"] = (
                        f"-o ProxyJump={_user(nodes['openstack']['username'])}@{nodes['openstack']['private_ip']}"
                    )
                else:
                    host.pop("ansible_ssh_common_args", None)
    return inventory


def _cluster_host(children: dict, name: str, host: dict, cluster: str, node_ip: str) -> None:
    host.update(
        {
            "cluster_name": cluster,
            "k3s_node_ip": node_ip,
            "k3s_server_host": f"{cluster}-control",
            "k3s_server_ip": str(ipaddress.IPv4Network(CLUSTERS[cluster][0]).network_address + 10),
            "k3s_cluster_cidr": CLUSTERS[cluster][1],
            "k3s_service_cidr": CLUSTERS[cluster][2],
        }
    )
    target = "k3s_servers" if host["expected_role"] == "control_plane" else "k3s_agents"
    children[target]["hosts"][name] = host


def build_variables(scenario: str) -> dict:
    pins = json.loads((BOOTSTRAP / "versions.json").read_text(encoding="utf-8"))
    config = load_config(ROOT / "config" / "deployments" / "azure" / f"{scenario.lower()}.json")
    return {
        **pins,
        "protected_flows": build_plan(config)["flows"],
        "scenario": scenario,
        "bootstrap_execute": False,
        "openstack_format_blank_disk": False,
        "kubeconfig_output_dir": "",
        "guest_image_url": "",
        "guest_image_sha256": "",
        "openstack_data_device": "/dev/disk/azure/scsi1/lun0",
        "openstack_egress_interface": "eth0",
        "openstack_management_interface": "eirvah-mgmt",
        "openstack_management_address": "10.89.0.2/24",
        "openstack_vip": "10.89.0.3",
        "openstack_external_interface": "eirvah-ext",
        "openstack_gateway_interface": "eirvah-gw",
        "openstack_external_gateway": "10.90.0.1/24",
        "openstack_external_network": "10.90.0.0/24",
    }


def _read_json(path: Path) -> dict:
    # PowerShell redirection may produce UTF-16LE or a UTF-8 BOM.
    raw = path.read_bytes()
    return json.loads(
        raw.decode("utf-16" if raw.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig")
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    render = commands.add_parser("render", help="Generate inventory/variables locally, without SSH")
    render.add_argument("--azure-output", type=Path, required=True)
    render.add_argument("--private-output", type=Path)
    render.add_argument("--output-dir", type=Path, required=True)
    render.add_argument(
        "--controller-on-driver",
        action="store_true",
        help="Render only for execution on the owned Azure driver; uses local ownership checks",
    )
    run = commands.add_parser(
        "run", help="Print command; --execute is required for any remote action"
    )
    run.add_argument("--inventory", type=Path, required=True)
    run.add_argument("--vars-file", type=Path, required=True)
    run.add_argument(
        "--stage",
        choices=["openstack", "image", "k3s", "verify", "connections", "access"],
        required=True,
    )
    run.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.command == "render":
            azure = _read_json(args.azure_output)
            inv = build_inventory(
                azure,
                _read_json(args.private_output) if args.private_output else None,
                controller_on_driver=args.controller_on_driver,
            )
            variables = build_variables(azure["scenario"])
            args.output_dir.mkdir(parents=True, exist_ok=True)
            contents = (("inventory.json", inv), ("bootstrap-vars.json", variables))
            if any((args.output_dir / name).exists() for name, _ in contents):
                raise ValueError("Refusing to overwrite rendered inputs; use a fresh directory")
            for name, content in contents:
                path = args.output_dir / name
                path.write_text(json.dumps(content, indent=2) + "\n", encoding="utf-8")
                if os.name == "posix":
                    path.chmod(0o600)
            print(f"Rendered installation inputs to {args.output_dir}; no remote action performed")
            return 0
        inv, variables = _read_json(args.inventory), _read_json(args.vars_file)
        scenario = inv["all"]["vars"]["scenario"]
        if variables.get("scenario") != scenario:
            raise ValueError("Inventory and variables describe different scenarios")
        if args.stage in ("openstack", "image") and scenario == "D3":
            raise ValueError("D3 must not install OpenStack")
        if (
            args.stage in ("k3s", "verify", "access")
            and scenario != "D3"
            and "private-control" not in inv["all"]["children"]["k3s_servers"]["hosts"]
        ):
            raise ValueError(
                "D1/D2 k3s requires regenerated inventory including all three private guests"
            )
        cmd = [
            "ansible-playbook",
            "-i",
            str(args.inventory.resolve()),
            str(BOOTSTRAP / f"{args.stage}.yml"),
            "--extra-vars",
            "@" + str(args.vars_file.resolve()),
        ]
        if not args.execute:
            print("NOT EXECUTED: " + shlex.join(cmd))
            return 0
        if sys.platform != "linux":
            raise ValueError(
                "Execute from Linux/WSL with SSH and pinned Ansible; Windows supports offline rendering only"
            )
        cmd += ["--extra-vars", "bootstrap_execute=true"]
        environment = os.environ.copy()
        environment["ANSIBLE_HOST_KEY_CHECKING"] = "True"
        environment["ANSIBLE_DISPLAY_ARGS_TO_STDOUT"] = "False"
        result = subprocess.run(cmd, check=False, cwd=BOOTSTRAP, env=environment)
        return result.returncode
    except (ValueError, KeyError, OSError) as exc:
        print(f"bootstrap: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

"""Create and deploy two owned local kind clusters; never modify the original plant.

Only this named local fixture is mutable. Certificates/credentials are generated
in memory and stored in Kubernetes Secrets. No private material enters reports.
"""

from __future__ import annotations

import argparse
import base64
import copy
import hashlib
import ipaddress
import json
import secrets
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import yaml
from configure_actuation_security import build_secret
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from split_deployment import CLOUD, EDGE, materialize, render

OWNER = "eirvah-two-cluster-local"
ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = ROOT / "config/deployments/local-two-cluster.json"


def run(args: list[str], payload: str | None = None, timeout: int = 120) -> str:
    result = subprocess.run(
        args, input=payload, capture_output=True, text=True, encoding="utf-8", timeout=timeout
    )
    if result.returncode:
        # Secret payloads and endpoint URLs are never echoed on failure.
        raise RuntimeError(f"{args[0]} {args[1]} failed (exit {result.returncode})")
    return result.stdout


def load(path: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8-sig"))
    for zone in ("edge", "cloud"):
        expected = {
            "name": "eirvah-link-" + zone,
            "context": "kind-eirvah-link-" + zone,
            "namespace": "eirvah-split-link-" + zone,
        }
        if data.get(zone) != expected:
            raise ValueError("only the two dedicated local kind bindings are permitted")
    if data.get("schema_version") != "1.0" or data.get("id") != "two-cluster-local-v1":
        raise ValueError("unsupported local two-cluster fixture")
    topics = data.get("mqtt_topics")
    if (
        not isinstance(topics, list)
        or not topics
        or any(
            not isinstance(t, str)
            or not t.startswith("uniza/zilina/factory1/line_a/")
            or "\n" in t
            or "\r" in t
            or " " in t
            for t in topics
        )
    ):
        raise ValueError("explicit line-A MQTT export filters required")
    return data


def kube(binding: dict[str, str], *args: str, payload: Any = None, timeout: int = 120) -> str:
    return run(
        ["kubectl", "--context", binding["context"], "-n", binding["namespace"], *args],
        json.dumps(payload) if payload is not None else None,
        timeout,
    )


def b64(value: str | bytes) -> str:
    return base64.b64encode(value.encode() if isinstance(value, str) else value).decode()


def deb64(value: str) -> str:
    return base64.b64decode(value).decode()


def owned_secret(binding: dict[str, str]) -> dict[str, Any] | None:
    raw = kube(binding, "get", "secret", "actuation-security", "--ignore-not-found", "-o", "json")
    if not raw.strip():
        return None
    secret: dict[str, Any] = json.loads(raw)
    if secret["metadata"].get("labels", {}).get("eirvah.uniza/purpose") != OWNER:
        raise ValueError("existing secret is not owned by this fixture; refusing replacement")
    return secret


def set_host(encoded: str, host: str, port: int = 5672, scheme: str = "amqp") -> str:
    parts = urlsplit(deb64(encoded))
    return b64(
        urlunsplit((scheme, parts.netloc.rsplit("@", 1)[0] + f"@{host}:{port}", parts.path, "", ""))
    )


def certificates(host: str) -> dict[str, str]:
    now = datetime.now(UTC)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "EirVah local rehearsal CA")])
    ca = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .sign(ca_key, hashes.SHA256())
    )
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "eirvah-link-cloud")])
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=30))
        .add_extension(
            x509.SubjectAlternativeName(
                [
                    x509.IPAddress(ipaddress.ip_address(host)),
                    x509.DNSName("rabbitmq"),
                    x509.DNSName("mosquitto"),
                ]
            ),
            critical=False,
        )
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .sign(ca_key, hashes.SHA256())
    )
    # The CA private key is deliberately not retained.
    return {
        "ca.crt": b64(ca.public_bytes(serialization.Encoding.PEM)),
        "server.crt": b64(cert.public_bytes(serialization.Encoding.PEM)),
        "server.key": b64(
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
        ),
    }


def add_link_account(master: dict[str, Any]) -> None:
    definitions = json.loads(deb64(master["data"]["definitions.json"]))
    definitions["users"] = [u for u in definitions["users"] if u["name"] != "eirvah"]
    definitions["permissions"] = [p for p in definitions["permissions"] if p["user"] != "eirvah"]
    password = secrets.token_urlsafe(32)
    definitions["users"].append({"name": "broker-link", "password": password, "tags": ""})
    pattern = r"^(eirvah\.link\..*|eirvah\.actuation\.(requests|results))$"
    definitions["permissions"].append(
        {
            "user": "broker-link",
            "vhost": "/",
            "configure": pattern,
            "write": pattern,
            "read": pattern,
        }
    )
    master["data"]["link-amqp-url"] = b64(f"amqp://broker-link:{password}@rabbitmq:5672/")
    master["data"]["definitions.json"] = b64(json.dumps(definitions))


def mqtt_password(username: str, password: str) -> str:
    # Generate the native Mosquitto hash without placing a password in argv.
    return run(
        [
            "docker",
            "run",
            "--rm",
            "-i",
            "eclipse-mosquitto:2",
            "sh",
            "-c",
            "read -r pass; mosquitto_passwd -b -c /tmp/p " + username + ' "$pass"; cat /tmp/p',
        ],
        password,
    ).strip()


def trust(config: dict[str, Any], host: str) -> tuple[dict[str, Any], dict[str, Any]]:
    cloud = owned_secret(config["cloud"])
    edge = owned_secret(config["edge"])
    if cloud is None and edge is not None:
        raise ValueError("cloud trust missing while edge trust exists; refusing automatic rotation")
    if cloud is None:
        cloud = build_secret(config["cloud"]["namespace"])
        add_link_account(cloud)
        cloud["data"].update(certificates(host))
        cloud["data"]["tls-host"] = b64(host)
        password = secrets.token_urlsafe(32)
        observer = secrets.token_urlsafe(32)
        cloud["data"].update(
            {
                "mqtt-password": b64(password),
                "mqtt-observer-password": b64(observer),
                "mqtt-passwd": b64(
                    mqtt_password("bridge", password)
                    + "\n"
                    + mqtt_password("observer", observer)
                    + "\n"
                ),
            }
        )
    if cloud["data"].get("mqtt-hash-format") != b64("stdin-eof-v1"):
        # Windows text pipes translate line endings. EOF-delimited input avoids
        # hashing an accidental carriage return; preserve the actual passwords.
        cloud["data"]["mqtt-passwd"] = b64(
            mqtt_password("bridge", deb64(cloud["data"]["mqtt-password"]))
            + "\n"
            + mqtt_password("observer", deb64(cloud["data"]["mqtt-observer-password"]))
            + "\n"
        )
        cloud["data"]["mqtt-hash-format"] = b64("stdin-eof-v1")
    if deb64(cloud["data"]["tls-host"]) != host:
        raise ValueError(
            "cloud node address changed; retained TLS certificate requires an explicit renewal"
        )
    if edge is None:
        edge = build_secret(config["edge"]["namespace"])
        add_link_account(edge)
        for name in ("approval-key", "ingress-key", "inspection-receipt-key"):
            edge["data"][name] = cloud["data"][name]
    elif any(
        edge["data"][k] != cloud["data"][k]
        for k in ("approval-key", "ingress-key", "inspection-receipt-key")
    ):
        raise ValueError("edge/cloud trust mismatch; refusing rotation")
    edge["data"]["link-remote-url"] = set_host(cloud["data"]["link-amqp-url"], host, 30671, "amqps")
    edge["data"]["ca.crt"] = cloud["data"]["ca.crt"]
    for zone, secret in (("edge", edge), ("cloud", cloud)):
        secret["metadata"] = {
            "name": "actuation-security",
            "namespace": config[zone]["namespace"],
            "labels": {"eirvah.uniza/purpose": OWNER},
        }
        kube(config[zone], "apply", "-f", "-", payload=secret)
    return edge, cloud


def cluster(config: dict[str, Any], zone: str) -> str:
    binding = config[zone]
    existing = run(["kind", "get", "clusters"]).splitlines()
    if binding["name"] not in existing:
        kind_config = {
            "kind": "Cluster",
            "apiVersion": "kind.x-k8s.io/v1alpha4",
            "nodes": [{"role": "control-plane"}],
        }
        run(
            [
                "kind",
                "create",
                "cluster",
                "--name",
                binding["name"],
                "--config",
                "-",
                "--wait",
                "120s",
            ],
            yaml.safe_dump(kind_config),
            timeout=300,
        )
        kube(binding, "label", "nodes", "--all", f"eirvah.uniza/purpose={OWNER}")
    nodes = json.loads(kube(binding, "get", "nodes", "-o", "json"))["items"]
    if len(nodes) != 1 or any(
        n["metadata"].get("labels", {}).get("eirvah.uniza/purpose") != OWNER for n in nodes
    ):
        raise ValueError("cluster is not owned by this one-node rehearsal")
    found = kube(
        binding, "get", "namespace", binding["namespace"], "--ignore-not-found", "-o", "json"
    )
    if (
        found.strip()
        and json.loads(found)["metadata"].get("labels", {}).get("eirvah.uniza/purpose") != OWNER
    ):
        raise ValueError("namespace is not owned by this fixture")
    kube(
        binding,
        "apply",
        "-f",
        "-",
        payload={
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {"name": binding["namespace"], "labels": {"eirvah.uniza/purpose": OWNER}},
        },
    )
    return run(
        [
            "docker",
            "inspect",
            "--format",
            '{{(index .NetworkSettings.Networks "kind").IPAddress}}',
            binding["name"] + "-control-plane",
        ]
    ).strip()


def volume(name: str) -> dict[str, Any]:
    return {
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {"name": name},
        "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}},
    }


def gateway(zone: str, image: str) -> dict[str, Any]:
    env: list[dict[str, Any]] = [
        {"name": "BROKER_LINK_MODE", "value": zone},
        {"name": "BROKER_LINK_NATS", "value": "nats://nats:4222"},
    ]
    for key, field in (("LOCAL_URL", "link-amqp-url"), ("INGRESS_KEY", "ingress-key")):
        env.append(
            {
                "name": "BROKER_LINK_" + key,
                "valueFrom": {"secretKeyRef": {"name": "actuation-security", "key": field}},
            }
        )
    if zone == "edge":
        env += [
            {"name": "BROKER_LINK_CA", "value": "/run/link-tls/ca.crt"},
            {
                "name": "BROKER_LINK_REMOTE_URL",
                "valueFrom": {
                    "secretKeyRef": {"name": "actuation-security", "key": "link-remote-url"}
                },
            },
        ]
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": "broker-link"},
        "spec": {
            "replicas": 1,
            "strategy": {"type": "Recreate"},
            "selector": {"matchLabels": {"app.kubernetes.io/name": "broker-link"}},
            "template": {
                "metadata": {
                    "labels": {"app.kubernetes.io/name": "broker-link"},
                    "annotations": {
                        "eirvah.uniza/scrape": "true",
                        "eirvah.uniza/scrape-port": "8080",
                    },
                },
                "spec": {
                    "containers": [
                        {
                            "name": "broker-link",
                            "image": image,
                            "command": [
                                "/workspace/.venv/bin/python",
                                "-m",
                                "actuation_control_orchestrator.broker_link",
                            ],
                            "env": env,
                            "ports": [{"containerPort": 8080}],
                            "volumeMounts": [
                                {"name": "tls", "mountPath": "/run/link-tls", "readOnly": True}
                            ],
                            "readinessProbe": {"httpGet": {"path": "/readyz", "port": 8080}},
                            "resources": {
                                "requests": {"cpu": "25m", "memory": "64Mi"},
                                "limits": {"cpu": "500m", "memory": "256Mi"},
                            },
                        }
                    ],
                    "volumes": [
                        {
                            "name": "tls",
                            "secret": {
                                "secretName": "actuation-security",
                                "items": [{"key": "ca.crt", "path": "ca.crt"}],
                            },
                        }
                    ],
                },
            },
        },
    }


def resources(config: dict[str, Any], zone: str, host: str, image: str) -> list[dict[str, Any]]:
    baseline = copy.deepcopy(config)
    baseline["connections"] = {
        "nats_servers": ["nats://nats:4222"],
        "amqp_host": "rabbitmq",
        "amqp_port": 5672,
    }
    docs = render(baseline, zone)
    additions = ["rabbitmq"] if zone == "edge" else ["nats", "mosquitto"]
    for component in additions:
        docs += [
            d
            for d in yaml.safe_load_all(
                run(["kubectl", "kustomize", str(ROOT / "deploy/k3s/base" / component)])
            )
            if d
        ]
    docs = materialize(baseline, zone, docs)
    docs = [d for d in docs if d["kind"] != "Namespace"]
    docs += [volume("broker-data"), volume("mqtt-data"), gateway(zone, image)]
    for d in docs:
        d["metadata"]["namespace"] = config[zone]["namespace"]
        name = d["metadata"]["name"]
        if d["kind"] == "ConfigMap" and "rabbitmq.conf" in d.get("data", {}):
            d["data"]["rabbitmq.conf"] += (
                "\nlisteners.ssl.default = 5671\nssl_options.cacertfile = /run/actuation-security/ca.crt\nssl_options.certfile = /run/actuation-security/server.crt\nssl_options.keyfile = /run/actuation-security/server.key\nssl_options.verify = verify_none\nssl_options.fail_if_no_peer_cert = false\n"
                if zone == "cloud"
                else ""
            )
            d["data"]["rabbitmq.conf"] += "\nmax_message_size = 1048576\n"
        if d["kind"] == "Service" and name in {"rabbitmq", "mosquitto"} and zone == "cloud":
            port, node = (5671, 30671) if name == "rabbitmq" else (8883, 30883)
            # Separate TLS-only service: do not expose plaintext internal listeners.
            docs.append(
                {
                    "apiVersion": "v1",
                    "kind": "Service",
                    "metadata": {"name": name + "-link", "namespace": config[zone]["namespace"]},
                    "spec": {
                        "type": "NodePort",
                        "selector": copy.deepcopy(d["spec"]["selector"]),
                        "ports": [
                            {"name": "tls", "port": port, "targetPort": port, "nodePort": node}
                        ],
                    },
                }
            )
        if d["kind"] != "Deployment":
            continue
        # This functional fixture integrates all three sensor streams. Two
        # replicas have bounded parallel callbacks; this functional allocation
        # is not an E1 scaling result.
        if name in {"uns-contextualizer-orchestrator", "uns-auto-contextualizer"}:
            d["spec"]["replicas"] = 2
        if name == "nats":
            # This profile runs one independent NATS server per cluster.
            # Replacing it must not temporarily form two disconnected buses.
            d["spec"]["strategy"] = {"type": "Recreate"}
        spec = d["spec"]["template"]["spec"]
        for c in spec["containers"]:
            if name == "nats" and c["name"] == "nats" and zone == "edge":
                c["resources"]["limits"]["cpu"] = "1000m"
                c["resources"]["requests"]["cpu"] = "100m"
            if name in set(EDGE + CLOUD) - {"rabbitmq", "mosquitto", "nats"}:
                c["image"] = image
                c["command"] = ["/workspace/.venv/bin/python", "-m", name.replace("-", "_")]
                # Explicit command supersedes any image-specific entrypoint.
                c.pop("args", None)
            parallelism = {
                "uns-contextualizer-orchestrator": "UNS_CONTEXTUALIZER_ORCHESTRATOR_PIPELINE_CONCURRENCY",
                "mqtt-uns-publisher": "MQTT_UNS_PUBLISHER_PUBLISH_CONCURRENCY",
            }
            if name in parallelism:
                c.setdefault("env", []).append({"name": parallelism[name], "value": "4"})
            for e in c.get("env", []):
                if e["name"].endswith("_NATS_SERVERS"):
                    e["value"] = '["nats://nats:4222"]'
            if name in {"rabbitmq", "mosquitto"}:
                c.setdefault("volumeMounts", []).append(
                    {
                        "name": "broker-storage",
                        "mountPath": "/var/lib/rabbitmq"
                        if name == "rabbitmq"
                        else "/mosquitto/data",
                    }
                )
        if name in {"rabbitmq", "mosquitto"}:
            d["spec"]["strategy"] = {"type": "Recreate"}
            if name == "rabbitmq":
                spec["containers"][0].setdefault("env", []).append(
                    {"name": "RABBITMQ_NODENAME", "value": "rabbit@localhost"}
                )
            spec.setdefault("volumes", []).append(
                {
                    "name": "broker-storage",
                    "persistentVolumeClaim": {
                        "claimName": "broker-data" if name == "rabbitmq" else "mqtt-data"
                    },
                }
            )
        if name == "rabbitmq" and zone == "cloud":
            v = next(v for v in spec["volumes"] if v["name"] == "security")
            v["secret"]["items"] = [
                {"key": key, "path": key}
                for key in ("definitions.json", "ca.crt", "server.crt", "server.key")
            ]
            spec["securityContext"] = {"fsGroup": 999}
        if name == "mosquitto":
            spec["securityContext"] = {"fsGroup": 1883}
            config_volume = next(v for v in spec["volumes"] if v["name"] == "config")
            config_volume.pop("configMap", None)
            config_volume["secret"] = {
                "secretName": "mqtt-link",
                "items": [{"key": "mosquitto.conf", "path": "mosquitto.conf"}],
            }
            spec["volumes"].append({"name": "link-tls", "secret": {"secretName": "mqtt-link"}})
            spec["containers"][0]["volumeMounts"].append(
                {"name": "link-tls", "mountPath": "/run/link-tls", "readOnly": True}
            )
            if zone == "cloud":
                spec["containers"][0]["volumeMounts"].append(
                    {
                        "name": "link-tls",
                        "mountPath": "/run/mqtt-acl",
                        "subPath": "acl",
                        "readOnly": True,
                    }
                )
                next(v for v in spec["volumes"] if v["name"] == "passwd")["secret"] = {
                    "secretName": "mqtt-link",
                    "items": [{"key": "passwd", "path": "passwd"}],
                }
    return docs


def mqtt_secrets(config: dict[str, Any], host: str, cloud: dict[str, Any]) -> None:
    base = "listener 1883 0.0.0.0\nallow_anonymous false\npassword_file /run/mosquitto-passwd\npersistence true\npersistence_location /mosquitto/data/\nmax_queued_messages 256\nmax_queued_bytes 1048576\nlog_dest stdout\n"
    topics = config["mqtt_topics"]
    bridge = (
        f"\nconnection edge-to-cloud\naddress {host}:30883\nremote_username bridge\nremote_password {deb64(cloud['data']['mqtt-password'])}\nbridge_cafile /run/link-tls/ca.crt\nbridge_insecure false\nbridge_protocol_version mqttv311\ntry_private false\ncleansession false\nremote_clientid eirvah-local-edge\nnotifications false\n"
        + "".join(f"topic {t} out 1\n" for t in topics)
    )
    remote = (
        base
        + "\nacl_file /run/mqtt-acl\nlistener 8883\ncafile /run/link-tls/ca.crt\ncertfile /run/link-tls/server.crt\nkeyfile /run/link-tls/server.key\nrequire_certificate false\n"
    )
    acl = (
        "user bridge\n"
        + "".join(f"topic write {t}\n" for t in topics)
        + "user observer\n"
        + "".join(f"topic read {t}\n" for t in topics)
    )
    for zone in ("edge", "cloud"):
        data = {
            "ca.crt": cloud["data"]["ca.crt"],
            "mosquitto.conf": b64(base + bridge if zone == "edge" else remote),
        }
        if zone == "cloud":
            data.update(
                {
                    "server.crt": cloud["data"]["server.crt"],
                    "server.key": cloud["data"]["server.key"],
                    "passwd": cloud["data"]["mqtt-passwd"],
                    "acl": b64(acl),
                }
            )
        kube(
            config[zone],
            "apply",
            "-f",
            "-",
            payload={
                "apiVersion": "v1",
                "kind": "Secret",
                "metadata": {"name": "mqtt-link", "namespace": config[zone]["namespace"]},
                "data": data,
            },
        )


def architecture(config: dict[str, Any]) -> dict[str, Any]:
    """Keep the logical model and annotate its concrete two-cluster transport."""
    manifest: dict[str, Any] = json.loads(
        (ROOT / "config/architecture/local-control.json").read_text()
    )
    manifest["id"] = "paper1-two-local-clusters"
    manifest["scope"] = (
        "Selected logical architecture on two independent kind clusters sharing one physical Docker host; conformance must be evaluated separately."
    )
    extra = {
        "edge-rabbitmq": ("edge", "rabbitmq", "v3"),
        "cloud-mosquitto": ("cloud", "mosquitto", "v3"),
        "cloud-nats": ("cloud", "nats", "infrastructure"),
        "broker-link-edge": ("edge", "broker-link", "v3"),
        "broker-link-cloud": ("cloud", "broker-link", "v3"),
    }
    bindings = {c: {k: config["cloud"][k] for k in ("context", "namespace")} for c in CLOUD}
    for component in manifest["components"]:
        if component["id"] in {"prometheus", "grafana", "kube-state-metrics"}:
            component.pop("deployment", None)
            component["availability"] = "not_deployed_in_two_cluster_broker_fixture"
    for name, (zone, deployment, group) in extra.items():
        manifest["components"].append(
            {
                "id": name,
                "deployment": deployment,
                "group": group,
                "sources": [
                    "scripts/two_cluster_deployment.py",
                    "services/actuation-control-orchestrator/src/actuation_control_orchestrator/broker_link.py",
                ],
            }
        )
        bindings[name] = {k: config[zone][k] for k in ("context", "namespace")}
        bindings[name]["service"] = deployment
    for vertex in manifest["vertices"]:
        if vertex["id"] == "state-namespace":
            vertex["components"].append("cloud-mosquitto")
        if vertex["id"] in {"command-namespace", "outcome-namespace"}:
            vertex["components"] += ["edge-rabbitmq", "broker-link-edge", "broker-link-cloud"]
    for channel in manifest["channels"]:
        if channel["id"] == "mqtt-state":
            channel["components"].append("cloud-mosquitto")
            channel["forwarding"] = {
                "direction": "edge_to_cloud",
                "filters": config["mqtt_topics"],
                "transport": "mqtt_over_tls",
            }
        elif channel["id"] == "amqp-request":
            channel["components"] += ["edge-rabbitmq", "broker-link-edge", "broker-link-cloud"]
            channel["identity"] = (
                "Broker-validated edge user_id is bound into signed ingress evidence; cloud link verifies evidence before coordination."
            )
        elif channel["id"] == "actuation-ingress":
            channel["components"].append("broker-link-cloud")
            channel["note"] = (
                "Cloud-local NATS; forwarded ingress acknowledged after coordination emits its outcome."
            )
        elif channel["id"] == "write":
            channel["transport"] = "local_nats_with_amqps_link"
            channel["components"] += ["broker-link-cloud", "rabbitmq", "broker-link-edge"]
            channel["note"] = (
                "Cloud-local NATS to correlated RabbitMQ TLS request/reply to edge-local NATS. Approval bytes and command identity preserved; native writer remains authoritative."
            )
        elif channel["id"] == "amqp-outcome":
            channel["components"] += ["edge-rabbitmq", "broker-link-edge"]
            channel["note"] = (
                "Cloud outcome forwarded to edge results exchange without changing logical identity; duplicate delivery is possible."
            )
    manifest["mapping_status"] = "selected_two_cluster_transport_mapping"
    manifest["source_baseline_note"] = (
        "Logical rules/contracts retained from local-control.json; paired deployment and rehearsal artifacts identify the concrete build and runtime evidence."
    )
    manifest["security"]["setup"] = "scripts/two_cluster_deployment.py"
    manifest["security"]["producer_identity"] = (
        "Broker-validated edge user_id bound into ingress evidence verified in the cloud."
    )
    manifest["security"]["limits"] = [
        limit for limit in manifest["security"]["limits"] if not limit.startswith("No TLS provided")
    ]
    manifest["security"]["limits"].append(
        "Cross-cluster RabbitMQ and MQTT use TLS; in-cluster listeners retain the local trusted-network assumption. No enforcing network-policy CNI is installed by this fixture."
    )
    manifest["placement"] = {
        "status": "selected_two_cluster_local_rehearsal",
        "host_set": [config[z]["context"] for z in ("edge", "cloud")],
        "component_hosts": {
            c["id"]: [bindings.get(c["id"], config["edge"])["context"]]
            for c in manifest["components"]
            if "deployment" in c
        },
        "bindings": {
            "schema_version": "1.0",
            "default": {k: config["edge"][k] for k in ("context", "namespace")},
            "components": bindings,
        },
        "physical_host_separation": "not_exercised",
        "note": "Kubernetes API, service networks and storage are separate; hardware, Docker daemon and host resources are shared.",
    }
    return manifest


def source_image() -> str:
    h = hashlib.sha256()
    paths = [ROOT / "pyproject.toml", ROOT / "uv.lock", ROOT / "deploy/k3s/local-link.Dockerfile"]
    for directory in (ROOT / "libs", ROOT / "services"):
        paths += sorted(p for p in directory.rglob("*.py") if "__pycache__" not in p.parts)
    for path in paths:
        h.update(str(path.relative_to(ROOT)).encode())
        h.update(path.read_bytes())
    return "eirvah-local-link:" + h.hexdigest()[:16]


def up(config: dict[str, Any], output: Path, *, build: bool) -> None:
    # Do this before creating/mutating any infrastructure.
    run(["docker", "info", "--format", "{{.NCPU}}"])
    previous = run(["kubectl", "config", "current-context"]).strip()
    try:
        hosts = {z: cluster(config, z) for z in ("edge", "cloud")}
    finally:
        if previous:
            run(["kubectl", "config", "use-context", previous])
    _edge, cloud = trust(config, hosts["cloud"])
    mqtt_secrets(config, hosts["cloud"], cloud)
    image = source_image()
    if build:
        print("Building source-pinned rehearsal image...", flush=True)
        # Stream non-secret Docker output and avoid capturing an unbounded build log.
        subprocess.run(
            [
                "docker",
                "build",
                "-f",
                str(ROOT / "deploy/k3s/local-link.Dockerfile"),
                "-t",
                image,
                str(ROOT),
            ],
            check=True,
        )
    for z in ("edge", "cloud"):
        print(f"Loading image into {z}...", flush=True)
        images = json.loads(
            run(
                [
                    "docker",
                    "exec",
                    config[z]["name"] + "-control-plane",
                    "crictl",
                    "images",
                    "--output",
                    "json",
                ]
            )
        )
        loaded = any(
            image in tags or "docker.io/library/" + image in tags
            for item in images.get("images", [])
            for tags in [item.get("repoTags", [])]
        )
        if not loaded:
            run(["kind", "load", "docker-image", image, "--name", config[z]["name"]], timeout=300)
        docs = resources(config, z, hosts["cloud"], image)
        kube(
            config[z],
            "apply",
            "-f",
            "-",
            payload={"apiVersion": "v1", "kind": "List", "items": docs},
        )
        (output / (z + ".yaml")).write_text(
            yaml.safe_dump_all(docs, sort_keys=False), encoding="utf-8"
        )
    for z in ("cloud", "edge"):
        print(f"Waiting for {z} deployments...", flush=True)
        kube(
            config[z],
            "wait",
            "--for=condition=Available",
            "deployment",
            "--all",
            "--timeout=300s",
            timeout=310,
        )
        for component in ("broker-link", "rabbitmq", "mosquitto"):
            kube(
                config[z],
                "rollout",
                "status",
                "deployment/" + component,
                "--timeout=180s",
                timeout=190,
            )
    targets = {
        "schema_version": "1.0",
        "default": {k: config["edge"][k] for k in ("context", "namespace")},
        "components": {c: {k: config["cloud"][k] for k in ("context", "namespace")} for c in CLOUD},
    }
    evidence = {
        "config": config,
        "image": image,
        "nodes": hosts,
        "scope": "two independent one-node kind clusters on one physical Docker host; functional rehearsal only",
        "connections": {
            "nats": "local only; no cross-cluster route",
            "mqtt": "edge to cloud TLS; declared export filters",
            "commands": "authenticated RabbitMQ TLS gateway; existing signed approvals and edge ledger",
        },
        "tls_expiry_days": 30,
    }
    (output / "deployment.json").write_text(json.dumps(evidence, indent=2) + "\n")
    (output / "targets.json").write_text(json.dumps(targets, indent=2) + "\n")
    (output / "architecture.json").write_text(json.dumps(architecture(config), indent=2) + "\n")
    print(
        "Two-cluster deployment ready. Credentials retained only in Kubernetes Secrets.", flush=True
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["up"])
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--no-build", action="store_true")
    args = parser.parse_args()
    config = load(args.config)
    output = ROOT / "results/two-cluster" / datetime.now(UTC).strftime("%Y-%m-%dT%H-%M-%S-%fZ")
    output.mkdir(parents=True, exist_ok=False)
    print(f"[two-cluster] output={output}", flush=True)
    try:
        up(config, output, build=not args.no_build)
    except Exception as exc:
        (output / "status.json").write_text(
            json.dumps({"outcome": "failed", "error_type": type(exc).__name__}) + "\n"
        )
        raise


if __name__ == "__main__":
    main()

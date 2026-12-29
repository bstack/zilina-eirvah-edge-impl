"""Offline D1-D3 rendering; explicit execution is required for any cluster mutation."""

from __future__ import annotations

import argparse
import base64
import copy
import hashlib
import ipaddress
import json
import os
import re
import secrets
import subprocess
import sys
from pathlib import Path

import yaml
from configure_actuation_security import build_secret
from deployment_topology import OVERLAY, authority, build_plan, load_config
from two_cluster_deployment import add_link_account, certificates, resources, set_host

ROOT = Path(__file__).resolve().parents[1]
OWNER = "eirvah-azure-study"
IMAGE_KEYS = {
    "application",
    "nats",
    "nats-exporter",
    "rabbitmq",
    "mosquitto",
    "prometheus",
    "grafana",
    "kube-state-metrics",
}


def b64(value: str) -> str:
    return base64.b64encode(value.encode()).decode()


def text(value: str) -> str:
    return base64.b64decode(value).decode()


def validate_images(images: dict) -> None:
    if set(images) != IMAGE_KEYS or any(
        not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9./:_-]*@sha256:[a-f0-9]{64}", v)
        for v in images.values()
    ):
        raise ValueError(
            "Every application/broker/monitor image must have an explicit registry reference and sha256 digest"
        )


def trust_identity(config: dict) -> str:
    return hashlib.sha256(
        json.dumps({k: config[k] for k in ("id", "scenario", "bindings")}, sort_keys=True).encode()
    ).hexdigest()


def mqtt_password_hash(username: str, password: str) -> str:
    # Native Mosquitto v2 $7$ format: PBKDF2-HMAC-SHA512, 12-byte salt, 64-byte result.
    salt = secrets.token_bytes(12)
    derived = hashlib.pbkdf2_hmac("sha512", password.encode(), salt, 100000, dklen=64)
    return (
        username
        + ":$7$100000$"
        + base64.b64encode(salt).decode()
        + "$"
        + base64.b64encode(derived).decode()
    )


def new_trust(config: dict) -> dict:
    plan = build_plan(config)
    state = {"schema_version": "1.0", "identity": trust_identity(config), "zones": {}}
    for zone in plan["zones"]:
        tls = certificates(OVERLAY[f"{zone}-control"])
        mqtt = {
            u: secrets.token_urlsafe(32)
            for u in ("publisher", "consumer", "observer", "bridge", "bridge-out")
        }
        record = {
            "tls": tls,
            "mqtt": mqtt,
            "mqtt_passwd": "\n".join(mqtt_password_hash(u, p) for u, p in mqtt.items()) + "\n",
        }
        if zone in ("edge", authority(config)):
            record["actuation"] = build_secret(config["bindings"][zone]["namespace"])
            add_link_account(record["actuation"])
            record["actuation"]["data"].update(tls)
        state["zones"][zone] = record
    edge = state["zones"]["edge"]["actuation"]["data"]
    remote = state["zones"][authority(config)]["actuation"]["data"]
    for key in ("approval-key", "ingress-key", "inspection-receipt-key"):
        edge[key] = remote[key]
    edge["link-remote-url"] = set_host(
        remote["link-amqp-url"], OVERLAY[f"{authority(config)}-control"], 30671, "amqps"
    )
    edge["ca.crt"] = remote["ca.crt"]
    state["grafana_password"] = secrets.token_urlsafe(32)
    return state


def validate_trust(config: dict, state: dict) -> None:
    from datetime import UTC, datetime, timedelta

    from cryptography import x509
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import padding

    if state.get("identity") != trust_identity(config) or set(state.get("zones", {})) != set(
        build_plan(config)["zones"]
    ):
        raise ValueError(
            "Retained trust belongs to a different realization; refusing automatic replacement"
        )
    for zone, record in state["zones"].items():
        cert = x509.load_pem_x509_certificate(base64.b64decode(record["tls"]["server.crt"]))
        ca = x509.load_pem_x509_certificate(base64.b64decode(record["tls"]["ca.crt"]))
        from cryptography.exceptions import InvalidSignature

        try:
            ca.public_key().verify(
                cert.signature,
                cert.tbs_certificate_bytes,
                padding.PKCS1v15(),
                cert.signature_hash_algorithm,
            )
        except InvalidSignature as exc:
            raise ValueError("TLS CA signature mismatch") from exc
        if cert.issuer != ca.subject:
            raise ValueError("TLS issuer mismatch")
        key = serialization.load_pem_private_key(
            base64.b64decode(record["tls"]["server.key"]), password=None
        )
        if cert.not_valid_after_utc < datetime.now(UTC) + timedelta(days=1):
            raise ValueError(
                "Retained TLS certificate requires an explicit renewal before deployment"
            )
        if cert.public_key().public_numbers() != key.public_key().public_numbers():
            raise ValueError("TLS key/certificate mismatch")
        if ipaddress.ip_address(
            OVERLAY[f"{zone}-control"]
        ) not in cert.extensions.get_extension_for_class(
            x509.SubjectAlternativeName
        ).value.get_values_for_type(x509.IPAddress):
            raise ValueError("TLS endpoint identity mismatch")
        if set(record.get("mqtt", {})) != {
            "publisher",
            "consumer",
            "observer",
            "bridge",
            "bridge-out",
        }:
            raise ValueError("Incomplete MQTT trust")
    for key in ("approval-key", "ingress-key", "inspection-receipt-key"):
        if (
            state["zones"]["edge"]["actuation"]["data"][key]
            != state["zones"][authority(config)]["actuation"]["data"][key]
        ):
            raise ValueError("Command trust mismatch")


def secret(config: dict, zone: str, name: str, data: dict) -> dict:
    return {
        "apiVersion": "v1",
        "kind": "Secret",
        "type": "Opaque",
        "metadata": {
            "name": name,
            "namespace": config["bindings"][zone]["namespace"],
            "labels": {"eirvah.uniza/purpose": OWNER, "eirvah.uniza/scenario": config["scenario"]},
        },
        "data": data,
    }


def mqtt_secret(config: dict, zone: str, state: dict) -> dict:
    plan = build_plan(config)
    record = state["zones"][zone]
    incoming = next((x for x in plan["mqtt_links"] if x["destination"] == zone), None)
    outgoing = next((x for x in plan["mqtt_links"] if x["source"] == zone), None)
    root = "uniza/zilina/factory1/line_a/#"
    acl = (
        (
            "user publisher\ntopic write "
            + root
            + "\nuser consumer\ntopic read "
            + root
            + "\ntopic write uniza/zilina/factory1/line_a/inspector/inspector_01/inspection_receipt\n"
        )
        if zone == "edge"
        else ""
    )
    acl += "user observer\n" + "".join(
        "topic read " + t + "\n" for t in (incoming["topics"] if incoming else [root])
    )
    if incoming:
        acl += "user bridge\n" + "".join("topic write " + t + "\n" for t in incoming["topics"])
    if outgoing:
        acl += "user bridge-out\n" + "".join("topic read " + t + "\n" for t in outgoing["topics"])
    cfg = "listener 1883 0.0.0.0\nallow_anonymous false\npassword_file /run/mosquitto-passwd\nacl_file /run/mqtt-acl\npersistence true\npersistence_location /mosquitto/data/\nmax_queued_messages 256\nmax_queued_bytes 1048576\nlog_dest stdout\nlistener 8883\ncafile /run/link-tls/ca.crt\ncertfile /run/link-tls/server.crt\nkeyfile /run/link-tls/server.key\nrequire_certificate false\n"
    data = {**record["tls"], "passwd": b64(record["mqtt_passwd"]), "acl": b64(acl)}
    if outgoing:
        destination = outgoing["destination"]
        peer = state["zones"][destination]
        cfg += f"connection {config['scenario'].lower()}-{zone}-to-{destination}\naddress {OVERLAY[destination + '-control']}:30883\nremote_username bridge\nremote_password {peer['mqtt']['bridge']}\nlocal_username bridge-out\nlocal_password {record['mqtt']['bridge-out']}\nbridge_cafile /run/link-tls/bridge-ca.crt\nbridge_insecure false\nbridge_protocol_version mqttv311\ntry_private false\ncleansession false\nremote_clientid {config['id']}-{zone}\nnotifications false\n"
        cfg += "".join(f"topic {t} out 1\n" for t in outgoing["topics"])
        data["bridge-ca.crt"] = peer["tls"]["ca.crt"]
    data["mosquitto.conf"] = b64(cfg)
    return secret(config, zone, "mqtt-link", data)


def base(component: str) -> list[dict]:
    raw = subprocess.check_output(
        ["kubectl", "kustomize", str(ROOT / "deploy/k3s/base" / component)],
        text=True,
        encoding="utf-8",
        timeout=30,
    )
    return [d for d in yaml.safe_load_all(raw) if d]


def env_secret(container: dict, name: str, secret_name: str, key: str) -> None:
    container["env"] = [e for e in container.get("env", []) if e["name"] != name]
    container["env"].append(
        {"name": name, "valueFrom": {"secretKeyRef": {"name": secret_name, "key": key}}}
    )


def nodeport(name: str, selector: dict, port: int, number: int) -> dict:
    return {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": name},
        "spec": {
            "type": "NodePort",
            "selector": selector,
            "ports": [{"name": "protected", "port": port, "targetPort": port, "nodePort": number}],
        },
    }


def prometheus_config(config: dict, zone: str) -> tuple[dict, dict | None]:
    ns = config["bindings"][zone]["namespace"]
    central = config["monitoring"]
    scrape = {
        "global": {
            "scrape_interval": "5s",
            "evaluation_interval": "5s",
            "external_labels": {"placement": zone, "scenario": config["scenario"]},
        },
        "scrape_configs": [
            {
                "job_name": "kubernetes-pods",
                "kubernetes_sd_configs": [{"role": "pod", "namespaces": {"names": [ns]}}],
                "relabel_configs": [
                    {
                        "source_labels": ["__meta_kubernetes_pod_annotation_eirvah_uniza_scrape"],
                        "action": "keep",
                        "regex": "true",
                    },
                    {
                        "source_labels": [
                            "__address__",
                            "__meta_kubernetes_pod_annotation_eirvah_uniza_scrape_port",
                        ],
                        "separator": ";",
                        "regex": r"([^:]+)(?::\d+)?;(\d+)",
                        "replacement": "$1:$2",
                        "target_label": "__address__",
                    },
                    {
                        "source_labels": ["__meta_kubernetes_pod_label_app_kubernetes_io_name"],
                        "target_label": "app",
                    },
                    {"source_labels": ["__meta_kubernetes_pod_name"], "target_label": "pod"},
                ],
            },
            {
                "job_name": "kube-state-metrics",
                "static_configs": [{"targets": ["kube-state-metrics:8080"]}],
            },
            {"job_name": "prometheus", "static_configs": [{"targets": ["localhost:9090"]}]},
        ],
    }
    scrape["scrape_configs"].append(
        {
            "job_name": "node-cadvisor",
            "scheme": "https",
            "authorization": {
                "credentials_file": "/var/run/secrets/kubernetes.io/serviceaccount/token"
            },
            "tls_config": {"ca_file": "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"},
            "kubernetes_sd_configs": [{"role": "node"}],
            "relabel_configs": [
                {"target_label": "__address__", "replacement": "kubernetes.default.svc:443"},
                {
                    "source_labels": ["__meta_kubernetes_node_name"],
                    "target_label": "__metrics_path__",
                    "replacement": "/api/v1/nodes/$1/proxy/metrics/cadvisor",
                },
            ],
        }
    )
    if zone in ("edge", authority(config)):
        scrape["scrape_configs"] += [
            {"job_name": "rabbitmq", "static_configs": [{"targets": ["rabbitmq:15692"]}]},
            {"job_name": "nats", "static_configs": [{"targets": ["nats:7777"]}]},
        ]
    rules = None
    if zone != central:
        remote = {
            "url": f"http://{OVERLAY[central + '-control']}:30909/api/v1/write",
            "queue_config": {"capacity": 2000, "max_shards": 2, "max_samples_per_send": 500},
        }
        if config["scenario"] == "D2":
            scrape["rule_files"] = ["/etc/prometheus/export-rules.yml"]
            rules = {
                "groups": [
                    {
                        "name": "approved-public-resources",
                        "interval": "5s",
                        "rules": [
                            {
                                "record": "eirvah_export:cpu_seconds:rate",
                                "expr": f'sum by (container) (rate(container_cpu_usage_seconds_total{{namespace="{ns}",container!=""}}[1m]))',
                            },
                            {
                                "record": "eirvah_export:resident_memory:bytes",
                                "expr": f'sum by (container) (container_memory_working_set_bytes{{namespace="{ns}",container!=""}})',
                            },
                        ],
                    }
                ]
            }
            remote["write_relabel_configs"] = [
                {
                    "source_labels": ["__name__"],
                    "regex": "eirvah_export:(cpu_seconds:rate|resident_memory:bytes)",
                    "action": "keep",
                },
                {"regex": "__name__|container|placement|scenario", "action": "labelkeep"},
            ]
        scrape["remote_write"] = [remote]
    return scrape, rules


def documents(config: dict, images: dict, state: dict) -> dict[str, list[dict]]:
    validate_images(images)
    validate_trust(config, state)
    plan = build_plan(config)
    result = {}
    auth = authority(config)
    baseline = {
        "id": config["id"],
        "edge": config["bindings"]["edge"],
        "cloud": config["bindings"][auth],
        "mqtt_topics": config["mqtt_topics"],
        "fixture": config["fixture"],
    }
    for zone, components in plan["zones"].items():
        namespace = config["bindings"][zone]["namespace"]
        if zone in ("edge", auth):
            docs = resources(
                baseline,
                "edge" if zone == "edge" else "cloud",
                OVERLAY[auth + "-control"],
                images["application"],
            )
        else:
            docs = [
                *base("mosquitto"),
                {
                    "apiVersion": "v1",
                    "kind": "PersistentVolumeClaim",
                    "metadata": {"name": "mqtt-data"},
                    "spec": {
                        "accessModes": ["ReadWriteOnce"],
                        "resources": {"requests": {"storage": "1Gi"}},
                    },
                },
            ]
        for component in ("prometheus", "kube-state-metrics"):
            docs += base(component)
        if zone == plan["monitoring"]:
            docs += base("grafana")
        # Never retain default development Secret/password definitions.
        docs = [d for d in docs if d["kind"] not in ("Secret", "Namespace")]
        for d in docs:
            name = d["metadata"]["name"]
            d["metadata"].setdefault("labels", {}).update(
                {"eirvah.uniza/purpose": OWNER, "eirvah.uniza/scenario": config["scenario"]}
            )
            if d["kind"] not in ("ClusterRole", "ClusterRoleBinding"):
                d["metadata"]["namespace"] = namespace
            if d["kind"] in ("RoleBinding", "ClusterRoleBinding"):
                for subject in d.get("subjects", []):
                    subject["namespace"] = namespace
            if d["kind"] in ("ClusterRole", "ClusterRoleBinding"):
                d["metadata"]["name"] = namespace + "-" + name
                if d["kind"] == "ClusterRoleBinding":
                    d["roleRef"]["name"] = namespace + "-" + d["roleRef"]["name"]
            if d["kind"] == "ConfigMap":
                if "rabbitmq.conf" in d.get("data", {}):
                    # Server auth + scoped broker credentials; no anonymous listener is exported.
                    d["data"] = {
                        "rabbitmq.conf": "loopback_users.guest = true\nload_definitions = /run/actuation-security/definitions.json\nlisteners.tcp.default = 5672\nlisteners.ssl.default = 5671\nssl_options.cacertfile = /run/actuation-security/server-ca.crt\nssl_options.certfile = /run/actuation-security/server.crt\nssl_options.keyfile = /run/actuation-security/server.key\nssl_options.verify = verify_none\nssl_options.fail_if_no_peer_cert = false\nmanagement.tcp.port = 15672\nprometheus.tcp.port = 15692\nmax_message_size = 1048576\n",
                        "enabled_plugins": "[rabbitmq_management,rabbitmq_prometheus].\n",
                    }
                if name == "grafana-datasources":
                    for key, value in d.get("data", {}).items():
                        d["data"][key] = value.replace(
                            "http://prometheus.eirvah-edge.svc.cluster.local:9090",
                            "http://prometheus:9090",
                        )
                if name == "prometheus-config":
                    scrape, rules = prometheus_config(config, zone)
                    d["data"] = {"prometheus.yml": yaml.safe_dump(scrape, sort_keys=False)}
                    if rules:
                        d["data"]["export-rules.yml"] = yaml.safe_dump(rules, sort_keys=False)
            if d["kind"] == "Service" and name == "prometheus" and zone == plan["monitoring"]:
                d["spec"]["type"] = "NodePort"
                d["spec"]["ports"][0]["nodePort"] = 30909
            if d["kind"] == "Service" and name == "grafana":
                d["spec"]["type"] = "NodePort"
                d["spec"]["ports"][0]["nodePort"] = 30300
            if d["kind"] != "Deployment":
                continue
            pod = d["spec"]["template"]
            pod.setdefault("metadata", {}).setdefault("labels", {}).update(
                {"eirvah.uniza/scenario": config["scenario"], "eirvah.uniza/placement": zone}
            )
            spec = pod["spec"]
            spec.setdefault("nodeSelector", {})["eirvah.uniza/placement"] = zone
            for c in spec["containers"]:
                image_key = (
                    c["name"] if c["name"] in IMAGE_KEYS - {"application"} else "application"
                )
                c["image"] = images[image_key]
                c["imagePullPolicy"] = "IfNotPresent"
                for e in list(c.get("env", [])):
                    if e["name"].endswith("_MQTT_USERNAME"):
                        e.pop("valueFrom", None)
                        e["value"] = "publisher" if name == "mqtt-uns-publisher" else "consumer"
                    if e["name"].endswith("_MQTT_PASSWORD"):
                        env_secret(
                            c,
                            e["name"],
                            "mqtt-clients",
                            "publisher-password"
                            if name == "mqtt-uns-publisher"
                            else "consumer-password",
                        )
                if name == "modbus-data-subscriber":
                    c["env"] = [
                        e
                        for e in c.get("env", [])
                        if e["name"] != "MODBUS_DATA_SUBSCRIBER_MQTT_USERNAME"
                    ]
                    c["env"].append(
                        {"name": "MODBUS_DATA_SUBSCRIBER_MQTT_USERNAME", "value": "consumer"}
                    )
                    env_secret(
                        c,
                        "MODBUS_DATA_SUBSCRIBER_MQTT_PASSWORD",
                        "mqtt-clients",
                        "consumer-password",
                    )
                if name == "rabbitmq" and c["name"] == "rabbitmq":
                    v = next(v for v in spec["volumes"] if v["name"] == "security")
                    v["secret"]["items"] = [
                        {"key": k, "path": k}
                        for k in ("definitions.json", "server-ca.crt", "server.crt", "server.key")
                    ]
                    spec["securityContext"] = {
                        "fsGroup": 999,
                        "fsGroupChangePolicy": "OnRootMismatch",
                    }
                    spec.setdefault("initContainers", []).append(
                        {
                            "name": "rabbitmq-cookie-permissions",
                            "image": c["image"],
                            "command": [
                                "sh",
                                "-ec",
                                "if [ -f /var/lib/rabbitmq/.erlang.cookie ]; then chmod 600 /var/lib/rabbitmq/.erlang.cookie; fi",
                            ],
                            "securityContext": {"runAsUser": 999, "runAsGroup": 999},
                            "volumeMounts": [
                                {"name": "broker-storage", "mountPath": "/var/lib/rabbitmq"}
                            ],
                            "resources": {
                                "requests": {"cpu": "10m", "memory": "16Mi"},
                                "limits": {"cpu": "100m", "memory": "64Mi"},
                            },
                        }
                    )
                if name == "mosquitto" and zone not in ("edge", auth):
                    spec.setdefault("securityContext", {})["fsGroup"] = 1883
                    volume = next(v for v in spec["volumes"] if v["name"] == "config")
                    volume.pop("configMap", None)
                    volume["secret"] = {
                        "secretName": "mqtt-link",
                        "items": [{"key": "mosquitto.conf", "path": "mosquitto.conf"}],
                    }
                    next(v for v in spec["volumes"] if v["name"] == "passwd")["secret"] = {
                        "secretName": "mqtt-link",
                        "items": [{"key": "passwd", "path": "passwd"}],
                    }
                    spec["volumes"] += [
                        {"name": "link-tls", "secret": {"secretName": "mqtt-link"}},
                        {
                            "name": "broker-storage",
                            "persistentVolumeClaim": {"claimName": "mqtt-data"},
                        },
                    ]
                    c["volumeMounts"] += [
                        {"name": "link-tls", "mountPath": "/run/link-tls", "readOnly": True},
                        {"name": "broker-storage", "mountPath": "/mosquitto/data"},
                    ]
                    d["spec"]["strategy"] = {"type": "Recreate"}
                if name == "mosquitto":
                    next(v for v in spec["volumes"] if v["name"] == "passwd")["secret"] = {
                        "secretName": "mqtt-link",
                        "items": [{"key": "passwd", "path": "passwd"}],
                    }
                    # Mount the ACL as a file rather than a projected Secret symlink.
                    c["volumeMounts"] = [
                        v for v in c["volumeMounts"] if v.get("mountPath") != "/run/mqtt-acl"
                    ]
                    c["volumeMounts"].append(
                        {
                            "name": "link-tls",
                            "mountPath": "/run/mqtt-acl",
                            "subPath": "acl",
                            "readOnly": True,
                        }
                    )
                if name == "prometheus" and c["name"] == "prometheus":
                    c["args"] = [a for a in c["args"] if not a.startswith("--web.enable-lifecycle")]
                    if zone == plan["monitoring"]:
                        c["args"].append("--web.enable-remote-write-receiver")
                    c["args"] = [
                        a
                        if not a.startswith("--storage.tsdb.retention.time")
                        else "--storage.tsdb.retention.time=24h"
                        for a in c["args"]
                    ]
                    spec.setdefault("volumes", []).append(
                        {
                            "name": "metrics-storage",
                            "persistentVolumeClaim": {"claimName": "metrics-data"},
                        }
                    )
                    c.setdefault("volumeMounts", []).append(
                        {"name": "metrics-storage", "mountPath": "/prometheus"}
                    )
                    spec["securityContext"] = {"fsGroup": 65534}
                    d["spec"]["strategy"] = {"type": "Recreate"}
                if name == "kube-state-metrics":
                    c["args"] = [a.replace("eirvah-edge", namespace) for a in c.get("args", [])]
        # Add only TLS broker NodePorts. Plaintext local services never become NodePorts.
        for broker, port, number in [("mosquitto", 8883, 30883)] + (
            [("rabbitmq", 5671, 30671)] if zone in ("edge", auth) else []
        ):
            existing = next(
                (
                    d
                    for d in docs
                    if d["kind"] == "Service" and d["metadata"]["name"] == broker + "-link"
                ),
                None,
            )
            if not existing:
                service = next(
                    d for d in docs if d["kind"] == "Service" and d["metadata"]["name"] == broker
                )
                docs.append(
                    nodeport(
                        broker + "-link", copy.deepcopy(service["spec"]["selector"]), port, number
                    )
                )
        docs.append(
            {
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaim",
                "metadata": {"name": "metrics-data"},
                "spec": {
                    "accessModes": ["ReadWriteOnce"],
                    "resources": {"requests": {"storage": "5Gi"}},
                },
            }
        )
        docs += [
            {
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "ClusterRole",
                "metadata": {"name": namespace + "-prometheus-nodes"},
                "rules": [
                    {"apiGroups": [""], "resources": ["nodes"], "verbs": ["get", "list", "watch"]},
                    {"apiGroups": [""], "resources": ["nodes/proxy"], "verbs": ["get"]},
                ],
            },
            {
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "ClusterRoleBinding",
                "metadata": {"name": namespace + "-prometheus-nodes"},
                "roleRef": {
                    "apiGroup": "rbac.authorization.k8s.io",
                    "kind": "ClusterRole",
                    "name": namespace + "-prometheus-nodes",
                },
                "subjects": [
                    {"kind": "ServiceAccount", "name": "prometheus", "namespace": namespace}
                ],
            },
        ]
        docs.append(mqtt_secret(config, zone, state))
        if zone == "edge":
            docs.append(
                secret(
                    config,
                    zone,
                    "mqtt-clients",
                    {
                        "publisher-password": b64(state["zones"][zone]["mqtt"]["publisher"]),
                        "consumer-password": b64(state["zones"][zone]["mqtt"]["consumer"]),
                    },
                )
            )
        if zone in ("edge", auth):
            command = copy.deepcopy(state["zones"][zone]["actuation"])
            command["metadata"] = secret(config, zone, "actuation-security", {})["metadata"]
            command["data"]["server-ca.crt"] = state["zones"][zone]["tls"]["ca.crt"]
            docs.append(command)
        if zone == plan["monitoring"]:
            docs.append(
                secret(
                    config,
                    zone,
                    "grafana-admin",
                    {
                        "admin-user": b64("researcher"),
                        "admin-password": b64(state["grafana_password"]),
                    },
                )
            )
        # Normalize added objects, make all objects attributable and enforce ingress isolation.
        for d in docs:
            if d["kind"] not in ("ClusterRole", "ClusterRoleBinding"):
                d["metadata"]["namespace"] = namespace
            d["metadata"].setdefault("labels", {}).update(
                {"eirvah.uniza/purpose": OWNER, "eirvah.uniza/scenario": config["scenario"]}
            )
        docs.insert(
            0,
            {
                "apiVersion": "v1",
                "kind": "Namespace",
                "metadata": {
                    "name": namespace,
                    "labels": {
                        "eirvah.uniza/purpose": OWNER,
                        "eirvah.uniza/scenario": config["scenario"],
                    },
                },
            },
        )
        docs.append(
            {
                "apiVersion": "networking.k8s.io/v1",
                "kind": "NetworkPolicy",
                "metadata": {"name": "selected-ingress", "namespace": namespace},
                "spec": {
                    "podSelector": {},
                    "policyTypes": ["Ingress"],
                    "ingress": [
                        {"from": [{"podSelector": {}}]},
                        {
                            "from": [
                                {"ipBlock": {"cidr": "10.200.0.0/24"}},
                                {
                                    "ipBlock": {
                                        "cidr": {
                                            "edge": "10.80.10.0/24",
                                            "cloud": "10.80.20.0/24",
                                            "private": "10.92.0.0/24",
                                        }[zone]
                                    }
                                },
                            ],
                            "ports": [
                                {"protocol": "TCP", "port": p} for p in (5671, 8883, 9090, 3000)
                            ],
                        },
                    ],
                },
            }
        )
        config_digest = hashlib.sha256(
            json.dumps(
                [
                    {"kind": d["kind"], "name": d["metadata"]["name"], "data": d.get("data", {})}
                    for d in docs
                    if d["kind"] in ("ConfigMap", "Secret")
                ],
                sort_keys=True,
            ).encode()
        ).hexdigest()
        for d in docs:
            d["metadata"].setdefault("labels", {}).update(
                {"eirvah.uniza/purpose": OWNER, "eirvah.uniza/scenario": config["scenario"]}
            )
            if d["kind"] == "Deployment":
                d["spec"]["template"].setdefault("metadata", {}).setdefault("annotations", {})[
                    "eirvah.uniza/config-sha256"
                ] = config_digest
        actual = {d["metadata"]["name"] for d in docs if d["kind"] == "Deployment"}
        if actual != set(components):
            raise ValueError("Rendered deployments do not match the scenario placement")
        result[zone] = docs
    return result


def private_directory(path: Path) -> Path:
    resolved = path.resolve()
    if resolved.is_relative_to(ROOT) and resolved.relative_to(ROOT).parts[:1] not in {
        ("results",),
        ("local",),
    }:
        raise ValueError(
            "Keep generated trust/manifests in ignored results/local or outside the repository"
        )
    resolved.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        resolved.chmod(0o700)
    return resolved


def write_private(path: Path, value: dict) -> None:
    with os.fdopen(
        os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600),
        "w",
        encoding="utf-8",
        newline="\n",
    ) as stream:
        json.dump(value, stream, indent=2)
        stream.write("\n")


def retained_trust(config: dict, directory: Path) -> dict:
    directory = private_directory(directory)
    path = directory / "trust.json"
    if path.exists():
        if os.name == "posix" and path.stat().st_mode & 0o077:
            raise ValueError("Trust file permissions must be private")
        state = json.loads(path.read_text(encoding="utf-8"))
        validate_trust(config, state)
        return state
    state = new_trust(config)
    validate_trust(config, state)
    write_private(path, state)
    return state


def invoke(
    config: dict, zone: str, *args: str, payload: dict | None = None, timeout: int = 120
) -> str:
    binding = config["bindings"][zone]
    result = subprocess.run(
        ["kubectl", "--context", binding["context"], "--namespace", binding["namespace"], *args],
        input=json.dumps(payload) if payload else None,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=timeout,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(
            f"Explicit {zone} Kubernetes operation {args[0]} failed; secret-bearing output suppressed"
        )
    return result.stdout


def validate_cluster(config: dict, zone: str, server: str, nodes: list[dict]) -> None:
    if server.strip() != f"https://{OVERLAY[zone + '-control']}:6443":
        raise ValueError("Kubernetes context does not target the selected protected API endpoint")
    expected = {zone + "-" + suffix for suffix in ("control", "worker-1", "worker-2")}
    if {n["metadata"]["name"] for n in nodes} != expected:
        raise ValueError("Cluster node inventory differs from the selected realization")
    for node in nodes:
        labels = node["metadata"].get("labels", {})
        if (
            labels.get("eirvah.uniza/placement") != zone
            or labels.get("eirvah.uniza/scenario") != config["scenario"]
        ):
            raise ValueError("Cluster node ownership/scenario labels do not match")
        if not any(
            c["type"] == "Ready" and c["status"] == "True"
            for c in node.get("status", {}).get("conditions", [])
        ):
            raise ValueError("Selected cluster contains an unready node")


def bind_nodeport_sources(zone: str, nodes: list[dict], docs: list[dict]) -> None:
    """Bind only verified node VXLAN gateway addresses, never the entire pod CIDR."""
    pod_cidr = ipaddress.ip_network(
        {"edge": "10.100.0.0/16", "cloud": "10.102.0.0/16", "private": "10.104.0.0/16"}[zone]
    )
    gateways: set[str] = set()
    for node in nodes:
        spec = node.get("spec", {})
        raw = spec.get("podCIDR")
        if not isinstance(raw, str):
            raise ValueError("Every selected node must advertise an IPv4 pod CIDR")
        network = ipaddress.ip_network(raw)
        if (
            network.version != 4
            or network.prefixlen != 24
            or not network.subnet_of(pod_cidr)
            or spec.get("podCIDRs", [raw]) != [raw]
        ):
            raise ValueError("Node pod CIDR differs from the selected IPv4 VXLAN realization")
        gateways.add(str(network.network_address) + "/32")
    if len(gateways) != 3 or len(nodes) != 3:
        raise ValueError("Three distinct node pod allocations are required")
    policies = [
        d
        for d in docs
        if d["kind"] == "NetworkPolicy" and d["metadata"]["name"] == "selected-ingress"
    ]
    if len(policies) != 1:
        raise ValueError("Expected one selected-ingress policy")
    ingress = policies[0]["spec"]["ingress"][1]
    if ingress["ports"] != [{"protocol": "TCP", "port": port} for port in (5671, 8883, 9090, 3000)]:
        raise ValueError("Protected NodePort policy ports require review")
    host_cidr = {"edge": "10.80.10.0/24", "cloud": "10.80.20.0/24", "private": "10.92.0.0/24"}[zone]
    ingress["from"] = [
        {"ipBlock": {"cidr": cidr}} for cidr in ["10.200.0.0/24", host_cidr, *sorted(gateways)]
    ]


def validate_existing(config: dict, zone: str, existing: list[dict], desired: list[dict]) -> None:
    secrets_by_name = {d["metadata"]["name"]: d for d in desired if d["kind"] == "Secret"}
    for item in existing:
        labels = item["metadata"].get("labels", {})
        if (
            labels.get("eirvah.uniza/purpose") != OWNER
            or labels.get("eirvah.uniza/scenario") != config["scenario"]
        ):
            raise ValueError("Refusing to overwrite an object not owned by this scenario")
        if item["kind"] == "Secret":
            target = secrets_by_name[item["metadata"]["name"]]
            editable = (
                {"mosquitto.conf", "acl"} if item["metadata"]["name"] == "mqtt-link" else set()
            )
            before = {k: v for k, v in item.get("data", {}).items() if k not in editable}
            after = {k: v for k, v in target.get("data", {}).items() if k not in editable}
            if before != after:
                raise ValueError(
                    "Live and retained credentials differ; explicit recovery/renewal is required"
                )


def apply(config: dict, rendered: dict, *, execute: bool) -> None:
    if not execute:
        print(
            "NOT EXECUTED: apply the reviewed scenario only from the protected controller with --execute"
        )
        return
    if sys.platform != "linux":
        raise ValueError(
            "Execute from the Linux protected controller with its explicit kubeconfigs"
        )
    if config["scenario"] == "D2" and config.get("public_exports_approved") is not True:
        raise ValueError(
            "Review the explicit synthetic MQTT/resource export policy before enabling D2 public export"
        )
    rendered = copy.deepcopy(rendered)
    # Preflight every cluster before making the first mutation in any cluster.
    for zone, docs in rendered.items():
        server = invoke(
            config,
            zone,
            "config",
            "view",
            "--minify",
            "-o",
            "jsonpath={.clusters[0].cluster.server}",
        )
        nodes = json.loads(invoke(config, zone, "get", "nodes", "-o", "json"))["items"]
        validate_cluster(config, zone, server, nodes)
        bind_nodeport_sources(zone, nodes, docs)
        lookup = {
            "apiVersion": "v1",
            "kind": "List",
            "items": [{k: d[k] for k in ("apiVersion", "kind", "metadata")} for d in docs],
        }
        raw = invoke(
            config, zone, "get", "-f", "-", "--ignore-not-found", "-o", "json", payload=lookup
        )
        found = json.loads(raw) if raw.strip() else {"items": []}
        validate_existing(config, zone, found.get("items", [found] if found else []), docs)
    for zone in dict.fromkeys((config["monitoring"], authority(config), "edge")):
        docs = rendered[zone]
        priorities = {
            "Namespace": 0,
            "Secret": 1,
            "ConfigMap": 1,
            "ServiceAccount": 1,
            "Role": 1,
            "RoleBinding": 1,
            "ClusterRole": 1,
            "ClusterRoleBinding": 1,
            "PersistentVolumeClaim": 1,
            "Service": 2,
            "NetworkPolicy": 2,
            "Deployment": 3,
        }
        ordered = sorted(docs, key=lambda d: priorities.get(d["kind"], 2))
        invoke(
            config,
            zone,
            "apply",
            "--server-side",
            "--field-manager=eirvah-study",
            "-f",
            "-",
            payload={"apiVersion": "v1", "kind": "List", "items": ordered},
        )
        for doc in docs:
            if doc["kind"] == "Deployment":
                invoke(
                    config,
                    zone,
                    "rollout",
                    "status",
                    "deployment/" + doc["metadata"]["name"],
                    "--timeout=300s",
                    timeout=310,
                )
        print(
            zone
            + ": scenario resources applied and deployments available; functional acceptance remains separate"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["plan", "render", "apply"])
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--images", type=Path)
    parser.add_argument("--state-dir", type=Path)
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    try:
        config = load_config(args.config)
        plan = build_plan(config)
        if args.command == "plan":
            print(json.dumps(plan, indent=2))
            return 0
        if args.command == "apply" and not args.execute:
            apply(config, {}, execute=False)
            return 0
        if not args.images or not args.state_dir:
            raise ValueError(
                "Explicit immutable images and private retained state directory are required"
            )
        images = json.loads(args.images.read_text(encoding="utf-8-sig"))
        validate_images(images)
        plan["images"] = images
        plan["config_sha256"] = hashlib.sha256(
            json.dumps(config, sort_keys=True).encode()
        ).hexdigest()
        plan["renderer_sha256"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        plan["topology_sha256"] = hashlib.sha256(
            (ROOT / "scripts/deployment_topology.py").read_bytes()
        ).hexdigest()
        state = retained_trust(config, args.state_dir)
        rendered = documents(config, images, state)
        if args.command == "render":
            if not args.output_dir:
                raise ValueError("Select a new private output directory")
            directory = private_directory(args.output_dir)
            if any(directory.iterdir()):
                raise ValueError("Refusing to overwrite an existing rendered bundle")
            for zone, docs in rendered.items():
                write_private(
                    directory / (zone + ".json"),
                    {"apiVersion": "v1", "kind": "List", "items": docs},
                )
            write_private(directory / "plan.json", plan)
            print(
                "Rendered private manifests; credentials retained without printing; no cluster contacted"
            )
        else:
            apply(config, rendered, execute=True)
        return 0
    except (ValueError, KeyError, OSError, RuntimeError, subprocess.SubprocessError) as exc:
        # Do not echo malformed state values, broker URLs, command stderr or secret contents.
        print(
            "scenario deployment stopped: "
            + type(exc).__name__
            + "; review explicit inputs/ownership and retained trust",
            file=sys.stderr,
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

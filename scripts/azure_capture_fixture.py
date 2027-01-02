"""Owned, private Kubernetes fixtures for Azure E1/E2. Rendering has no side effects."""

from __future__ import annotations

import copy
import json
import re
from pathlib import Path

from azure_capture_capacity import WORKER_RESOURCES, assess_capacity
from azure_capture_semantics import assets
from e0_capture import Cluster

ROOT = Path(__file__).resolve().parents[1]
OWNER = "azure-campaign-benchmark"
NAMES = {"edge": "eirvah-d3-e2", "cloud": "eirvah-d3-e1"}
SCRIPTS = (
    "azure_capture_worker.py",
    "azure_capture_semantics.py",
    "e1_processing.py",
    "e1_completion.py",
    "interoperability.py",
    "e2_native_fixture.py",
)


def labels(request, role=None):
    value = {
        "eirvah.uniza/purpose": OWNER,
        "eirvah.uniza/campaign": request["run_id"],
        "eirvah.uniza/scenario": "D3",
    }
    if role:
        value["app.kubernetes.io/name"] = role
    return value


def documents(request, images):
    if set(images) != {"application", "nats"} or any(
        not re.fullmatch(r"[^\s]+@sha256:[a-f0-9]{64}", value) for value in images.values()
    ):
        raise ValueError("Benchmark images must use immutable registry digests")
    case = request["case"]
    e2 = case["family"] == "e2"
    variant = case["variant"] if e2 else "canonical"
    stage = case["workload"] if e2 else "before"
    configs = assets(variant, stage)
    configs["policy.yaml"] = (
        ROOT / "deploy/k3s/base/actuation-event-validator/actuation-policy.yaml"
    ).read_text()
    scripts = {name: (ROOT / "scripts" / name).read_text() for name in SCRIPTS}
    result = {}
    for zone, namespace in NAMES.items():

        def obj(kind, name, namespace=namespace, **values):
            return {
                "apiVersion": "v1",
                "kind": kind,
                "metadata": {"name": name, "namespace": namespace, "labels": labels(request)},
                **values,
            }

        docs = [
            {
                "apiVersion": "v1",
                "kind": "Namespace",
                "metadata": {"name": namespace, "labels": labels(request)},
            },
            obj("ConfigMap", "capture-code", immutable=True, data=scripts),
        ]
        # Per-case configuration is immutable; only an owned previous ConfigMap is replaced at reset.
        docs.append(obj("ConfigMap", "capture-config", immutable=True, data=configs))
        roles = ["nats", "worker"] if zone == "cloud" else ["source"]
        for role in roles:
            selector = labels(request, role)
            if role == "nats":
                container = {
                    "name": role,
                    "image": images["nats"],
                    "ports": [{"containerPort": 4222}],
                    "resources": {
                        "requests": {"cpu": "50m", "memory": "64Mi"},
                        "limits": {"memory": "256Mi"},
                    },
                }
                volumes = []
            else:
                container = {
                    "name": role,
                    "image": images["application"],
                    "command": ["python"],
                    "args": [
                        "/workspace/scripts/"
                        + (
                            "azure_capture_worker.py"
                            if role == "worker"
                            else "e2_native_fixture.py"
                        )
                    ],
                    "env": [
                        {"name": "PYTHONPATH", "value": "/workspace/scripts"},
                        {"name": "NATS_URL", "value": "nats://nats:4222"},
                        {"name": "E1_EAGER_START", "value": "1"},
                        {
                            "name": "E1_MODE",
                            "value": "separate" if case["variant"] == "separate" else "shared",
                        },
                    ],
                    "volumeMounts": [
                        {"name": "code", "mountPath": "/workspace/scripts", "readOnly": True},
                        {"name": "config", "mountPath": "/etc/e1", "readOnly": True},
                        {"name": "cases", "mountPath": "/cases"},
                    ],
                    "resources": {
                        "requests": {"cpu": "100m", "memory": "512Mi"},
                        "limits": {"cpu": "1", "memory": "1Gi"},
                    },
                }
                volumes = [
                    {"name": "code", "configMap": {"name": "capture-code"}},
                    {"name": "config", "configMap": {"name": "capture-config"}},
                    {"name": "cases", "emptyDir": {}},
                ]
                if role == "worker":
                    container["env"].append(
                        {"name": "E1_CAPTURE_ID", "value": request["request_sha256"]}
                    )
                    container["resources"] = copy.deepcopy(WORKER_RESOURCES)
                    container.update(
                        ports=[{"containerPort": 8080}],
                        readinessProbe={
                            "httpGet": {"path": "/readyz", "port": 8080},
                            "periodSeconds": 2,
                        },
                    )
                else:
                    container["readinessProbe"] = {
                        "exec": {
                            "command": [
                                "python",
                                "-c",
                                "from pathlib import Path; assert Path('/cases/ready.json').is_file()",
                            ]
                        },
                        "periodSeconds": 2,
                    }
            container["imagePullPolicy"] = "IfNotPresent"
            replicas = 3 if role == "worker" and case["variant"] == "three" else 1
            deployment = {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": role, "namespace": namespace, "labels": labels(request)},
                "spec": {
                    "replicas": replicas,
                    "selector": {"matchLabels": selector},
                    "template": {
                        "metadata": {"labels": selector},
                        "spec": {
                            "automountServiceAccountToken": False,
                            "containers": [container],
                            "volumes": volumes,
                        },
                    },
                },
            }
            if role == "worker":
                deployment["spec"]["template"]["spec"]["affinity"] = {
                    "nodeAffinity": {
                        "requiredDuringSchedulingIgnoredDuringExecution": {
                            "nodeSelectorTerms": [
                                {
                                    "matchExpressions": [
                                        {"key": key, "operator": "DoesNotExist"}
                                        for key in (
                                            "node-role.kubernetes.io/control-plane",
                                            "node-role.kubernetes.io/master",
                                        )
                                    ]
                                    + [
                                        {
                                            "key": "kubernetes.io/os",
                                            "operator": "In",
                                            "values": ["linux"],
                                        },
                                        {
                                            "key": "kubernetes.io/arch",
                                            "operator": "In",
                                            "values": ["amd64"],
                                        },
                                    ]
                                }
                            ]
                        }
                    },
                    "podAntiAffinity": {
                        "preferredDuringSchedulingIgnoredDuringExecution": [
                            {
                                "weight": 100,
                                "podAffinityTerm": {
                                    "topologyKey": "kubernetes.io/hostname",
                                    "labelSelector": {"matchLabels": selector},
                                },
                            }
                        ]
                    },
                }
            docs.append(deployment)
            ports = [4222] if role == "nats" else [8080] if role == "worker" else [4840, 5020, 1102]
            docs.append(
                obj(
                    "Service",
                    role,
                    spec={
                        "type": "ClusterIP",
                        "selector": selector,
                        "ports": [
                            {"name": "p" + str(p), "port": p, "targetPort": p} for p in ports
                        ],
                    },
                )
            )
        if zone == "cloud" and case["variant"] == "hpa":
            docs.append(
                {
                    "apiVersion": "autoscaling/v2",
                    "kind": "HorizontalPodAutoscaler",
                    "metadata": {
                        "name": "worker",
                        "namespace": namespace,
                        "labels": labels(request),
                    },
                    "spec": {
                        "scaleTargetRef": {
                            "apiVersion": "apps/v1",
                            "kind": "Deployment",
                            "name": "worker",
                        },
                        "minReplicas": 1,
                        "maxReplicas": 3,
                        "metrics": [
                            {
                                "type": "Resource",
                                "resource": {
                                    "name": "cpu",
                                    "target": {"type": "Utilization", "averageUtilization": 60},
                                },
                            }
                        ],
                        "behavior": {"scaleDown": {"stabilizationWindowSeconds": 30}},
                    },
                }
            )
        docs.append(
            {
                "apiVersion": "networking.k8s.io/v1",
                "kind": "NetworkPolicy",
                "metadata": {"name": "isolated", "namespace": namespace, "labels": labels(request)},
                "spec": {
                    "podSelector": {},
                    "policyTypes": ["Ingress", "Egress"],
                    "ingress": [{"from": [{"podSelector": {}}]}],
                    "egress": [
                        {"to": [{"podSelector": {}}]},
                        {
                            "to": [
                                {
                                    "namespaceSelector": {
                                        "matchLabels": {
                                            "kubernetes.io/metadata.name": "kube-system"
                                        }
                                    }
                                }
                            ],
                            "ports": [
                                {"protocol": protocol, "port": 53} for protocol in ("UDP", "TCP")
                            ],
                        },
                    ],
                },
            }
        )
        result[zone] = docs
    return result


class Fixtures:
    def __init__(self, request):
        self.request = request
        self.clusters = {
            zone: Cluster(binding["context"], NAMES[zone])
            for zone, binding in request["bindings"].items()
        }

    def owned(self, zone):
        raw = self.clusters[zone].run(
            "get", "namespace", NAMES[zone], "--ignore-not-found", "-o", "json"
        )
        if not raw.strip():
            return False
        metadata = json.loads(raw)["metadata"]
        if any(metadata.get("labels", {}).get(k) != v for k, v in labels(self.request).items()):
            raise ValueError("Refusing a foreign benchmark namespace")
        return True

    def remove(self):
        existing = {zone: self.owned(zone) for zone in self.clusters}
        for zone, exists in existing.items():
            if exists:
                self.clusters[zone].run(
                    "delete", "namespace", NAMES[zone], "--wait=true", "--timeout=90s", timeout=100
                )
                if self.owned(zone):
                    raise RuntimeError("Benchmark removal unconfirmed")

    def capacity(self):
        cluster = self.clusters["cloud"]
        return assess_capacity(
            json.loads(cluster.run("get", "nodes", "-o", "json"))["items"],
            json.loads(cluster.run("get", "pods", "-A", "-o", "json"))["items"],
            namespace=NAMES["cloud"],
            owner=labels(self.request),
        )

    def require_capacity(self):
        report = self.capacity()
        if report["status"] != "pass":
            raise ValueError("Benchmark capacity preflight failed: " + report["reason"])
        return report

    def verify(self, images):
        expected = documents(self.request, images)
        for zone, docs in expected.items():
            if not self.owned(zone):
                raise ValueError("Required owned fixture is missing")
            for document in docs:
                kind, name = document["kind"], document["metadata"]["name"]
                if kind not in {"ConfigMap", "Deployment", "NetworkPolicy"}:
                    continue
                actual = json.loads(
                    self.clusters[zone].run("get", kind.lower(), name, "-o", "json")
                )
                if actual["metadata"].get("labels") != document["metadata"]["labels"]:
                    raise ValueError("Fixture object ownership drift")
                if kind == "NetworkPolicy" and actual.get("spec") != document["spec"]:
                    raise ValueError("Fixture network policy drift")
                if kind == "ConfigMap" and (
                    actual.get("data") != document["data"] or actual.get("immutable") is not True
                ):
                    raise ValueError("Fixture code/configuration drift")
                if kind == "Deployment":
                    if actual["spec"]["template"]["spec"].get("affinity") != document["spec"][
                        "template"
                    ]["spec"].get("affinity"):
                        raise ValueError("Fixture scheduling drift")
                    desired = document["spec"]["template"]["spec"]["containers"][0]
                    observed = actual["spec"]["template"]["spec"]["containers"][0]
                    for field in ("image", "command", "args", "env", "volumeMounts", "resources"):
                        if observed.get(field) != desired.get(field):
                            raise ValueError("Fixture deployment drift")
        self.require_capacity()
        return True

    def prepare(self, images):
        docs = documents(self.request, images)
        # Inspect both ownership boundaries before any mutation.
        for zone in self.clusters:
            self.owned(zone)
        self.require_capacity()
        self.remove()
        for zone, resources in docs.items():
            self.clusters[zone].run(
                "apply",
                "-f",
                "-",
                input=json.dumps({"apiVersion": "v1", "kind": "List", "items": resources}),
                timeout=45,
            )
        for zone, roles in (("edge", ("source",)), ("cloud", ("nats", "worker"))):
            for role in roles:
                self.clusters[zone].run(
                    "rollout", "status", "deployment/" + role, "--timeout=120s", timeout=130
                )
        return docs

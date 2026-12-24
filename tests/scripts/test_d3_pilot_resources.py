import json

import d3_pilot_resources as resources


def test_missing_metrics_server_uses_authenticated_summary(monkeypatch):
    binding = {"context": "owned", "namespace": "pilot"}

    def missing(_):
        raise RuntimeError("metrics API absent")

    monkeypatch.setattr(resources, "kube_sample", missing)
    monkeypatch.setattr(
        resources, "kubelet_sample", lambda b: {"backend": "kubelet-summary", "binding": b}
    )

    result = resources.sample_binding(binding)

    assert result == {"backend": "kubelet-summary", "binding": binding}


def test_summary_matches_pod_uid_and_reports_missing_container(monkeypatch):
    pod = {
        "metadata": {"name": "app", "uid": "uid"},
        "spec": {"nodeName": "owned-node", "containers": [{"name": "app"}, {"name": "sidecar"}]},
        "status": {},
    }
    summary = {
        "pods": [
            {
                "podRef": {"name": "app", "namespace": "pilot", "uid": "uid"},
                "containers": [
                    {
                        "name": "app",
                        "cpu": {"usageNanoCores": 250000000, "time": "now"},
                        "memory": {"workingSetBytes": 4096},
                    }
                ],
            }
        ]
    }

    class Reader:
        def __init__(self, **kwargs):
            pass

        def run(self, *args):
            return json.dumps({"items": [pod]} if args[1] == "pods" else summary)

    monkeypatch.setattr(resources, "Cluster", Reader)

    result = resources.kubelet_sample({"context": "owned", "namespace": "pilot"})

    assert result["backend"] == "kubelet-summary"
    assert result["values"][0]["cpu_cores"] == 0.25
    assert result["values"][0]["memory_bytes"] == 4096
    assert result["missing_pods"] == ["uid"]

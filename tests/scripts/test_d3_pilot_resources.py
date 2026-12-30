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


def test_new_worker_missing_from_metrics_server_uses_more_complete_kubelet_sample(monkeypatch):
    primary = {"status": "ok", "values": [{"uid": "old"}], "missing_pods": ["new"]}
    fallback = {
        "backend": "kubelet-summary",
        "values": [{"uid": "old"}, {"uid": "new"}],
        "missing_pods": [],
    }
    monkeypatch.setattr(resources, "kube_sample", lambda _: primary)
    monkeypatch.setattr(resources, "kubelet_sample", lambda _: fallback)

    result = resources.sample_binding({"context": "owned", "namespace": "pilot"})

    assert result["backend"] == "kubelet-summary"
    assert result["missing_pods"] == []
    assert result["metrics_server_sample"] == primary


def test_incomplete_kubelet_fallback_does_not_discard_available_metrics(monkeypatch):
    primary = {"status": "ok", "values": [{"uid": "old"}], "missing_pods": ["new"]}
    fallback = {"backend": "kubelet-summary", "values": [], "missing_pods": ["old", "new"]}
    monkeypatch.setattr(resources, "kube_sample", lambda _: primary)
    monkeypatch.setattr(resources, "kubelet_sample", lambda _: fallback)

    result = resources.sample_binding({"context": "owned", "namespace": "pilot"})

    assert result["values"] == primary["values"]
    assert result["missing_pods"] == ["new"]
    assert result["kubelet_fallback_sample"] == fallback


def test_failed_partial_metrics_fallback_retains_missing_usage_and_error(monkeypatch):
    primary = {"status": "ok", "values": [{"uid": "old"}], "missing_pods": ["new"]}
    monkeypatch.setattr(resources, "kube_sample", lambda _: primary)

    def unavailable(_):
        raise TimeoutError("summary unavailable")

    monkeypatch.setattr(resources, "kubelet_sample", unavailable)

    result = resources.sample_binding({"context": "owned", "namespace": "pilot"})

    assert result["values"] == primary["values"]
    assert result["missing_pods"] == ["new"]
    assert result["kubelet_fallback_error"] == "TimeoutError"

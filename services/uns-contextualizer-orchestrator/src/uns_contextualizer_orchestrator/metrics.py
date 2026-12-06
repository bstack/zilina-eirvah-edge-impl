"""Prometheus metrics for the UNS contextualizer orchestrator (spec §§6.1, 7.2)."""

from __future__ import annotations

from eirvah_observability.metrics import make_counter, make_gauge, make_histogram
from nats.aio.subscription import Subscription
from prometheus_client.registry import REGISTRY, CollectorRegistry


class PipelineMetrics:
    def __init__(self, registry: CollectorRegistry = REGISTRY) -> None:
        self._pending = make_gauge(
            "pipeline_pending_messages",
            "Raw ingress messages waiting for a pipeline callback",
            labelnames=[],
            registry=registry,
        )
        self._source_age = make_histogram(
            "pipeline_source_age_seconds",
            "Source age when the pipeline begins, including callback backlog",
            labelnames=["path"],
            registry=registry,
            buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300, 900),
        )
        self._success = make_counter(
            "pipeline_success_total",
            "Pipeline messages processed successfully end-to-end",
            labelnames=["path"],
            registry=registry,
        )
        self._stage_error = make_counter(
            "pipeline_stage_error_total",
            "Pipeline stage errors (worker replied status=error)",
            labelnames=["path", "stage", "reason"],
            registry=registry,
        )
        self._stage_timeout = make_counter(
            "pipeline_stage_timeout_total",
            "Pipeline stage timeouts",
            labelnames=["path", "stage"],
            registry=registry,
        )
        self._e2e_latency = make_histogram(
            "pipeline_e2e_latency_seconds",
            "End-to-end latency from ingress to MQTT publish",
            labelnames=["path"],
            registry=registry,
        )

    def inc_success(self, *, path: str) -> None:
        self._success.labels(path=path).inc()

    def inc_stage_error(self, *, path: str, stage: str, reason: str) -> None:
        self._stage_error.labels(path=path, stage=stage, reason=reason).inc()

    def inc_stage_timeout(self, *, path: str, stage: str) -> None:
        self._stage_timeout.labels(path=path, stage=stage).inc()

    def observe_e2e_latency(self, *, path: str, seconds: float) -> None:
        self._e2e_latency.labels(path=path).observe(seconds)

    def track_backlog(self, subscriptions: list[Subscription]) -> None:
        self._pending.set_function(lambda: sum(s.pending_msgs for s in subscriptions))

    def observe_source_age(self, *, path: str, seconds: float) -> None:
        self._source_age.labels(path=path).observe(seconds)

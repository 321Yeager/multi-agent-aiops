"""External telemetry adapters."""

from adapters.prometheus.client import PrometheusClient, PrometheusError

__all__ = ["PrometheusClient", "PrometheusError"]

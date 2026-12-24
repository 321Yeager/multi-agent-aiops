import unittest
from datetime import datetime, timedelta, timezone

from adapters.prometheus.client import MetricSample, MetricSeries, PrometheusError, QueryResult
from agents.monitor_agent import MonitorAgent
from config.settings import Settings
from core.event_bus import InMemoryEventBus
from models.events import IncidentState


class FakePrometheus:
    def __init__(self, result=None, error=None):
        self.result = result
        self.error = error
        self.calls = []

    async def query_range(self, promql, start, end, step):
        self.calls.append((promql, start, end, step))
        if self.error:
            raise self.error
        return self.result


def query_state(service="order-service", namespace="production"):
    end = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return IncidentState(metadata={"prometheus_query": {
        "metric_name": "cpu_usage",
        "service": service,
        "namespace": namespace,
        "start": end - timedelta(minutes=10),
        "end": end,
        "step": 15,
    }})


class PrometheusMonitorTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.bus = InMemoryEventBus()
        await self.bus.start()

    async def asyncTearDown(self):
        await self.bus.stop()

    def make_agent(self, prometheus):
        return MonitorAgent(
            self.bus,
            prometheus_client=prometheus,
            prometheus_query_template=Settings(_env_file=None).prometheus_query_template,
        )

    @staticmethod
    def anomalous_result():
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        labels = {"__name__": "cpu_usage", "service": "order-service", "namespace": "production"}
        values = [10, 11, 10, 12, 9] * 6 + [100]
        samples = tuple(MetricSample(labels, float(value), start + timedelta(seconds=15 * index)) for index, value in enumerate(values))
        return QueryResult("matrix", (MetricSeries(labels, samples),))

    async def test_range_data_builds_baseline_and_generates_alert(self):
        prometheus = FakePrometheus(self.anomalous_result())
        agent = self.make_agent(prometheus)
        state = await agent.process(query_state())
        self.assertIsNotNone(state.alert_event)
        self.assertEqual(state.alert_event.metric_value, 100)
        self.assertEqual(state.alert_event.target_service, "order-service")
        self.assertEqual(state.metadata["metric_source"], "prometheus")
        self.assertEqual(state.metadata["metric_query"]["series_count"], 1)
        self.assertEqual(
            prometheus.calls[0][0],
            '{metric_name="cpu_usage",service="order-service",namespace="production"}',
        )

    async def test_normal_range_does_not_generate_alert(self):
        result = self.anomalous_result()
        normal = MetricSeries(result.series[0].labels, result.series[0].samples[:-1] + (MetricSample(result.series[0].labels, 10.5, result.series[0].samples[-1].timestamp),))
        state = await self.make_agent(FakePrometheus(QueryResult("matrix", (normal,)))).process(query_state())
        self.assertIsNone(state.alert_event)

    async def test_empty_range_does_not_fall_back_to_demo(self):
        state = await self.make_agent(FakePrometheus(QueryResult("matrix", ()))).process(query_state())
        self.assertIsNone(state.alert_event)
        self.assertEqual(state.status, "open")

    async def test_prometheus_failure_propagates_without_demo_alert(self):
        state = query_state()
        with self.assertRaises(PrometheusError):
            await self.make_agent(FakePrometheus(error=PrometheusError("offline"))).process(state)
        self.assertIsNone(state.alert_event)

    async def test_repeated_range_does_not_duplicate_timestamped_baseline(self):
        prometheus = FakePrometheus(self.anomalous_result())
        agent = self.make_agent(prometheus)
        await agent.process(query_state())
        key = next(iter(agent._history))
        self.assertEqual(len(agent._history[key]), 31)
        # A second incident may fire independently, but must not append the same baseline twice.
        await agent.process(query_state())
        self.assertEqual(len(agent._history[key]), 31)

    async def test_manual_metric_history_is_isolated_by_service_and_namespace(self):
        agent = MonitorAgent(self.bus)
        key = agent._history_key("cpu_usage", "order-service", {"namespace": "production"})
        agent._history[key] = [10, 11, 10, 12, 9] * 6
        other = IncidentState(metadata={"metric_data": {
            "metric_name": "cpu_usage", "value": 100, "service": "payment-service", "labels": {"namespace": "production"},
        }})
        state = await agent.process(other)
        self.assertIsNone(state.alert_event)

    async def test_enabled_adapter_rejects_missing_query_instead_of_demo(self):
        with self.assertRaises(ValueError):
            await self.make_agent(FakePrometheus()).process(IncidentState())


if __name__ == "__main__":
    unittest.main()

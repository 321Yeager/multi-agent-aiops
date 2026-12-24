import unittest
from datetime import datetime, timedelta, timezone

import httpx

from adapters.prometheus.client import PrometheusClient, PrometheusError, PrometheusQueryError
from adapters.prometheus.query import build_query


class PrometheusClientTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.requests = []
        self.responses = []
        self.clients = []

    async def asyncTearDown(self):
        for client in self.clients:
            await client.close()

    def make_client(self, handler, **kwargs):
        transport = httpx.MockTransport(handler)
        client = PrometheusClient("http://prometheus.test", transport=transport, **kwargs)
        self.clients.append(client)
        return client

    @staticmethod
    def success(result_type="vector", result=None):
        return httpx.Response(200, json={"status": "success", "data": {"resultType": result_type, "result": result or []}})

    async def test_vector_is_normalized_with_utc_timestamp(self):
        def handler(request):
            self.requests.append(request)
            return self.success(result=[{"metric": {"__name__": "up", "job": "api"}, "value": [1700000000, "1"]}])

        result = await self.make_client(handler).query("up")
        self.assertEqual(result.result_type, "vector")
        self.assertEqual(result.vector[0].value, 1.0)
        self.assertEqual(result.vector[0].labels["job"], "api")
        self.assertEqual(result.vector[0].timestamp, datetime.fromtimestamp(1700000000, timezone.utc))
        self.assertEqual(self.requests[0].url.params["query"], "up")

    async def test_matrix_skips_non_finite_and_malformed_samples(self):
        payload = self.success("matrix", [{
            "metric": {"service": "api"},
            "values": [[1700000000, "10"], [1700000015, "NaN"], [1700000030, "+Inf"], ["bad", "12"], [1700000045, "11"]],
        }])
        client = self.make_client(lambda request: payload)
        result = await client.query_range(
            "up", datetime.fromtimestamp(1700000000, timezone.utc),
            datetime.fromtimestamp(1700000045, timezone.utc), 15,
        )
        self.assertEqual([sample.value for sample in result.series[0].samples], [10, 12, 11])
        self.assertEqual(result.skipped_samples, 2)
        self.assertIsNone(result.series[0].samples[1].timestamp)
        self.assertEqual(result.series[0].labels, {"service": "api"})

    async def test_range_query_sends_rfc3339_and_step(self):
        def handler(request):
            self.requests.append(request)
            return self.success("matrix", [])

        start = datetime(2026, 1, 1, 8, tzinfo=timezone(timedelta(hours=8)))
        await self.make_client(handler).query_range("up", start, start + timedelta(minutes=5), 15)
        params = self.requests[0].url.params
        self.assertEqual(params["start"], "2026-01-01T00:00:00Z")
        self.assertEqual(params["end"], "2026-01-01T00:05:00Z")
        self.assertEqual(params["step"], "15")

    async def test_scalar_and_string_results(self):
        scalar = await self.make_client(lambda request: self.success("scalar", [1700000000, "3.5"])).query("3.5")
        self.assertEqual(scalar.scalar.value, 3.5)
        text = await self.make_client(lambda request: self.success("string", [1700000000, "ok"])).query('"ok"')
        self.assertEqual(text.vector, ())

    async def test_http_400_is_not_retried(self):
        calls = 0

        def handler(request):
            nonlocal calls
            calls += 1
            return httpx.Response(400, json={"status": "error", "errorType": "bad_data", "error": "invalid query"})

        with self.assertRaises(PrometheusQueryError) as caught:
            await self.make_client(handler, max_retries=2).query("bad{")
        self.assertEqual(caught.exception.status_code, 400)
        self.assertIn("invalid query", str(caught.exception))
        self.assertEqual(calls, 1)

    async def test_transport_failure_retries_then_raises(self):
        calls = 0

        def handler(request):
            nonlocal calls
            calls += 1
            raise httpx.ConnectError("offline", request=request)

        with self.assertRaises(PrometheusError):
            await self.make_client(handler, max_retries=2, retry_backoff_seconds=0).query("up")
        self.assertEqual(calls, 3)

    async def test_timeout_is_retried_and_bounded(self):
        calls = 0

        def handler(request):
            nonlocal calls
            calls += 1
            raise httpx.ReadTimeout("timed out", request=request)

        with self.assertRaises(PrometheusError):
            await self.make_client(handler, max_retries=1, retry_backoff_seconds=0).query("up")
        self.assertEqual(calls, 2)

    async def test_range_query_rejects_non_matrix_response(self):
        with self.assertRaises(PrometheusQueryError):
            await self.make_client(lambda request: self.success("vector", [])).query_range(
                "up", datetime.now(timezone.utc), datetime.now(timezone.utc), 15
            )

    async def test_http_500_retries_and_can_recover(self):
        calls = 0

        def handler(request):
            nonlocal calls
            calls += 1
            return httpx.Response(503, text="unavailable") if calls == 1 else self.success()

        result = await self.make_client(handler, max_retries=1, retry_backoff_seconds=0).query("up")
        self.assertEqual(result.result_type, "vector")
        self.assertEqual(calls, 2)

    async def test_http_429_honors_retry_after(self):
        calls = 0

        def handler(request):
            nonlocal calls
            calls += 1
            if calls == 1:
                return httpx.Response(429, headers={"Retry-After": "0"}, text="busy")
            return self.success()

        await self.make_client(handler, max_retries=1, retry_backoff_seconds=0).query("up")
        self.assertEqual(calls, 2)

    async def test_invalid_json_and_unsuccessful_status_are_rejected(self):
        with self.assertRaises(PrometheusQueryError):
            await self.make_client(lambda request: httpx.Response(200, text="not-json")).query("up")
        with self.assertRaises(PrometheusQueryError):
            await self.make_client(lambda request: httpx.Response(200, json={"status": "error", "error": "denied"})).query("up")

    async def test_naive_time_and_reversed_range_are_rejected_before_http(self):
        client = self.make_client(lambda request: self.success("matrix", []))
        now = datetime.now(timezone.utc)
        with self.assertRaises(ValueError):
            await client.query("up", datetime.now())
        with self.assertRaises(ValueError):
            await client.query_range("up", now, now - timedelta(seconds=1), 15)
        with self.assertRaises(ValueError):
            await client.query_range("up", now, now, 0)

    async def test_constructor_rejects_unsafe_configuration(self):
        with self.assertRaises(ValueError):
            PrometheusClient("file:///etc/passwd")
        with self.assertRaises(ValueError):
            PrometheusClient("http://test", timeout_seconds=0)
        with self.assertRaises(ValueError):
            PrometheusClient("http://test", max_retries=6)


class PromQLBuilderTests(unittest.TestCase):
    def test_builds_service_and_namespace_selector(self):
        template = SettingsDefaults.template()
        self.assertEqual(
            build_query("cpu_usage", "order-service", "production", template),
            '{metric_name="cpu_usage",service="order-service",namespace="production"}',
        )

    def test_omits_absent_labels_and_escapes_quotes(self):
        template = SettingsDefaults.template()
        self.assertEqual(build_query("up", None, None, template), '{metric_name="up"}')
        self.assertEqual(
            build_query("up", 'api" ,job="secret', None, template),
            '{metric_name="up",service="api\\" ,job=\\"secret"}',
        )

    def test_rejects_metric_injection_and_unknown_placeholders(self):
        with self.assertRaises(ValueError):
            build_query('up} or up{job="x', None, None, SettingsDefaults.template())
        with self.assertRaises(ValueError):
            build_query("up", None, None, "{metric_name}{unknown}")
        with self.assertRaises(ValueError):
            build_query("up", None, None, 'up{job="x"}')


class SettingsDefaults:
    @staticmethod
    def template():
        from config.settings import Settings
        return Settings(_env_file=None).prometheus_query_template


if __name__ == "__main__":
    unittest.main()

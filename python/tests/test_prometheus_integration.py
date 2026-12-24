"""Protocol-level integration tests against a local Prometheus HTTP test server."""

import json
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

from fastapi.testclient import TestClient

from api import main as api_main
from config.settings import Settings


class PrometheusTestHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_GET(self):
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)
        self.server.requests.append((parsed.path, params))
        if parsed.path != "/api/v1/query_range":
            self.send_response(404)
            self.end_headers()
            return
        if params.get("query") == ["invalid"]:
            self.send_json(400, {"status": "error", "errorType": "bad_data", "error": "invalid PromQL"})
            return
        end = datetime.fromisoformat(params["end"][0].replace("Z", "+00:00"))
        start = datetime.fromisoformat(params["start"][0].replace("Z", "+00:00"))
        step = float(params["step"][0])
        count = int((end - start).total_seconds() / step)
        values = [10, 11, 10, 12, 9] * ((count // 5) + 1)
        values = values[:count] + [100]
        samples = []
        for index, value in enumerate(values):
            timestamp = (start + timedelta(seconds=step * index)).timestamp()
            samples.append([timestamp, str(value)])
        self.send_json(200, {
            "status": "success",
            "data": {
                "resultType": "matrix",
                "result": [{
                    "metric": {"__name__": "cpu_usage", "service": "order-service", "namespace": "production", "pod": "order-1"},
                    "values": samples,
                }],
            },
        })

    def send_json(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class PrometheusIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), PrometheusTestHandler)
        cls.server.requests = []
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base_url = f"http://127.0.0.1:{cls.server.server_port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=2)

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.settings = Settings(
            _env_file=None,
            database_url=f"sqlite:///{(Path(self.temp_dir.name) / 'prometheus.db').as_posix()}",
            worker_enabled=False,
            outbox_enabled=False,
            prometheus_enabled=True,
            prometheus_url=self.base_url,
            prometheus_max_retries=0,
        )
        self.patches = patch.multiple(
            api_main.settings,
            database_url=self.settings.database_url,
            worker_enabled=False,
            outbox_enabled=False,
            prometheus_enabled=True,
            prometheus_url=self.base_url,
            prometheus_max_retries=0,
        )
        self.patches.start()

    def tearDown(self):
        self.patches.stop()
        self.temp_dir.cleanup()

    def test_standardized_range_query_and_incident_workflow(self):
        end = datetime(2026, 1, 1, tzinfo=timezone.utc)
        with TestClient(api_main.app) as client:
            response = client.post("/api/v1/prometheus/query_range", json={
                "query": '{metric_name="cpu_usage"}',
                "start": (end - timedelta(minutes=10)).isoformat(),
                "end": end.isoformat(),
                "step": 15,
            })
            self.assertEqual(response.status_code, 200, response.text)
            data = response.json()
            self.assertEqual(data["result_type"], "matrix")
            self.assertGreater(len(data["series"][0]["samples"]), 20)
            self.assertEqual(data["series"][0]["labels"]["service"], "order-service")

            incident = client.post("/api/v1/incidents/from-prometheus", json={
                "metric_name": "cpu_usage", "service": "order-service", "namespace": "production",
            })
            self.assertEqual(incident.status_code, 200, incident.text)
            result = incident.json()
            self.assertIsNotNone(result["alert"])
            self.assertEqual(result["alert"]["service"], "order-service")
            self.assertEqual(result["alert"]["value"], 100)
            self.assertEqual([node["status"] for node in result["workflow"]], ["completed"] * 4)
            timeline = client.get(f"/api/v1/incidents/{result['incident_id']}/timeline")
            self.assertEqual(timeline.status_code, 200)
            self.assertEqual(timeline.json()["total"], 5)

        path, params = self.server.requests[-1]
        self.assertEqual(path, "/api/v1/query_range")
        self.assertEqual(params["query"][0], '{metric_name="cpu_usage",service="order-service",namespace="production"}')

    def test_upstream_query_error_returns_502(self):
        with TestClient(api_main.app) as client:
            response = client.post("/api/v1/prometheus/query_range", json={
                "query": "invalid",
                "start": "2026-01-01T00:00:00Z",
                "end": "2026-01-01T00:10:00Z",
                "step": 15,
            })
            self.assertEqual(response.status_code, 502)
            self.assertIn("invalid PromQL", response.json()["detail"])

    def test_disabled_adapter_returns_503(self):
        with patch.multiple(api_main.settings, prometheus_enabled=False):
            with TestClient(api_main.app) as client:
                response = client.post("/api/v1/prometheus/query_range", json={
                    "query": "up", "start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:10:00Z",
                })
                self.assertEqual(response.status_code, 503)


if __name__ == "__main__":
    unittest.main()

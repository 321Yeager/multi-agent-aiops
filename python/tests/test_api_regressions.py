"""P0-06 API 核心路径、输入校验与本地文档资源回归测试。"""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from api import main as api_main
from config.settings import Settings


class ApiRegressionTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.config = Settings(
            _env_file=None,
            database_url=f"sqlite:///{(Path(self.temp_dir.name) / 'api-regression.db').as_posix()}",
            worker_enabled=False,
            outbox_enabled=False,
        )
        self.settings_patch = patch.object(api_main, "settings", self.config)
        self.settings_patch.start()
        self.client = TestClient(api_main.app)
        self.client.__enter__()

    def tearDown(self):
        self.client.__exit__(None, None, None)
        self.settings_patch.stop()
        self.temp_dir.cleanup()

    def test_root_health_and_localized_docs(self):
        root = self.client.get("/")
        self.assertEqual(root.status_code, 200)
        self.assertEqual(root.json()["agents"], ["monitor", "rca", "heal", "change"])

        health = self.client.get("/health")
        self.assertEqual(health.status_code, 200)
        self.assertEqual(health.json()["database"], "up")

        docs = self.client.get("/docs")
        self.assertEqual(docs.status_code, 200)
        self.assertIn("/static/swagger-ui/swagger-ui-bundle.js", docs.text)
        self.assertIn("/static/swagger-ui/swagger-ui-zh.js", docs.text)
        self.assertEqual(self.client.get("/static/swagger-ui/swagger-ui-zh.js").status_code, 200)

    def test_anomaly_endpoint_handles_normal_and_anomalous_values(self):
        values = [10, 11, 10, 12, 9] * 6
        normal = self.client.post(
            "/api/v1/anomaly/detect",
            json={"values": values, "current_value": 10.5},
        )
        anomalous = self.client.post(
            "/api/v1/anomaly/detect",
            json={"values": values, "current_value": 100.0},
        )

        self.assertEqual(normal.status_code, 200)
        self.assertFalse(normal.json()["is_anomaly"])
        self.assertEqual(anomalous.status_code, 200)
        self.assertTrue(anomalous.json()["is_anomaly"])
        self.assertGreaterEqual(len(anomalous.json()["algorithm_results"]), 2)

    def test_invalid_requests_return_validation_errors(self):
        self.assertEqual(self.client.get("/api/v1/incidents?limit=0").status_code, 422)
        self.assertEqual(
            self.client.post(
                "/api/v1/workflow-tasks", json={"max_attempts": 0}
            ).status_code,
            422,
        )
        self.assertEqual(
            self.client.post(
                "/api/v1/anomaly/detect", json={"values": [1, 2, 3]}
            ).status_code,
            422,
        )

    def test_topology_and_incident_scoped_agent_status(self):
        topology = self.client.get("/api/v1/topology")
        self.assertEqual(topology.status_code, 200)
        self.assertIn("nodes", topology.json())
        self.assertGreater(topology.json()["total_nodes"], 0)

        dependencies = self.client.get("/api/v1/topology/order-service/dependencies")
        self.assertEqual(dependencies.status_code, 200)
        self.assertEqual(dependencies.json()["service"], "order-service")
        self.assertTrue(dependencies.json()["direct_dependencies"])

        status = self.client.get("/api/v1/agents/status?incident_id=missing")
        self.assertEqual(status.status_code, 200)
        self.assertEqual(status.json()["incident_id"], "missing")
        self.assertEqual(status.json()["workflow_nodes"], [])

    def test_outbox_status_is_available_when_dispatcher_is_disabled(self):
        response = self.client.get("/api/v1/outbox/status")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["total"], 0)
        self.assertEqual(response.json()["failed"], 0)


if __name__ == "__main__":
    unittest.main()

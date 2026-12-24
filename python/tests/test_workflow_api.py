"""异步任务 API 与 Worker 生命周期集成测试。"""

import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from api import main as api_main
from config.settings import Settings


class WorkflowApiTests(unittest.TestCase):
    def test_async_task_is_executed_by_lifespan_worker(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            config = Settings(
                _env_file=None,
                database_url=f"sqlite:///{(Path(temp_dir) / 'api.db').as_posix()}",
                worker_enabled=True,
                worker_poll_interval=0.02,
            )
            with patch.object(api_main, "settings", config):
                with TestClient(api_main.app) as client:
                    response = client.post(
                        "/api/v1/workflow-tasks",
                        json={"target_service": "async-demo", "max_attempts": 2},
                    )
                    self.assertEqual(response.status_code, 202)
                    task_id = response.json()["task_id"]
                    self.assertEqual(response.json()["status"], "pending")

                    deadline = time.monotonic() + 5
                    task = None
                    while time.monotonic() < deadline:
                        task = client.get(f"/api/v1/workflow-tasks/{task_id}").json()
                        if task["status"] in {"completed", "failed"}:
                            break
                        time.sleep(0.02)
                    self.assertEqual(task["status"], "completed")
                    self.assertEqual(task["result"]["status"], "resolved")
                    self.assertEqual(client.get(
                        f"/api/v1/incidents/{task_id}/timeline"
                    ).json()["total"], 5)
                    self.assertEqual(client.get(
                        "/api/v1/workflow-tasks/not-found"
                    ).status_code, 404)

    def test_worker_can_be_disabled_without_breaking_sync_api(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            config = Settings(
                _env_file=None,
                database_url=f"sqlite:///{(Path(temp_dir) / 'api.db').as_posix()}",
                worker_enabled=False,
            )
            with patch.object(api_main, "settings", config):
                with TestClient(api_main.app) as client:
                    self.assertEqual(client.post("/api/v1/incidents/trigger").status_code, 200)
                    created = client.post("/api/v1/workflow-tasks")
                    self.assertEqual(created.status_code, 202)
                    self.assertEqual(created.json()["status"], "pending")


if __name__ == "__main__":
    unittest.main()

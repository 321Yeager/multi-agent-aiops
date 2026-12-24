"""Outbox 发布器与 API 生命周期的集成及重启恢复测试。"""

import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from api import main as api_main
from config.settings import Settings


class OutboxApiTests(unittest.TestCase):
    def _config(self, temp_dir, enabled=True):
        return Settings(
            _env_file=None,
            database_url=f"sqlite:///{(Path(temp_dir) / 'outbox-api.db').as_posix()}",
            worker_enabled=True,
            worker_poll_interval=0.02,
            outbox_enabled=enabled,
            outbox_poll_interval=0.02,
        )

    @staticmethod
    def _wait_summary(client, key, value, timeout=5):
        deadline = time.monotonic() + timeout
        summary = None
        while time.monotonic() < deadline:
            summary = client.get("/api/v1/outbox/status").json()
            if summary[key] >= value:
                return summary
            time.sleep(0.02)
        raise AssertionError(f"等待 Outbox 状态超时：{summary}")

    def test_sync_and_async_paths_publish_their_outbox_events(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.object(api_main, "settings", self._config(temp_dir)):
                with TestClient(api_main.app) as client:
                    self.assertEqual(client.post("/api/v1/incidents/trigger").status_code, 200)
                    self._wait_summary(client, "published", 5)
                    created = client.post("/api/v1/workflow-tasks")
                    self.assertEqual(created.status_code, 202)
                    task_id = created.json()["task_id"]
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline:
                        task = client.get(f"/api/v1/workflow-tasks/{task_id}").json()
                        if task["status"] == "completed":
                            break
                        time.sleep(0.02)
                    self.assertEqual(task["status"], "completed")
                    summary = self._wait_summary(client, "published", 10)
                    self.assertEqual(summary["pending"], 0)
                    self.assertEqual(summary["failed"], 0)

    def test_pending_events_survive_restart_and_are_drained(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.object(api_main, "settings", self._config(temp_dir, enabled=False)):
                with TestClient(api_main.app) as client:
                    self.assertEqual(client.post("/api/v1/incidents/trigger").status_code, 200)
                    self.assertEqual(client.get("/api/v1/outbox/status").json()["pending"], 5)
            # 重新进入 lifespan，模拟服务重启后由发布器继续处理积压事件。
            with patch.object(api_main, "settings", self._config(temp_dir, enabled=True)):
                with TestClient(api_main.app) as client:
                    summary = self._wait_summary(client, "published", 5)
                    self.assertEqual(summary["pending"], 0)
                    self.assertEqual(summary["total"], 5)


if __name__ == "__main__":
    unittest.main()

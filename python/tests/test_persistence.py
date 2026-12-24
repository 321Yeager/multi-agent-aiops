"""P0-02 Incident 持久化与跨重启回归测试。"""

import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from api import main as api_main
from config.settings import Settings
from core.database import (
    create_database_engine,
    create_session_factory,
    dispose_database,
    init_database,
    normalize_database_url,
)
from core.event_bus import InMemoryEventBus
from core.orchestrator import Orchestrator
from repositories.incident_repository import (
    IncidentConflictError,
    IncidentNotFoundError,
    IncidentRepository,
)


class DatabaseConfigurationTests(unittest.TestCase):
    def test_postgresql_url_uses_psycopg_3(self):
        normalized = normalize_database_url("postgresql://user:pass@localhost:5432/aiops")
        self.assertTrue(normalized.startswith("postgresql+psycopg://"))

    def test_relative_sqlite_path_is_independent_of_working_directory(self):
        normalized = normalize_database_url("sqlite:///./data/test.db")
        self.assertIn("/multi-agent-aiops-main/python/data/test.db", normalized.replace("\\", "/"))

    def test_unsupported_database_is_rejected(self):
        with self.assertRaises(ValueError):
            normalize_database_url("mysql://localhost/aiops")


class IncidentPersistenceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "aiops.db"
        self.db_url = f"sqlite:///{self.db_path.as_posix()}"
        self.engine = create_database_engine(self.db_url)
        init_database(self.engine)
        self.repository = IncidentRepository(create_session_factory(self.engine))
        self.event_bus = InMemoryEventBus()
        await self.event_bus.start()
        self.orchestrator = Orchestrator(self.event_bus, config=Settings(_env_file=None))
        self.state = await self.orchestrator.run()
        self.workflow = self.orchestrator.get_workflow_status()
        self.result = {
            "incident_id": self.state.incident_id,
            "status": self.state.status,
            "created_at": self.state.created_at.isoformat(),
            "updated_at": self.state.updated_at.isoformat(),
        }
        self.repository.save(
            self.state, self.result, self.workflow, self.event_bus.get_event_log()
        )

    async def asyncTearDown(self):
        await self.event_bus.stop()
        dispose_database(self.engine)
        self.temp_dir.cleanup()

    def test_full_state_can_be_reconstructed(self):
        restored = self.repository.get_state(self.state.incident_id)
        self.assertEqual(restored.model_dump(mode="json"), self.state.model_dump(mode="json"))
        self.assertEqual(restored.status, "resolved")
        self.assertEqual(restored.change_event.approval_status, "approved")

    def test_alert_and_timeline_are_persisted(self):
        timeline = self.repository.list_timeline(self.state.incident_id)
        event_types = {item["event_type"] for item in timeline}
        self.assertIn("alert.fired", event_types)
        self.assertIn("rca.completed", event_types)
        self.assertIn("heal.proposed", event_types)
        self.assertIn("workflow.completed", event_types)
        self.assertEqual(timeline[-1]["source_agent"], "orchestrator")
        self.assertTrue(
            all(item["correlation_id"] == self.state.incident_id for item in timeline)
        )

    def test_history_survives_database_reopen(self):
        incident_id = self.state.incident_id
        dispose_database(self.engine)
        self.engine = create_database_engine(self.db_url)
        reopened = IncidentRepository(create_session_factory(self.engine))
        self.assertEqual(reopened.count(), 1)
        self.assertEqual(reopened.get_result(incident_id)["status"], "resolved")
        self.assertEqual(reopened.get_state(incident_id).incident_id, incident_id)

    def test_missing_incident_raises_lookup_error(self):
        with self.assertRaises(IncidentNotFoundError):
            self.repository.get_result("not-found")
        with self.assertRaises(IncidentNotFoundError):
            self.repository.list_timeline("not-found")

    def test_duplicate_incident_is_rejected(self):
        with self.assertRaises(IncidentConflictError):
            self.repository.save(
                self.state, self.result, self.workflow, self.event_bus.get_event_log()
            )
        self.assertEqual(self.repository.count(), 1)

    def test_pagination_and_validation(self):
        self.assertEqual(len(self.repository.list_results(limit=10)), 1)
        self.assertEqual(self.repository.list_results(limit=10, offset=1), [])
        with self.assertRaises(ValueError):
            self.repository.list_results(limit=0)


class IncidentApiPersistenceTests(unittest.TestCase):
    def test_api_keeps_history_after_lifespan_restart(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            db_url = f"sqlite:///{(Path(temp_dir) / 'api.db').as_posix()}"
            config = Settings(_env_file=None, database_url=db_url)

            with patch.object(api_main, "settings", config):
                with TestClient(api_main.app) as client:
                    health = client.get("/health")
                    self.assertEqual(health.status_code, 200)
                    self.assertEqual(health.json()["database"], "up")
                    created = client.post("/api/v1/incidents/trigger")
                    self.assertEqual(created.status_code, 200)
                    incident_id = created.json()["incident_id"]
                    self.assertEqual(created.json()["status"], "resolved")

                # 关闭并重新进入 lifespan，模拟服务重启。
                with TestClient(api_main.app) as client:
                    history = client.get("/api/v1/incidents")
                    self.assertEqual(history.status_code, 200)
                    self.assertEqual(history.json()["total"], 1)
                    self.assertEqual(history.json()["incidents"][0]["incident_id"], incident_id)
                    detail = client.get(f"/api/v1/incidents/{incident_id}")
                    self.assertEqual(detail.status_code, 200)
                    self.assertEqual(detail.json()["status"], "resolved")
                    timeline = client.get(f"/api/v1/incidents/{incident_id}/timeline")
                    self.assertEqual(timeline.status_code, 200)
                    self.assertGreater(timeline.json()["total"], 0)
                    self.assertEqual(
                        client.get("/api/v1/incidents/not-found").status_code, 404
                    )

    def test_concurrent_triggers_keep_results_and_events_separate(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            db_url = f"sqlite:///{(Path(temp_dir) / 'concurrent.db').as_posix()}"
            config = Settings(_env_file=None, database_url=db_url)
            with patch.object(api_main, "settings", config):
                with TestClient(api_main.app) as client:
                    # 使用独立线程并发发送请求，避免把同步客户端误当成异步并发。
                    with ThreadPoolExecutor(max_workers=2) as pool:
                        responses = list(pool.map(
                            lambda _: client.post("/api/v1/incidents/trigger"), range(2)
                        ))

                    self.assertTrue(all(item.status_code == 200 for item in responses))
                    incident_ids = {item.json()["incident_id"] for item in responses}
                    self.assertEqual(len(incident_ids), 2)
                    for item in responses:
                        result = item.json()
                        self.assertEqual(result["status"], "resolved")
                        self.assertTrue(all(
                            node["status"] == "completed" for node in result["workflow"]
                        ))
                        timeline = client.get(
                            f"/api/v1/incidents/{result['incident_id']}/timeline"
                        ).json()
                        self.assertEqual(timeline["total"], 5)
                        self.assertTrue(all(
                            event["correlation_id"] == result["incident_id"]
                            for event in timeline["events"]
                        ))
                    self.assertEqual(client.get("/api/v1/incidents").json()["total"], 2)


if __name__ == "__main__":
    unittest.main()

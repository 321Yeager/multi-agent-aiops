"""P0-04 任务租约与崩溃重领回归测试。"""

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from sqlalchemy import update

from core.database import create_database_engine, create_session_factory, init_database
from models.db_models import WorkflowTaskRecord
from models.events import IncidentState
from repositories.workflow_repository import LeaseLostError, WorkflowRepository


class WorkflowRepositoryTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.engine = create_database_engine(
            f"sqlite:///{(Path(self.temp_dir.name) / 'worker.db').as_posix()}"
        )
        init_database(self.engine)
        self.session_factory = create_session_factory(self.engine)
        self.repository = WorkflowRepository(self.session_factory, lease_seconds=30)

    def tearDown(self):
        self.engine.dispose()
        self.temp_dir.cleanup()

    def _expire_lease(self, task_id):
        with self.session_factory() as session:
            session.execute(
                update(WorkflowTaskRecord)
                .where(WorkflowTaskRecord.task_id == task_id)
                .values(lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
            )
            session.commit()

    def test_enqueue_is_idempotent_per_incident(self):
        state = IncidentState(incident_id="task-a")
        self.assertEqual(self.repository.enqueue(state)["status"], "pending")
        with self.assertRaises(ValueError):
            self.repository.enqueue(state)
        with self.assertRaises(ValueError):
            self.repository.enqueue(IncidentState(incident_id="task-b"), max_attempts=0)

    def test_only_one_owner_can_claim_a_task(self):
        self.repository.enqueue(IncidentState(incident_id="task-a"))
        first = self.repository.claim("worker-a")
        self.assertIsNotNone(first)
        self.assertEqual(first["attempts"], 1)
        self.assertIsNone(self.repository.claim("worker-b"))
        self.assertFalse(self.repository.heartbeat("task-a", "worker-b", first["attempts"]))

    def test_expired_lease_is_reclaimed_with_new_fencing_token(self):
        self.repository.enqueue(IncidentState(incident_id="task-a"))
        first = self.repository.claim("worker-a")
        self.assertTrue(self.repository.heartbeat("task-a", "worker-a", 1))
        self._expire_lease("task-a")
        self.assertFalse(self.repository.heartbeat("task-a", "worker-a", 1))
        second = self.repository.claim("worker-b")
        self.assertEqual(second["attempts"], 2)
        self.assertEqual(second["lease_owner"], "worker-b")
        with self.assertRaises(LeaseLostError):
            self.repository.save_checkpoint(
                "task-a", "worker-a", 1, IncidentState(incident_id="task-a"), []
            )
        self.assertFalse(self.repository.heartbeat("task-a", "worker-a", 1))

    def test_failure_retries_then_exhausts_attempts(self):
        self.repository.enqueue(IncidentState(incident_id="task-a"), max_attempts=2)
        first = self.repository.claim("worker-a")
        self.assertEqual(self.repository.fail("task-a", "worker-a", 1, "boom")["status"], "pending")
        second = self.repository.claim("worker-b")
        self.assertEqual(self.repository.fail("task-a", "worker-b", 2, "boom")["status"], "failed")
        self.assertIsNone(self.repository.claim("worker-c"))
        self.assertEqual(self.repository.get("task-a")["last_error"], "boom")
        self.assertGreater(first["attempts"], 0)

    def test_unknown_task_returns_none(self):
        self.assertIsNone(self.repository.get("missing"))
        self.assertIsNone(self.repository.claim("worker-a"))


if __name__ == "__main__":
    unittest.main()

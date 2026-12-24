"""P0-05 Transactional Outbox 一致性与发布恢复测试。"""

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from sqlalchemy import update

from config.settings import Settings
from core.database import create_database_engine, create_session_factory, init_database
from core.event_bus import InMemoryEventBus
from core.orchestrator import Orchestrator
from core.outbox import OutboxDispatcher
from models.db_models import OutboxEventRecord
from models.events import IncidentState
from repositories.incident_repository import IncidentNotFoundError, IncidentRepository
from repositories.outbox_repository import OutboxRepository
from repositories.workflow_repository import WorkflowRepository


class FlakyEventBus(InMemoryEventBus):
    def __init__(self, failures=1):
        super().__init__()
        self.failures = failures
        self.attempts = 0

    async def publish(self, topic, event):
        self.attempts += 1
        if self.attempts <= self.failures:
            raise RuntimeError("simulated broker outage")
        await super().publish(topic, event)


class OutboxTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.engine = create_database_engine(
            f"sqlite:///{(Path(self.temp_dir.name) / 'outbox.db').as_posix()}"
        )
        init_database(self.engine)
        self.session_factory = create_session_factory(self.engine)
        self.outbox = OutboxRepository(self.session_factory, max_attempts=2)
        self.incidents = IncidentRepository(self.session_factory)
        self.bus = InMemoryEventBus()
        await self.bus.start()
        self.config = Settings(_env_file=None, outbox_poll_interval=0.02)

    async def asyncTearDown(self):
        await self.bus.stop()
        self.engine.dispose()
        self.temp_dir.cleanup()

    async def _completed_state(self, incident_id="outbox-a"):
        state = await Orchestrator(self.bus, config=self.config).run(
            IncidentState(incident_id=incident_id)
        )
        workflow = [{"name": "monitor", "status": "completed", "retry_count": 0}]
        return state, workflow

    async def test_business_state_and_outbox_rollback_together(self):
        state, workflow = await self._completed_state()
        # Agent 不再直接发布，提交前总线中不能出现该故障的事件。
        self.assertEqual(self.bus.get_event_log(), [])
        events = self.bus.get_event_log()
        with self.session_factory() as session:
            self.incidents.save(
                state, {"incident_id": state.incident_id, "status": state.status},
                workflow, events, session=session,
            )
            self.assertEqual(len(session.query(OutboxEventRecord).all()), 5)
            session.rollback()
        self.assertEqual(self.outbox.summary()["total"], 0)
        with self.assertRaises(IncidentNotFoundError):
            self.incidents.get_result(state.incident_id)

    async def test_task_completion_rolls_back_when_outbox_staging_fails(self):
        state, workflow = await self._completed_state("task-rollback")
        tasks = WorkflowRepository(self.session_factory)
        tasks.enqueue(state)
        claimed = tasks.claim("worker-a")
        with patch.object(self.incidents._outbox, "stage", side_effect=RuntimeError("outbox down")):
            with self.assertRaises(RuntimeError):
                tasks.complete(
                    state.incident_id, "worker-a", 1, state,
                    {"incident_id": state.incident_id, "status": state.status},
                    workflow, self.bus.get_event_log(), self.incidents,
                )
        self.assertEqual(tasks.get(state.incident_id)["status"], "running")
        self.assertEqual(self.outbox.summary()["total"], 0)
        with self.assertRaises(IncidentNotFoundError):
            self.incidents.get_result(state.incident_id)
        self.assertIsNotNone(claimed)

    async def test_dispatcher_publishes_all_topics_once(self):
        state, workflow = await self._completed_state()
        self.incidents.save(
            state, {"incident_id": state.incident_id, "status": state.status},
            workflow, self.bus.get_event_log(),
        )
        self.assertEqual(self.outbox.summary()["pending"], 5)
        dispatcher = OutboxDispatcher(self.outbox, self.bus, self.config)
        published = []
        for _ in range(5):
            published.append(await dispatcher.dispatch_once())
        self.assertEqual(len(set(published)), 5)
        self.assertIsNone(await dispatcher.dispatch_once())
        self.assertEqual(self.outbox.summary()["published"], 5)
        topics = {item["topic"] for item in self.bus.get_event_log()}
        self.assertEqual(topics, {"aiops.alerts", "aiops.events", "aiops.commands", "aiops.audit"})
        self.assertEqual(len({item["event"]["event_id"] for item in self.bus.get_event_log()}), 5)

    async def test_publish_failure_retries_and_eventually_succeeds(self):
        state, workflow = await self._completed_state()
        self.incidents.save(
            state, {"incident_id": state.incident_id, "status": state.status},
            workflow, self.bus.get_event_log(),
        )
        flaky = FlakyEventBus(failures=1)
        dispatcher = OutboxDispatcher(self.outbox, flaky, self.config)
        event_id = await dispatcher.dispatch_once()
        self.assertEqual(self.outbox.get_execution(event_id)["status"], "pending")
        self.assertEqual(self.outbox.get_execution(event_id)["attempts"], 1)
        with self.session_factory() as session:
            session.execute(
                update(OutboxEventRecord).values(available_at=datetime.now(timezone.utc))
            )
            session.commit()
        await dispatcher.dispatch_once()
        self.assertEqual(self.outbox.get_execution(event_id)["status"], "published")
        self.assertEqual(self.outbox.get_execution(event_id)["attempts"], 2)

    async def test_publisher_crash_reclaims_lease_and_rejects_stale_writer(self):
        state, workflow = await self._completed_state()
        self.incidents.save(
            state, {"incident_id": state.incident_id, "status": state.status},
            workflow, self.bus.get_event_log(),
        )
        first = self.outbox.claim("publisher-a")
        execution = self.outbox.get_execution(first["event_id"])
        with self.session_factory() as session:
            session.execute(
                update(OutboxEventRecord)
                .where(OutboxEventRecord.event_id == first["event_id"])
                .values(lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
            )
            session.commit()
        second = self.outbox.claim("publisher-b")
        self.assertEqual(second["event_id"], first["event_id"])
        self.assertEqual(second["attempts"], 2)
        self.assertFalse(self.outbox.mark_published(
            first["event_id"], "publisher-a", execution["run_token"]
        ))
        self.assertTrue(self.outbox.mark_published(
            first["event_id"], "publisher-b", self.outbox.get_execution(first["event_id"])["run_token"]
        ))

    async def test_staging_the_same_event_twice_is_idempotent(self):
        event = {
            "event_id": "duplicate-event",
            "event_type": "alert.fired",
            "source_agent": "monitor",
            "correlation_id": "duplicate-incident",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        state = IncidentState(incident_id="duplicate-incident")
        self.incidents.save(
            state,
            {"incident_id": state.incident_id, "status": state.status},
            [],
            [],
        )
        with self.session_factory() as session:
            self.outbox.stage(session, [event], lambda event_type: "aiops.alerts")
            self.outbox.stage(session, [event], lambda event_type: "aiops.alerts")
            session.commit()

        # Incident 保存时会生成一条 workflow.completed；重复事件只能再新增一条。
        self.assertEqual(self.outbox.summary()["total"], 2)
        self.assertEqual(self.outbox.summary()["pending"], 2)
        self.assertIsNotNone(self.outbox.get_execution("duplicate-event"))

    async def test_exhausted_publish_attempts_are_visible_as_failed(self):
        state, workflow = await self._completed_state()
        self.incidents.save(
            state, {"incident_id": state.incident_id, "status": state.status},
            workflow, self.bus.get_event_log(),
        )
        failing_bus = FlakyEventBus(failures=100)
        dispatcher = OutboxDispatcher(self.outbox, failing_bus, self.config)
        event_id = await dispatcher.dispatch_once()
        with self.session_factory() as session:
            session.execute(
                update(OutboxEventRecord)
                .where(OutboxEventRecord.event_id == event_id)
                .values(available_at=datetime.now(timezone.utc))
            )
            session.commit()
        await dispatcher.dispatch_once()
        self.assertEqual(self.outbox.get_execution(event_id)["status"], "failed")
        self.assertEqual(self.outbox.summary()["failed"], 1)


if __name__ == "__main__":
    unittest.main()

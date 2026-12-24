"""P0-04 Worker 心跳、崩溃重领与检查点恢复测试。"""

import asyncio
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from sqlalchemy import update

from agents.base_agent import BaseAgent
from config.settings import Settings
from core.database import create_database_engine, create_session_factory, init_database
from core.event_bus import InMemoryEventBus
from core.orchestrator import Orchestrator, WorkflowNode
from models.db_models import WorkflowTaskRecord
from models.events import AgentType, IncidentState
from repositories.incident_repository import IncidentRepository
from repositories.workflow_repository import WorkflowRepository
from workers.workflow_worker import WorkflowWorker


class CountingAgent(BaseAgent):
    def __init__(self, event_bus, name, counts, started=None, release=None):
        super().__init__(AgentType.MONITOR, event_bus, name)
        self.counts = counts
        self.started = started
        self.release = release

    async def process(self, state):
        self.counts[self.name] = self.counts.get(self.name, 0) + 1
        if self.started:
            self.started.set()
        if self.release:
            await self.release.wait()
        state.status = "resolved"
        return state


class FailingOrchestrator(Orchestrator):
    async def run(self, *args, **kwargs):
        raise RuntimeError("simulated worker failure")


class WorkflowWorkerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.engine = create_database_engine(
            f"sqlite:///{(Path(self.temp_dir.name) / 'worker.db').as_posix()}"
        )
        init_database(self.engine)
        self.session_factory = create_session_factory(self.engine)
        self.repository = WorkflowRepository(self.session_factory, lease_seconds=3)
        self.incidents = IncidentRepository(self.session_factory)
        self.bus = InMemoryEventBus()
        await self.bus.start()
        self.config = Settings(_env_file=None, worker_poll_interval=0.02)

    async def asyncTearDown(self):
        await self.bus.stop()
        self.engine.dispose()
        self.temp_dir.cleanup()

    def _worker(self, factory=None, owner="worker-a"):
        worker = WorkflowWorker(
            self.repository, self.incidents, self.bus, self.config, owner=owner
        )
        if factory:
            worker._orchestrator = factory
        return worker

    async def _expire(self, task_id):
        with self.session_factory() as session:
            session.execute(
                update(WorkflowTaskRecord)
                .where(WorkflowTaskRecord.task_id == task_id)
                .values(lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
            )
            session.commit()

    async def test_worker_completes_and_persists_incident(self):
        self.repository.enqueue(IncidentState(incident_id="normal"), max_attempts=2)
        task_id = await self._worker().run_once()
        self.assertEqual(task_id, "normal")
        task = self.repository.get(task_id)
        self.assertEqual(task["status"], "completed")
        self.assertEqual(task["attempts"], 1)
        self.assertEqual(self.incidents.get_result(task_id)["status"], "resolved")
        self.assertEqual(len(self.incidents.list_timeline(task_id)), 5)
        self.assertTrue(all(
            item["status"] == "completed"
            for item in task["result"]["workflow"]
        ))

    async def test_cancelled_worker_is_reclaimed_after_lease_expiry(self):
        started = asyncio.Event()
        release = asyncio.Event()

        def factory():
            orchestrator = Orchestrator(self.bus, config=self.config)
            orchestrator._nodes = [WorkflowNode(
                "slow", CountingAgent(self.bus, "slow", {}, started, release), max_retries=0
            )]
            return orchestrator

        self.repository.enqueue(IncidentState(incident_id="crash"), max_attempts=2)
        running = asyncio.create_task(self._worker(factory).run_once())
        await asyncio.wait_for(started.wait(), timeout=1)
        running.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await running
        self.assertEqual(self.repository.get("crash")["status"], "running")

        await self._expire("crash")
        release.set()
        await self._worker(owner="worker-b").run_once()
        task = self.repository.get("crash")
        self.assertEqual(task["status"], "completed")
        self.assertEqual(task["attempts"], 2)
        self.assertEqual(self.incidents.get_result("crash")["status"], "resolved")

    async def test_checkpoint_resume_skips_completed_nodes(self):
        counts = {}
        started = asyncio.Event()
        release = asyncio.Event()

        def factory():
            orchestrator = Orchestrator(self.bus, config=self.config)
            orchestrator._nodes = [
                WorkflowNode("first", CountingAgent(self.bus, "first", counts), max_retries=0),
                WorkflowNode("second", CountingAgent(
                    self.bus, "second", counts, started, release
                ), max_retries=0),
            ]
            return orchestrator

        self.repository.enqueue(IncidentState(incident_id="resume"), max_attempts=2)
        running = asyncio.create_task(self._worker(factory).run_once())
        await asyncio.wait_for(started.wait(), timeout=1)
        running.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await running
        self.assertEqual(self.repository.get_execution("resume")["workflow"][0]["status"], "completed")

        await self._expire("resume")
        release.set()
        await self._worker(factory, owner="worker-b").run_once()
        self.assertEqual(counts, {"first": 1, "second": 2})
        self.assertEqual(self.repository.get("resume")["status"], "completed")
        # 自定义 Agent 不发布领域事件，但恢复后仍可保存检查点中的告警状态。
        restored = self.incidents.get_state("resume")
        self.assertEqual(restored.incident_id, "resume")
        self.assertEqual(restored.status, "resolved")

    async def test_heartbeat_prevents_premature_reclaim(self):
        started = asyncio.Event()
        release = asyncio.Event()

        def factory():
            orchestrator = Orchestrator(self.bus, config=self.config)
            orchestrator._nodes = [WorkflowNode(
                "slow", CountingAgent(self.bus, "slow", {}, started, release), max_retries=0
            )]
            return orchestrator

        self.repository.enqueue(IncidentState(incident_id="heartbeat"))
        running = asyncio.create_task(self._worker(factory).run_once())
        await asyncio.wait_for(started.wait(), timeout=1)
        before = self.repository.get("heartbeat")["heartbeat_at"]
        await asyncio.sleep(1.2)
        task = self.repository.get("heartbeat")
        self.assertGreater(task["heartbeat_at"], before)
        self.assertIsNone(self._worker(owner="worker-b").repository.claim("worker-b"))
        release.set()
        await running
        self.assertEqual(self.repository.get("heartbeat")["status"], "completed")

    async def test_retry_exhaustion_marks_task_failed(self):
        self.repository.enqueue(IncidentState(incident_id="failure"), max_attempts=2)
        factory = lambda: FailingOrchestrator(self.bus, config=self.config)
        await self._worker(factory).run_once()
        self.assertEqual(self.repository.get("failure")["status"], "pending")
        await self._worker(factory, owner="worker-b").run_once()
        self.assertEqual(self.repository.get("failure")["status"], "failed")
        self.assertEqual(self.repository.get("failure")["attempts"], 2)
        self.assertIn("simulated worker failure", self.repository.get("failure")["last_error"])


if __name__ == "__main__":
    unittest.main()

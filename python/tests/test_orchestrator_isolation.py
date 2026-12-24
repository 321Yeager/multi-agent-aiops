"""P0-03 编排器并发隔离回归测试。"""

import asyncio
import unittest

from agents.base_agent import BaseAgent
from config.settings import Settings
from core.event_bus import InMemoryEventBus
from core.orchestrator import NodeStatus, Orchestrator, WorkflowNode
from models.events import AgentType, IncidentState


class BlockingAgent(BaseAgent):
    def __init__(self, event_bus):
        super().__init__(AgentType.MONITOR, event_bus, "BlockingAgent")
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def process(self, state: IncidentState) -> IncidentState:
        self.started.set()
        await self.release.wait()
        state.status = "resolved"
        return state


class PerIncidentAgent(BaseAgent):
    def __init__(self, event_bus):
        super().__init__(AgentType.MONITOR, event_bus, "PerIncidentAgent")
        self.started = {}
        self.release = {}

    async def process(self, state: IncidentState) -> IncidentState:
        release = self.release.setdefault(state.incident_id, asyncio.Event())
        self.started.setdefault(state.incident_id, asyncio.Event()).set()
        await release.wait()
        state.status = "resolved"
        return state


class RetryOnceAgent(BaseAgent):
    def __init__(self, event_bus):
        super().__init__(AgentType.MONITOR, event_bus, "RetryOnceAgent")
        self.attempts = {}

    async def process(self, state: IncidentState) -> IncidentState:
        self.attempts[state.incident_id] = self.attempts.get(state.incident_id, 0) + 1
        if self.attempts[state.incident_id] == 1:
            state.error_message = "simulated transient failure"
        else:
            state.error_message = None
            state.status = "resolved"
        return state


class OrchestratorIsolationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.event_bus = InMemoryEventBus()
        await self.event_bus.start()

    async def asyncTearDown(self):
        await self.event_bus.stop()

    def _orchestrator(self, agent, max_retries=1):
        orchestrator = Orchestrator(
            self.event_bus,
            config=Settings(_env_file=None, workflow_default_max_retries=max_retries),
        )
        orchestrator._nodes = [WorkflowNode("test", agent, max_retries=max_retries)]
        return orchestrator

    async def test_concurrent_runs_have_independent_status_and_checkpoints(self):
        agent = BlockingAgent(self.event_bus)
        orchestrator = self._orchestrator(agent)
        first = IncidentState(incident_id="incident-a")
        second = IncidentState(incident_id="incident-b")

        task_a = asyncio.create_task(orchestrator.run(first))
        task_b = asyncio.create_task(orchestrator.run(second))
        await asyncio.wait_for(agent.started.wait(), timeout=1)

        status_a = orchestrator.get_workflow_status("incident-a")
        status_b = orchestrator.get_workflow_status("incident-b")
        self.assertEqual(status_a[0]["status"], NodeStatus.RUNNING.value)
        self.assertEqual(status_b[0]["status"], NodeStatus.RUNNING.value)
        self.assertIsNotNone(orchestrator.get_checkpoint("incident-a"))
        self.assertIsNotNone(orchestrator.get_checkpoint("incident-b"))
        self.assertEqual(orchestrator.get_workflow_status("unknown"), [])

        agent.release.set()
        state_a, state_b = await asyncio.gather(task_a, task_b)
        self.assertEqual(state_a.status, "resolved")
        self.assertEqual(state_b.status, "resolved")
        self.assertEqual(orchestrator.get_checkpoint("incident-a").incident_id, "incident-a")
        self.assertEqual(orchestrator.get_checkpoint("incident-b").incident_id, "incident-b")
        self.assertEqual(orchestrator.get_workflow_status("incident-a")[0]["status"], "completed")
        self.assertEqual(orchestrator.get_workflow_status("incident-b")[0]["status"], "completed")
        self.assertEqual(orchestrator._nodes[0].status, NodeStatus.PENDING)

    async def test_one_run_can_finish_while_another_is_still_running(self):
        agent = PerIncidentAgent(self.event_bus)
        orchestrator = self._orchestrator(agent)
        # 预先为两次运行分别创建放行信号，避免快任务启动时才创建并永久等待。
        agent.release["slow"] = asyncio.Event()
        agent.release["fast"] = asyncio.Event()
        agent.started["slow"] = asyncio.Event()
        agent.started["fast"] = asyncio.Event()

        task_a = asyncio.create_task(
            orchestrator.run(IncidentState(incident_id="slow"))
        )
        await asyncio.wait_for(agent.started["slow"].wait(), timeout=1)
        agent.release["fast"].set()

        state_b = await asyncio.wait_for(
            orchestrator.run(IncidentState(incident_id="fast")), timeout=1
        )
        self.assertEqual(state_b.status, "resolved")
        self.assertEqual(orchestrator.get_workflow_status("slow")[0]["status"], "running")
        self.assertEqual(orchestrator.get_workflow_status("fast")[0]["status"], "completed")

        agent.release["slow"].set()
        await asyncio.wait_for(task_a, timeout=1)

    async def test_retry_counts_do_not_leak_between_concurrent_incidents(self):
        agent = RetryOnceAgent(self.event_bus)
        orchestrator = self._orchestrator(agent)
        states = await asyncio.gather(
            orchestrator.run(IncidentState(incident_id="retry-a")),
            orchestrator.run(IncidentState(incident_id="retry-b")),
        )
        for state in states:
            self.assertIsNone(state.error_message)
            self.assertEqual(state.status, "resolved")
            status = orchestrator.get_workflow_status(state.incident_id)
            self.assertEqual(status[0]["status"], "completed")
            self.assertEqual(status[0]["retry_count"], 1)
            self.assertEqual(agent.attempts[state.incident_id], 2)

    async def test_retry_count_resets_for_sequential_runs(self):
        orchestrator = self._orchestrator(RetryOnceAgent(self.event_bus))
        for incident_id in ("first", "second"):
            state = await orchestrator.run(IncidentState(incident_id=incident_id))
            self.assertIsNone(state.error_message)
            self.assertEqual(orchestrator.get_workflow_status(incident_id)[0]["retry_count"], 1)

    async def test_duplicate_active_incident_is_rejected(self):
        agent = BlockingAgent(self.event_bus)
        orchestrator = self._orchestrator(agent)
        state = IncidentState(incident_id="duplicate")
        task = asyncio.create_task(orchestrator.run(state))
        await asyncio.wait_for(agent.started.wait(), timeout=1)
        with self.assertRaises(ValueError):
            await orchestrator.run(state)
        agent.release.set()
        await task

    async def test_cancelled_run_releases_active_incident(self):
        agent = BlockingAgent(self.event_bus)
        orchestrator = self._orchestrator(agent)
        incident_id = "cancelled"
        task = asyncio.create_task(orchestrator.run(IncidentState(incident_id=incident_id)))
        await asyncio.wait_for(agent.started.wait(), timeout=1)

        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertNotIn(incident_id, orchestrator._active_incidents)

        # 取消后允许同一 Incident 重新运行，不会永远返回“正在运行”。
        agent.release.set()
        state = await asyncio.wait_for(
            orchestrator.run(IncidentState(incident_id=incident_id)), timeout=1
        )
        self.assertEqual(state.status, "resolved")
        self.assertEqual(orchestrator.get_workflow_status(incident_id)[0]["retry_count"], 0)

    async def test_checkpoint_returns_a_defensive_copy(self):
        orchestrator = self._orchestrator(RetryOnceAgent(self.event_bus))
        state = await orchestrator.run(IncidentState(incident_id="copy"))
        checkpoint = orchestrator.get_checkpoint("copy")
        checkpoint.status = "tampered"
        self.assertEqual(orchestrator.get_checkpoint("copy").status, state.status)


if __name__ == "__main__":
    unittest.main()

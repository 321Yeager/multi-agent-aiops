"""P0-06 核心 Agent 正常、异常与安全门控回归测试。"""

import unittest
from datetime import datetime

from agents.change_agent import ChangeAgent
from agents.heal_agent import HealAgent
from agents.monitor_agent import MonitorAgent
from agents.rca_agent import RCAAgent
from config.settings import Settings
from core.event_bus import InMemoryEventBus
from core.orchestrator import Orchestrator
from core.result_builder import build_incident_events, build_incident_result
from models.events import (
    AgentType,
    AlertEvent,
    ChangeEvent,
    EventType,
    HealEvent,
    HealLevel,
    IncidentState,
    RCAEvent,
    Severity,
)


class AgentRegressionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.bus = InMemoryEventBus()
        await self.bus.start()

    async def asyncTearDown(self):
        await self.bus.stop()

    @staticmethod
    def _metric_state(value=10.5, incident_id="metric"):
        return IncidentState(
            incident_id=incident_id,
            metadata={
                "metric_data": {
                    "metric_name": "cpu_usage",
                    "value": value,
                    "service": "order-service",
                    "labels": {"namespace": "production"},
                }
            },
        )

    @staticmethod
    def _state_with_rca(actions=None, incident_id="rca"):
        alert = AlertEvent(
            alert_name="high_cpu_usage",
            severity=Severity.HIGH,
            source="prometheus",
            target_service="order-service",
            correlation_id=incident_id,
        )
        rca = RCAEvent(
            alert_event_id=alert.event_id,
            root_cause="request rate increase",
            confidence=0.8,
            affected_services=["order-service"],
            evidence=[{"type": "metric_anomaly", "weight": 0.8}],
            suggested_actions=actions or ["scale_up"],
            correlation_id=incident_id,
        )
        return IncidentState(
            incident_id=incident_id,
            status="investigating",
            alert_event=alert,
            rca_event=rca,
        )

    @staticmethod
    def _prime_history(agent, count=6):
        key = agent._history_key("cpu_usage", "order-service", {"namespace": "production"})
        agent._history[key] = [10, 11, 10, 12, 9] * count

    async def test_normal_metric_does_not_create_alert(self):
        agent = MonitorAgent(self.bus, min_votes=2)
        self._prime_history(agent, count=3)

        state = await agent.process(self._metric_state(10.5))

        self.assertIsNone(state.alert_event)
        self.assertEqual(state.status, "open")

    async def test_anomalous_metric_creates_correlated_alert(self):
        agent = MonitorAgent(self.bus, min_votes=2)
        self._prime_history(agent)

        state = await agent.process(self._metric_state(100.0))

        self.assertIsNotNone(state.alert_event)
        self.assertEqual(state.status, "investigating")
        self.assertEqual(state.alert_event.correlation_id, state.incident_id)
        self.assertEqual(state.alert_event.target_service, "order-service")

    async def test_duplicate_alert_is_suppressed_within_window(self):
        agent = MonitorAgent(self.bus, min_votes=2)
        self._prime_history(agent)

        first = await agent.process(self._metric_state(100.0, "first"))
        second = await agent.process(self._metric_state(100.0, "second"))

        self.assertIsNotNone(first.alert_event)
        self.assertIsNone(second.alert_event)

    async def test_rca_without_alert_is_a_noop(self):
        state = await RCAAgent(self.bus).process(IncidentState(incident_id="no-alert"))
        self.assertIsNone(state.rca_event)

    async def test_low_confidence_skips_heal_and_change(self):
        orchestrator = Orchestrator(
            self.bus,
            config=Settings(_env_file=None, rca_min_confidence=0.99),
        )

        state = await orchestrator.run(IncidentState(incident_id="low-confidence"))
        nodes = {item["name"]: item for item in orchestrator.get_workflow_status(state.incident_id)}

        self.assertIsNotNone(state.rca_event)
        self.assertIsNone(state.heal_event)
        self.assertIsNone(state.change_event)
        self.assertEqual(nodes["rca"]["status"], "completed")
        self.assertEqual(nodes["heal"]["status"], "skipped")
        self.assertEqual(nodes["change"]["status"], "skipped")

    async def test_open_circuit_breaker_blocks_healing(self):
        agent = HealAgent(self.bus, dry_run=True)
        agent._circuit_breaker._state = "OPEN"
        agent._circuit_breaker._last_failure_time = datetime.utcnow()

        state = await agent.process(self._state_with_rca())

        self.assertIsNone(state.heal_event)
        self.assertIn("Circuit breaker is open", state.error_message)

    async def test_blast_radius_limit_forces_manual_heal_level(self):
        agent = HealAgent(self.bus, dry_run=True, max_blast_radius=0.1)
        state = await agent.process(self._state_with_rca(["rollback"]))

        self.assertEqual(state.heal_event.heal_level, HealLevel.L2_MANUAL)
        self.assertEqual(state.heal_event.event_type, EventType.HEAL_PROPOSED)
        self.assertIsNone(state.heal_event.execution_result)

    async def test_l0_dry_run_produces_simulated_success(self):
        agent = HealAgent(self.bus, dry_run=True)
        state = await agent.process(self._state_with_rca(["scale_up"]))

        self.assertEqual(state.heal_event.heal_level, HealLevel.L0_AUTO)
        self.assertEqual(state.heal_event.event_type, EventType.HEAL_COMPLETED)
        self.assertTrue(state.heal_event.execution_result.startswith("SUCCESS"))

    async def test_l0_low_risk_change_is_auto_approved(self):
        state = self._state_with_rca(["scale_up"])
        state.heal_event = HealEvent(
            rca_event_id=state.rca_event.event_id,
            heal_level=HealLevel.L0_AUTO,
            action_type="scale_up",
            action_params={},
            target_service="order-service",
            estimated_impact="scale up",
            blast_radius=0.02,
            correlation_id=state.incident_id,
        )

        result = await ChangeAgent(self.bus, auto_approve_threshold=0.3).process(state)

        self.assertEqual(result.change_event.approval_status, "approved")
        self.assertEqual(result.change_event.event_type, EventType.CHANGE_APPROVED)
        self.assertEqual(result.status, "resolved")

    async def test_manual_approval_gate_does_not_auto_resolve(self):
        state = self._state_with_rca(["heap_dump"])
        state.heal_event = HealEvent(
            rca_event_id=state.rca_event.event_id,
            heal_level=HealLevel.L2_MANUAL,
            action_type="heap_dump",
            action_params={},
            target_service="order-service",
            estimated_impact="heap dump",
            blast_radius=0.0,
            correlation_id=state.incident_id,
        )

        result = await ChangeAgent(self.bus, auto_approve_threshold=0.3).process(state)

        self.assertEqual(result.change_event.approval_status, "pending")
        self.assertEqual(result.change_event.event_type, EventType.CHANGE_REJECTED)
        self.assertEqual(result.status, "pending_approval")

    def test_rejected_change_is_preserved_in_result_and_timeline(self):
        change = ChangeEvent(
            event_type=EventType.CHANGE_REJECTED,
            heal_event_id="heal-1",
            risk_score=0.9,
            approval_status="rejected",
            approver="security-oncall",
            reason="policy violation",
            correlation_id="rejected-incident",
        )
        state = IncidentState(
            incident_id="rejected-incident",
            status="pending_approval",
            change_event=change,
        )

        result = build_incident_result(state, [])
        events = build_incident_events(state)

        self.assertEqual(result["change"]["status"], "rejected")
        self.assertEqual(events[0]["event"]["event_type"], "change.rejected")
        self.assertEqual(events[0]["event"]["correlation_id"], state.incident_id)


if __name__ == "__main__":
    unittest.main()

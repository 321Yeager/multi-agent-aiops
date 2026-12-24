"""P0-01 配置接入回归测试。"""

import os
import unittest
from unittest.mock import patch

from pydantic import ValidationError

from config.settings import Settings
from core.event_bus import InMemoryEventBus
from core.orchestrator import Orchestrator
from models.time_series import EnsembleDetector


class SettingsTests(unittest.TestCase):
    def test_environment_variables_override_defaults(self):
        overrides = {
            "AIOPS_HEAL_DRY_RUN": "false",
            "AIOPS_WORKFLOW_DEFAULT_MAX_RETRIES": "1",
            "AIOPS_HEAL_MAX_RETRIES": "2",
            "AIOPS_RCA_MIN_CONFIDENCE": "0.8",
            "AIOPS_ANOMALY_MIN_VOTES": "3",
            "AIOPS_DATABASE_URL": "postgresql://aiops:aiops@localhost:5432/aiops",
            "AIOPS_PROMETHEUS_ENABLED": "true",
            "AIOPS_PROMETHEUS_URL": "http://prometheus:9090",
            "AIOPS_PROMETHEUS_MAX_RETRIES": "1",
        }
        with patch.dict(os.environ, overrides):
            config = Settings(_env_file=None)

        self.assertFalse(config.heal_dry_run)
        self.assertEqual(config.workflow_default_max_retries, 1)
        self.assertEqual(config.heal_max_retries, 2)
        self.assertEqual(config.rca_min_confidence, 0.8)
        self.assertEqual(config.anomaly_min_votes, 3)
        self.assertEqual(
            config.database_url,
            "postgresql://aiops:aiops@localhost:5432/aiops",
        )
        self.assertTrue(config.prometheus_enabled)
        self.assertEqual(config.prometheus_url, "http://prometheus:9090")
        self.assertEqual(config.prometheus_max_retries, 1)

    def test_invalid_threshold_is_rejected(self):
        with self.assertRaises(ValidationError):
            Settings(_env_file=None, anomaly_min_votes=4)

    def test_invalid_prometheus_configuration_is_rejected(self):
        with self.assertRaises(ValidationError):
            Settings(_env_file=None, prometheus_timeout_seconds=0)
        with self.assertRaises(ValidationError):
            Settings(_env_file=None, prometheus_max_retries=6)

    def test_unimplemented_event_bus_is_rejected(self):
        with self.assertRaises(ValidationError):
            Settings(_env_file=None, event_bus_backend="kafka")


class WorkflowConfigurationTests(unittest.IsolatedAsyncioTestCase):
    async def test_default_demo_still_resolves(self):
        event_bus = InMemoryEventBus()
        await event_bus.start()
        try:
            config = Settings(_env_file=None)
            orchestrator = Orchestrator(event_bus, config=config)
            state = await orchestrator.run()
        finally:
            await event_bus.stop()

        self.assertEqual(state.status, "resolved")
        self.assertIsNotNone(state.alert_event)
        self.assertIsNotNone(state.rca_event)
        self.assertIsNotNone(state.heal_event)
        self.assertIsNotNone(state.change_event)

    async def test_retry_and_confidence_configuration_changes_workflow(self):
        event_bus = InMemoryEventBus()
        await event_bus.start()
        try:
            config = Settings(
                _env_file=None,
                workflow_default_max_retries=1,
                heal_max_retries=2,
                rca_min_confidence=0.99,
            )
            orchestrator = Orchestrator(event_bus, config=config)
            state = await orchestrator.run()
            nodes = {item["name"]: item for item in orchestrator.get_workflow_status()}
        finally:
            await event_bus.stop()

        self.assertEqual(nodes["monitor"]["retry_count"], 0)
        self.assertEqual(nodes["rca"]["status"], "completed")
        self.assertEqual(nodes["heal"]["status"], "skipped")
        self.assertEqual(nodes["change"]["status"], "skipped")
        self.assertIsNone(state.heal_event)
        self.assertIsNone(state.change_event)
        self.assertEqual(orchestrator._nodes[2].max_retries, 2)

    async def test_dry_run_configuration_reaches_heal_agent(self):
        event_bus = InMemoryEventBus()
        await event_bus.start()
        try:
            config = Settings(_env_file=None, heal_dry_run=False)
            orchestrator = Orchestrator(event_bus, config=config)
            heal_agent = orchestrator._nodes[2].agent
        finally:
            await event_bus.stop()

        self.assertFalse(heal_agent._dry_run)


class DetectorConfigurationTests(unittest.TestCase):
    def test_min_votes_changes_detection_result(self):
        values = [10, 11, 10, 12, 9] * 6
        current = 16.0

        permissive, _, _ = EnsembleDetector(
            min_votes=1, sigma_threshold=3.0, ewma_threshold=10.0
        ).detect(values, current)
        strict, _, _ = EnsembleDetector(
            min_votes=2, sigma_threshold=3.0, ewma_threshold=10.0
        ).detect(values, current)

        self.assertTrue(permissive)
        self.assertFalse(strict)


if __name__ == "__main__":
    unittest.main()

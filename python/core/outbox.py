"""Transactional Outbox 发布器与事件 topic 路由。"""

from __future__ import annotations

import asyncio
import logging
import os
import uuid
from typing import Optional

from sqlalchemy.exc import OperationalError

from config.settings import Settings
from core.event_bus import EventMessage
from repositories.outbox_repository import OutboxRepository

logger = logging.getLogger(__name__)


def topic_for_event(event_type: str, config: Settings) -> str:
    if event_type == "alert.fired":
        return config.kafka_topics_alerts
    if event_type == "heal.proposed":
        return config.kafka_topics_commands
    if event_type.startswith("change."):
        return config.kafka_topics_audit
    return config.kafka_topics_events


class OutboxDispatcher:
    def __init__(
        self,
        repository: OutboxRepository,
        event_bus,
        config: Optional[Settings] = None,
        owner: Optional[str] = None,
    ):
        self.repository = repository
        self.event_bus = event_bus
        self.config = config or Settings(_env_file=None)
        self.owner = owner or f"outbox-{os.getpid()}-{uuid.uuid4().hex}"
        self._stop_event = asyncio.Event()
        self._loop_task: Optional[asyncio.Task] = None

    async def dispatch_once(self) -> Optional[str]:
        claimed = await asyncio.to_thread(
            self.repository.claim, self.owner, self.config.outbox_lease_seconds
        )
        if claimed is None:
            return None
        event_id = claimed["event_id"]
        execution = await asyncio.to_thread(self.repository.get_execution, event_id)
        if execution is None:
            return event_id
        try:
            await self.event_bus.publish_payload(
                execution["topic"], EventMessage.model_validate(execution["payload"])
            )
        except asyncio.CancelledError:
            # 不标记失败，租约过期后重新投递（至少一次语义）。
            raise
        except Exception as exc:
            logger.warning("Outbox 投递失败：%s，%s", event_id, exc)
            await asyncio.to_thread(
                self.repository.mark_failed,
                event_id, self.owner, execution["run_token"], str(exc),
            )
            return event_id
        await asyncio.to_thread(
            self.repository.mark_published,
            event_id, self.owner, execution["run_token"],
        )
        return event_id

    async def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.dispatch_once()
            except OperationalError as exc:
                logger.warning("Outbox 数据库暂时繁忙：%s", exc)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Outbox 发布异常")
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self.config.outbox_poll_interval
                )
            except asyncio.TimeoutError:
                pass

    async def start(self) -> None:
        if self._loop_task is None:
            self._stop_event.clear()
            self._loop_task = asyncio.create_task(self._run_loop(), name=f"outbox-{self.owner}")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._loop_task:
            self._loop_task.cancel()
            await asyncio.gather(self._loop_task, return_exceptions=True)
            self._loop_task = None

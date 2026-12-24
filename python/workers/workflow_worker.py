"""持久化工作流 Worker：抢占任务、心跳续约、检查点恢复与崩溃重领。"""

from __future__ import annotations

import asyncio
import logging
import os
import uuid
from typing import Optional

from sqlalchemy.exc import OperationalError

from config.settings import Settings
from core.orchestrator import Orchestrator
from models.events import IncidentState
from repositories.incident_repository import IncidentRepository
from repositories.workflow_repository import LeaseLostError, WorkflowRepository

logger = logging.getLogger(__name__)


class WorkflowWorker:
    def __init__(
        self,
        repository: WorkflowRepository,
        incident_repository: IncidentRepository,
        event_bus,
        config: Optional[Settings] = None,
        owner: Optional[str] = None,
    ):
        self.repository = repository
        self.incident_repository = incident_repository
        self.event_bus = event_bus
        self.config = config or Settings(_env_file=None)
        self.owner = owner or f"{os.getpid()}-{uuid.uuid4().hex}"
        self._stop_event = asyncio.Event()
        self._loop_task: Optional[asyncio.Task] = None

    def _orchestrator(self) -> Orchestrator:
        return Orchestrator(self.event_bus, config=self.config)

    async def _heartbeat(self, task_id: str, run_token: int, lost: asyncio.Event) -> None:
        interval = max(0.1, self.repository.lease_seconds / 3)
        while True:
            await asyncio.sleep(interval)
            if not await asyncio.to_thread(
                self.repository.heartbeat, task_id, self.owner, run_token
            ):
                lost.set()
                return

    async def run_once(self) -> Optional[str]:
        """抢占并执行一个任务；无任务时返回 None。取消时保留租约等待过期。"""
        claimed = await asyncio.to_thread(self.repository.claim, self.owner)
        if claimed is None:
            return None
        task_id = claimed["task_id"]
        execution = await asyncio.to_thread(self.repository.get_execution, task_id)
        if execution is None:
            raise LeaseLostError(f"任务不存在：{task_id}")
        run_token = execution["run_token"]
        lost = asyncio.Event()

        def save_checkpoint(state: IncidentState, workflow: list[dict]) -> None:
            self.repository.save_checkpoint(task_id, self.owner, run_token, state, workflow)

        try:
            workflow_task = asyncio.create_task(
                self._orchestrator().run(
                    execution["initial_state"],
                    checkpoint=execution["checkpoint"],
                    workflow=execution["workflow"],
                    on_checkpoint=save_checkpoint,
                )
            )
            heartbeat_task = asyncio.create_task(self._heartbeat(task_id, run_token, lost))
            done, _ = await asyncio.wait(
                {workflow_task, heartbeat_task}, return_when=asyncio.FIRST_COMPLETED
            )
            if heartbeat_task in done or lost.is_set():
                workflow_task.cancel()
                await asyncio.gather(workflow_task, return_exceptions=True)
                raise LeaseLostError(f"任务心跳失败：{task_id}")
            state = await workflow_task
            # 工作流已结束，使用最近一次检查点中的节点状态，避免再创建编排器。
            latest = await asyncio.to_thread(self.repository.get_execution, task_id)
            workflow = latest["workflow"] if latest else []
            from core.result_builder import build_incident_events, build_incident_result

            result = build_incident_result(state, workflow)
            # 从检查点状态重建事件，避免进程重启后丢失已执行节点的时间线。
            events = build_incident_events(state)
            await asyncio.to_thread(
                self.repository.complete,
                task_id, self.owner, run_token, state, result, workflow, events,
                self.incident_repository,
            )
            logger.info("Worker 完成任务：%s，尝试次数=%s", task_id, claimed["attempts"])
            return task_id
        except asyncio.CancelledError:
            # 进程崩溃或服务关闭：不标记失败，租约过期后由其他 Worker 重领。
            raise
        except Exception as exc:
            logger.exception("Worker 执行任务失败：%s", task_id)
            try:
                await asyncio.to_thread(
                    self.repository.fail, task_id, self.owner, run_token, str(exc)
                )
            except LeaseLostError:
                logger.warning("任务已转交其他 Worker，忽略旧 Worker 的失败写入：%s", task_id)
            return task_id
        finally:
            if "heartbeat_task" in locals():
                heartbeat_task.cancel()
                await asyncio.gather(heartbeat_task, return_exceptions=True)
            if "workflow_task" in locals() and not workflow_task.done():
                workflow_task.cancel()
                await asyncio.gather(workflow_task, return_exceptions=True)

    async def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.run_once()
            except OperationalError as exc:
                # 多 Worker 竞争 SQLite 写锁时退避到下个轮询周期，避免任务崩溃。
                logger.warning("Worker 数据库暂时繁忙：%s", exc)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Worker 轮询异常")
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.config.worker_poll_interval)
            except asyncio.TimeoutError:
                pass

    async def start(self) -> None:
        if self._loop_task is None:
            self._stop_event.clear()
            self._loop_task = asyncio.create_task(self._run_loop(), name=f"workflow-worker-{self.owner}")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._loop_task:
            self._loop_task.cancel()
            await asyncio.gather(self._loop_task, return_exceptions=True)
            self._loop_task = None

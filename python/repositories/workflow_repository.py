"""工作流任务仓储：原子抢占、租约心跳、fencing 与崩溃重领。"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from models.db_models import WorkflowTaskRecord
from models.events import IncidentState
from repositories.incident_repository import IncidentRepository, _as_utc

logger = logging.getLogger(__name__)


class WorkflowConflictError(ValueError):
    """同一 Incident 已存在任务。"""


class LeaseLostError(RuntimeError):
    """当前 Worker 已失去租约，不能继续写入。"""


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class WorkflowRepository:
    def __init__(self, session_factory, lease_seconds: int = 30):
        if lease_seconds < 3:
            raise ValueError("lease_seconds 不能小于 3 秒")
        self._session_factory = session_factory
        self._lease_seconds = lease_seconds

    @property
    def lease_seconds(self) -> int:
        return self._lease_seconds

    @staticmethod
    def _eligible(now: datetime):
        return or_(
            WorkflowTaskRecord.status == "pending",
            (WorkflowTaskRecord.status == "running")
            & (WorkflowTaskRecord.lease_expires_at <= now),
        )

    @staticmethod
    def _serialize(record: WorkflowTaskRecord) -> dict[str, Any]:
        return {
            "task_id": record.task_id,
            "incident_id": record.incident_id,
            "status": record.status,
            "attempts": record.attempts,
            "max_attempts": record.max_attempts,
            "lease_owner": record.lease_owner,
            "lease_expires_at": _as_utc(record.lease_expires_at).isoformat() if record.lease_expires_at else None,
            "heartbeat_at": _as_utc(record.heartbeat_at).isoformat() if record.heartbeat_at else None,
            "available_at": _as_utc(record.available_at).isoformat(),
            "result": record.result_json,
            "last_error": record.last_error,
            "created_at": _as_utc(record.created_at).isoformat(),
            "updated_at": _as_utc(record.updated_at).isoformat(),
        }

    def enqueue(self, state: IncidentState, max_attempts: int = 3) -> dict[str, Any]:
        if max_attempts < 1:
            raise ValueError("max_attempts 必须大于 0")
        now = utc_now()
        with self._session_factory() as session:
            record = WorkflowTaskRecord(
                task_id=state.incident_id,
                incident_id=state.incident_id,
                status="pending",
                attempts=0,
                max_attempts=max_attempts,
                available_at=now,
                initial_state_json=state.model_dump(mode="json"),
                workflow_json=[],
                created_at=now,
                updated_at=now,
            )
            session.add(record)
            try:
                session.commit()
            except IntegrityError as exc:
                session.rollback()
                # SQLite 与 PostgreSQL 均通过唯一约束保证幂等。
                if session.get(WorkflowTaskRecord, state.incident_id) is not None:
                    raise WorkflowConflictError(f"任务已存在：{state.incident_id}") from exc
                raise
            return self._serialize(record)

    def get(self, task_id: str) -> Optional[dict[str, Any]]:
        with self._session_factory() as session:
            record = session.get(WorkflowTaskRecord, task_id)
            return self._serialize(record) if record else None

    def get_execution(self, task_id: str) -> Optional[dict[str, Any]]:
        """读取 Worker 执行所需字段；run_token 不通过公开状态接口暴露。"""
        with self._session_factory() as session:
            record = session.get(WorkflowTaskRecord, task_id)
            if record is None:
                return None
            return {
                "task_id": record.task_id,
                "incident_id": record.incident_id,
                "run_token": record.run_token,
                "lease_owner": record.lease_owner,
                "initial_state": IncidentState.model_validate(record.initial_state_json),
                "checkpoint": IncidentState.model_validate(record.checkpoint_json) if record.checkpoint_json else None,
                "workflow": list(record.workflow_json or []),
            }

    def claim(self, owner: str) -> Optional[dict[str, Any]]:
        """条件更新保证同一任务只会被一个 Worker 成功抢占。"""
        now = utc_now()
        with self._session_factory() as session:
            candidate_id = session.scalar(
                select(WorkflowTaskRecord.task_id)
                .where(self._eligible(now), WorkflowTaskRecord.available_at <= now)
                .order_by(WorkflowTaskRecord.available_at, WorkflowTaskRecord.task_id)
                .limit(1)
            )
            if candidate_id is None:
                return None

            claimed = session.execute(
                update(WorkflowTaskRecord)
                .where(
                    WorkflowTaskRecord.task_id == candidate_id,
                    self._eligible(now),
                    WorkflowTaskRecord.available_at <= now,
                )
                .values(
                    status="running",
                    attempts=WorkflowTaskRecord.attempts + 1,
                    lease_owner=owner,
                    lease_expires_at=now + timedelta(seconds=self._lease_seconds),
                    heartbeat_at=now,
                    run_token=WorkflowTaskRecord.run_token + 1,
                    updated_at=now,
                )
            ).rowcount
            if claimed != 1:
                session.rollback()
                return None
            session.commit()
            return self.get(candidate_id)

    def heartbeat(self, task_id: str, owner: str, run_token: int) -> bool:
        now = utc_now()
        with self._session_factory() as session:
            renewed = session.execute(
                update(WorkflowTaskRecord)
                .where(
                    WorkflowTaskRecord.task_id == task_id,
                    WorkflowTaskRecord.status == "running",
                    WorkflowTaskRecord.lease_owner == owner,
                    WorkflowTaskRecord.run_token == run_token,
                    WorkflowTaskRecord.lease_expires_at > now,
                )
                .values(
                    lease_expires_at=now + timedelta(seconds=self._lease_seconds),
                    heartbeat_at=now,
                    updated_at=now,
                )
            ).rowcount
            session.commit()
            return renewed == 1

    def save_checkpoint(
        self, task_id: str, owner: str, run_token: int,
        state: IncidentState, workflow: list[dict[str, Any]],
    ) -> None:
        now = utc_now()
        with self._session_factory() as session:
            saved = session.execute(
                update(WorkflowTaskRecord)
                .where(
                    WorkflowTaskRecord.task_id == task_id,
                    WorkflowTaskRecord.status == "running",
                    WorkflowTaskRecord.lease_owner == owner,
                    WorkflowTaskRecord.run_token == run_token,
                    WorkflowTaskRecord.lease_expires_at > now,
                )
                .values(
                    checkpoint_json=state.model_dump(mode="json"),
                    workflow_json=workflow,
                    updated_at=now,
                )
            ).rowcount
            session.commit()
            if saved != 1:
                raise LeaseLostError(f"任务租约已失效：{task_id}")

    def fail(self, task_id: str, owner: str, run_token: int, error: str) -> dict[str, Any]:
        now = utc_now()
        with self._session_factory() as session:
            record = session.get(WorkflowTaskRecord, task_id)
            if (
                record is None or record.status != "running"
                or record.lease_owner != owner or record.run_token != run_token
                or record.lease_expires_at is None or _as_utc(record.lease_expires_at) <= now
            ):
                raise LeaseLostError(f"任务租约已失效：{task_id}")
            if record.attempts >= record.max_attempts:
                record.status = "failed"
                record.available_at = now
            else:
                record.status = "pending"
                record.available_at = now
            record.last_error = error
            record.lease_owner = None
            record.lease_expires_at = None
            record.heartbeat_at = None
            record.updated_at = now
            session.commit()
            return self._serialize(record)

    def complete(
        self, task_id: str, owner: str, run_token: int,
        state: IncidentState, result: dict[str, Any], workflow: list[dict[str, Any]],
        events: list[dict[str, Any]], incident_repository: IncidentRepository,
    ) -> dict[str, Any]:
        """故障主档与任务完成状态在同一事务内提交。"""
        now = utc_now()
        with self._session_factory() as session:
            record = session.get(WorkflowTaskRecord, task_id)
            if (
                record is None or record.status != "running"
                or record.lease_owner != owner or record.run_token != run_token
                or record.lease_expires_at is None or _as_utc(record.lease_expires_at) <= now
            ):
                raise LeaseLostError(f"任务租约已失效：{task_id}")
            incident_repository.save(state, result, workflow, events, session=session)
            record.status = "completed"
            record.result_json = result
            record.checkpoint_json = state.model_dump(mode="json")
            record.workflow_json = workflow
            record.lease_owner = None
            record.lease_expires_at = None
            record.heartbeat_at = None
            record.updated_at = now
            session.commit()
            return self._serialize(record)

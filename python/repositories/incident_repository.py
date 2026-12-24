"""Incident 持久化仓储。

业务层只依赖本接口，不直接编写 SQL；当前实现同时支持 SQLite 和 PostgreSQL。
"""

import logging
from contextlib import nullcontext
from datetime import datetime, timezone
from typing import Any, Callable, Optional

from sqlalchemy import desc, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from config.settings import settings
from core.outbox import topic_for_event
from core.result_builder import build_incident_events
from models.db_models import AlertRecord, IncidentEventRecord, IncidentRecord
from models.events import IncidentState
from repositories.outbox_repository import OutboxRepository

logger = logging.getLogger(__name__)


class IncidentNotFoundError(LookupError):
    pass


class IncidentConflictError(ValueError):
    pass


def _as_utc(value: datetime) -> datetime:
    # SQLite 默认返回不带时区的 UTC 时间；统一补齐时区，避免比较类型错误。
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _parse_timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        return _as_utc(value)
    return _as_utc(datetime.fromisoformat(str(value).replace("Z", "+00:00")))


class IncidentRepository:
    def __init__(
        self,
        session_factory,
        topic_for: Optional[Callable[[str], str]] = None,
    ):
        self._session_factory = session_factory
        self._topic_for = topic_for or (lambda event_type: topic_for_event(event_type, settings))
        self._outbox = OutboxRepository(session_factory)

    def save(
        self,
        state: IncidentState,
        result: dict[str, Any],
        workflow: list[dict[str, Any]],
        events: list[dict[str, Any]],
        session: Optional[Session] = None,
    ) -> None:
        """保存故障主档；传入 session 时参与调用方事务，由调用方提交。"""
        # Agent 只更新领域状态，统一在事务提交后由 Outbox 发布，避免绕过可靠性边界。
        events = events or build_incident_events(state)
        owns_session = session is None
        context = self._session_factory() if owns_session else nullcontext(session)
        state_payload = state.model_dump(mode="json")
        alert = state.alert_event
        target_service = alert.target_service if alert else "unknown"

        with context as active_session:
            session = active_session
            record = IncidentRecord(
                incident_id=state.incident_id,
                status=state.status,
                target_service=target_service,
                current_agent=state.current_agent.value,
                error_message=state.error_message,
                created_at=_as_utc(state.created_at),
                updated_at=_as_utc(state.updated_at),
                state_json=state_payload,
                result_json=result,
                workflow_json=workflow,
            )
            session.add(record)
            try:
                # 先 flush 主记录，满足外键约束。
                session.flush()
            except IntegrityError as exc:
                if owns_session:
                    session.rollback()
                raise IncidentConflictError(f"故障已存在：{state.incident_id}") from exc

            if alert:
                session.add(AlertRecord(
                    alert_id=alert.event_id,
                    incident_id=state.incident_id,
                    alert_name=alert.alert_name,
                    severity=alert.severity.value,
                    source=alert.source,
                    target_service=alert.target_service,
                    metric_name=alert.metric_name,
                    metric_value=alert.metric_value,
                    status=alert.status.value,
                    fired_at=_as_utc(alert.timestamp),
                    payload_json=alert.model_dump(mode="json"),
                ))

            for item in events:
                payload = item.get("event", item)
                event_id = payload.get("event_id")
                if not event_id:
                    continue
                session.add(IncidentEventRecord(
                    incident_id=state.incident_id,
                    event_id=event_id,
                    event_type=str(payload.get("event_type", "unknown")),
                    source_agent=str(payload.get("source_agent", "unknown")),
                    correlation_id=str(payload.get("correlation_id", state.incident_id)),
                    occurred_at=_parse_timestamp(payload.get("timestamp", item.get("timestamp"))),
                    payload_json=payload,
                ))

            completion_event = {
                "event_id": f"{state.incident_id}-workflow-completed",
                "event_type": "workflow.completed",
                "source_agent": "orchestrator",
                "correlation_id": state.incident_id,
                "timestamp": state.updated_at.isoformat(),
                "status": state.status,
                "workflow": workflow,
            }
            session.add(IncidentEventRecord(
                incident_id=state.incident_id,
                event_id=completion_event["event_id"],
                event_type="workflow.completed",
                source_agent="orchestrator",
                correlation_id=state.incident_id,
                occurred_at=_as_utc(state.updated_at),
                payload_json=completion_event,
            ))
            # 关键一致性边界：时间线与 Outbox 共用当前 Session，随业务状态一起提交或回滚。
            self._outbox.stage(session, events, self._topic_for, completion_event)
            if owns_session:
                session.commit()
            logger.info("故障已持久化：%s，事件数=%d", state.incident_id, len(events) + 1)

    def get_result(self, incident_id: str) -> dict[str, Any]:
        with self._session_factory() as session:
            record = session.get(IncidentRecord, incident_id)
            if record is None:
                raise IncidentNotFoundError(incident_id)
            result = dict(record.result_json)
            result["created_at"] = _as_utc(record.created_at).isoformat()
            result["updated_at"] = _as_utc(record.updated_at).isoformat()
            return result

    def get_state(self, incident_id: str) -> IncidentState:
        """从完整快照重建领域对象，供后续检查点恢复使用。"""
        with self._session_factory() as session:
            record = session.get(IncidentRecord, incident_id)
            if record is None:
                raise IncidentNotFoundError(incident_id)
            return IncidentState.model_validate(record.state_json)

    def list_results(self, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        if limit < 1 or limit > 100 or offset < 0:
            raise ValueError("limit 必须在 1—100 之间，offset 不能为负数")
        with self._session_factory() as session:
            records = session.scalars(
                select(IncidentRecord)
                .order_by(desc(IncidentRecord.created_at), desc(IncidentRecord.incident_id))
                .limit(limit)
                .offset(offset)
            ).all()
            results = []
            for record in records:
                result = dict(record.result_json)
                result["created_at"] = _as_utc(record.created_at).isoformat()
                result["updated_at"] = _as_utc(record.updated_at).isoformat()
                results.append(result)
            return results

    def count(self) -> int:
        with self._session_factory() as session:
            return session.scalar(select(func.count()).select_from(IncidentRecord)) or 0

    def list_timeline(self, incident_id: str) -> list[dict[str, Any]]:
        with self._session_factory() as session:
            if session.get(IncidentRecord, incident_id) is None:
                raise IncidentNotFoundError(incident_id)
            records = session.scalars(
                select(IncidentEventRecord)
                .where(IncidentEventRecord.incident_id == incident_id)
                .order_by(IncidentEventRecord.occurred_at, IncidentEventRecord.id)
            ).all()
            return [
                {
                    "event_id": record.event_id,
                    "event_type": record.event_type,
                    "source_agent": record.source_agent,
                    "correlation_id": record.correlation_id,
                    "timestamp": _as_utc(record.occurred_at).isoformat(),
                    "payload": record.payload_json,
                }
                for record in records
            ]

    def health_check(self) -> bool:
        with self._session_factory() as session:
            session.execute(select(1))
        return True

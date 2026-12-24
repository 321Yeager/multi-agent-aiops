"""事务 Outbox 仓储：与业务事务共用 Session，发布过程使用租约与 fencing。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Optional

from sqlalchemy import func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session

from models.db_models import OutboxEventRecord


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _now() -> datetime:
    return datetime.now(timezone.utc)


class OutboxRepository:
    def __init__(self, session_factory, max_attempts: int = 5):
        if max_attempts < 1:
            raise ValueError("max_attempts 必须大于 0")
        self._session_factory = session_factory
        self._max_attempts = max_attempts

    @staticmethod
    def _eligible(now: datetime):
        return or_(
            OutboxEventRecord.status == "pending",
            (OutboxEventRecord.status == "publishing")
            & (OutboxEventRecord.lease_expires_at <= now),
        )

    @staticmethod
    def _serialize(record: OutboxEventRecord) -> dict[str, Any]:
        return {
            "event_id": record.event_id,
            "incident_id": record.incident_id,
            "event_type": record.event_type,
            "source_agent": record.source_agent,
            "correlation_id": record.correlation_id,
            "topic": record.topic,
            "status": record.status,
            "attempts": record.attempts,
            "available_at": _as_utc(record.available_at).isoformat(),
            "published_at": _as_utc(record.published_at).isoformat() if record.published_at else None,
            "last_error": record.last_error,
            "created_at": _as_utc(record.created_at).isoformat(),
        }

    def stage(
        self,
        session: Session,
        events: list[dict[str, Any]],
        topic_for: Callable[[str], str],
        completion_event: Optional[dict[str, Any]] = None,
    ) -> int:
        """写入调用方事务；相同 event_id 已存在时忽略，保证重放幂等。"""
        payloads = [item.get("event", item) for item in events]
        if completion_event:
            payloads.append(completion_event)
        rows = []
        for payload in payloads:
            event_id = payload.get("event_id")
            if not event_id:
                continue
            event_type = str(payload.get("event_type", "unknown"))
            rows.append({
                "event_id": event_id,
                "incident_id": payload.get("correlation_id"),
                "event_type": event_type,
                "source_agent": str(payload.get("source_agent", "unknown")),
                "correlation_id": str(payload.get("correlation_id")),
                "topic": topic_for(event_type),
                "payload_json": payload,
                "status": "pending",
                "attempts": 0,
                "available_at": _now(),
                "created_at": _now(),
            })
        if not rows:
            return 0
        dialect = session.get_bind().dialect.name
        if dialect == "postgresql":
            statement = pg_insert(OutboxEventRecord).values(rows)
            statement = statement.on_conflict_do_nothing(index_elements=["event_id"])
        elif dialect == "sqlite":
            statement = sqlite_insert(OutboxEventRecord).values(rows)
            statement = statement.on_conflict_do_nothing(index_elements=["event_id"])
        else:
            raise ValueError(f"不支持的 Outbox 数据库：{dialect}")
        session.execute(statement)
        return len(rows)

    def claim(self, owner: str, lease_seconds: int = 30) -> Optional[dict[str, Any]]:
        now = _now()
        with self._session_factory() as session:
            candidate_id = session.scalar(
                select(OutboxEventRecord.event_id)
                .where(self._eligible(now), OutboxEventRecord.available_at <= now)
                .order_by(OutboxEventRecord.created_at, OutboxEventRecord.event_id)
                .limit(1)
            )
            if candidate_id is None:
                return None
            claimed = session.execute(
                update(OutboxEventRecord)
                .where(
                    OutboxEventRecord.event_id == candidate_id,
                    self._eligible(now),
                    OutboxEventRecord.available_at <= now,
                )
                .values(
                    status="publishing",
                    attempts=OutboxEventRecord.attempts + 1,
                    lease_owner=owner,
                    lease_expires_at=now + timedelta(seconds=lease_seconds),
                    run_token=OutboxEventRecord.run_token + 1,
                )
            ).rowcount
            if claimed != 1:
                session.rollback()
                return None
            session.commit()
            record = session.get(OutboxEventRecord, candidate_id)
            return self._serialize(record)

    def get_execution(self, event_id: str) -> Optional[dict[str, Any]]:
        with self._session_factory() as session:
            record = session.get(OutboxEventRecord, event_id)
            if record is None:
                return None
            return {**self._serialize(record), "run_token": record.run_token, "payload": record.payload_json}

    def mark_published(self, event_id: str, owner: str, run_token: int) -> bool:
        now = _now()
        with self._session_factory() as session:
            updated = session.execute(
                update(OutboxEventRecord)
                .where(
                    OutboxEventRecord.event_id == event_id,
                    OutboxEventRecord.status == "publishing",
                    OutboxEventRecord.lease_owner == owner,
                    OutboxEventRecord.run_token == run_token,
                    OutboxEventRecord.lease_expires_at > now,
                )
                .values(status="published", published_at=now, lease_owner=None, lease_expires_at=None)
            ).rowcount
            session.commit()
            return updated == 1

    def mark_failed(self, event_id: str, owner: str, run_token: int, error: str) -> bool:
        now = _now()
        with self._session_factory() as session:
            record = session.get(OutboxEventRecord, event_id)
            if (
                record is None or record.status != "publishing"
                or record.lease_owner != owner or record.run_token != run_token
                or record.lease_expires_at is None or _as_utc(record.lease_expires_at) <= now
            ):
                return False
            if record.attempts >= self._max_attempts:
                record.status = "failed"
            else:
                record.status = "pending"
                # 指数退避，避免下游持续故障时高频重试。
                record.available_at = now + timedelta(seconds=min(30, 2 ** (record.attempts - 1)))
            record.last_error = error
            record.lease_owner = None
            record.lease_expires_at = None
            session.commit()
            return True

    def summary(self) -> dict[str, int]:
        with self._session_factory() as session:
            rows = session.execute(
                select(OutboxEventRecord.status, func.count())
                .group_by(OutboxEventRecord.status)
            ).all()
        counts = {key: 0 for key in ("pending", "publishing", "published", "failed")}
        counts.update({key: value for key, value in rows})
        counts["total"] = sum(value for key, value in counts.items() if key != "total")
        return counts

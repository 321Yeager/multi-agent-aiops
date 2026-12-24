"""将 Incident 状态转换为同步接口与 Worker 共用的响应结构。"""

from typing import Any, Optional

from models.events import IncidentState


def build_incident_result(state: IncidentState, workflow: list[dict[str, Any]]) -> dict[str, Any]:
    alert = state.alert_event
    rca = state.rca_event
    heal = state.heal_event
    change = state.change_event
    return {
        "incident_id": state.incident_id,
        "status": state.status,
        "alert": {
            "name": alert.alert_name,
            "severity": alert.severity.value,
            "service": alert.target_service,
            "metric": alert.metric_name,
            "value": alert.metric_value,
        } if alert else None,
        "rca": {
            "root_cause": rca.root_cause,
            "confidence": rca.confidence,
            "affected_services": rca.affected_services[:5],
            "suggested_actions": rca.suggested_actions,
        } if rca else None,
        "heal": {
            "action": heal.action_type,
            "level": heal.heal_level.value,
            "blast_radius": heal.blast_radius,
            "dry_run": heal.dry_run_result,
            "result": heal.execution_result,
        } if heal else None,
        "change": {
            "status": change.approval_status,
            "risk_score": change.risk_score,
            "approver": change.approver,
            "reason": change.reason,
        } if change else None,
        "workflow": workflow,
        "created_at": state.created_at.isoformat(),
        "updated_at": state.updated_at.isoformat(),
    }


def build_incident_events(state: IncidentState) -> list[dict]:
    """从领域状态重建时间线，保证进程重启后不依赖原内存事件日志。"""
    events = []
    candidates = [
        (state.alert_event, "alert.fired", "monitor"),
        (state.rca_event, "rca.completed", "rca"),
        (state.heal_event, "heal.proposed", "heal"),
        (state.change_event, "change.approved", "change"),
    ]
    for event, event_type, source in candidates:
        if event is None:
            continue
        payload = event.model_dump(mode="json")
        if event is state.change_event:
            payload["event_type"] = (
                "change.approved" if event.approval_status == "approved" else "change.rejected"
            )
        else:
            payload["event_type"] = event_type
        payload["source_agent"] = source
        payload["correlation_id"] = state.incident_id
        events.append({"event": payload})
    return events

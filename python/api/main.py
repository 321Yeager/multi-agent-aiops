"""FastAPI 主入口 — AIOps 多 Agent 系统 API

提供 REST API 用于：
1. 触发事件处理工作流
2. 查询工作流状态和历史
3. 查看知识图谱拓扑
4. 运行异常检测 Demo
5. Prometheus 指标暴露
"""

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Query, status
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from adapters.prometheus.client import PrometheusClient, PrometheusError
from adapters.prometheus.query import build_query
from config.settings import settings
from core.database import (
    create_database_engine,
    create_session_factory,
    dispose_database,
    init_database,
)
from core.event_bus import InMemoryEventBus
from core.orchestrator import Orchestrator
from core.knowledge_graph import create_demo_knowledge_graph, InMemoryKnowledgeGraph
from models.events import IncidentState
from repositories.incident_repository import (
    IncidentConflictError,
    IncidentNotFoundError,
    IncidentRepository,
)
from repositories.outbox_repository import OutboxRepository
from repositories.workflow_repository import WorkflowConflictError, WorkflowRepository
from workers.workflow_worker import WorkflowWorker
from core.outbox import OutboxDispatcher, topic_for_event
from models.time_series import EnsembleDetector, generate_demo_metrics

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)

event_bus = InMemoryEventBus()
orchestrator: Optional[Orchestrator] = None
knowledge_graph: Optional[InMemoryKnowledgeGraph] = None
database_engine = None
incident_repository: Optional[IncidentRepository] = None
workflow_repository: Optional[WorkflowRepository] = None
workflow_worker: Optional[WorkflowWorker] = None
outbox_repository: Optional[OutboxRepository] = None
outbox_dispatcher: Optional[OutboxDispatcher] = None
prometheus_client: Optional[PrometheusClient] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global orchestrator, knowledge_graph, database_engine, incident_repository
    global workflow_repository, workflow_worker, outbox_repository, outbox_dispatcher
    global prometheus_client

    database_engine = create_database_engine(settings.database_url)
    init_database(database_engine)
    session_factory = create_session_factory(database_engine)
    incident_repository = IncidentRepository(
        session_factory, topic_for=lambda event_type: topic_for_event(event_type, settings)
    )
    workflow_repository = WorkflowRepository(session_factory, settings.worker_lease_seconds)
    outbox_repository = OutboxRepository(session_factory, settings.outbox_max_attempts)
    outbox_dispatcher = OutboxDispatcher(outbox_repository, event_bus, config=settings)

    prometheus_client = None
    if settings.prometheus_enabled:
        prometheus_client = PrometheusClient(
            settings.prometheus_url,
            timeout_seconds=settings.prometheus_timeout_seconds,
            max_retries=settings.prometheus_max_retries,
            retry_backoff_seconds=settings.prometheus_retry_backoff_seconds,
        )

    await event_bus.start()
    orchestrator = Orchestrator(
        event_bus, config=settings, prometheus_client=prometheus_client
    )
    knowledge_graph = create_demo_knowledge_graph()
    workflow_worker = WorkflowWorker(
        workflow_repository, incident_repository, event_bus, config=settings
    )
    if settings.worker_enabled:
        await workflow_worker.start()
    if settings.outbox_enabled:
        await outbox_dispatcher.start()

    logger.info("AIOps Multi-Agent System started，数据库=%s", database_engine.url.render_as_string(hide_password=True))
    yield

    await outbox_dispatcher.stop()
    await workflow_worker.stop()
    if prometheus_client is not None:
        await prometheus_client.close()
        prometheus_client = None
    await event_bus.stop()
    dispose_database(database_engine)
    database_engine = None
    incident_repository = None
    workflow_repository = None
    workflow_worker = None
    outbox_repository = None
    outbox_dispatcher = None
    logger.info("AIOps Multi-Agent System stopped")


app = FastAPI(
    title="Multi-Agent AIOps System",
    description="企业级多 Agent 智能运维系统 API",
    version="1.0.0",
    lifespan=lifespan,
    docs_url=None,
    openapi_tags=[
        {"name": "系统", "description": "服务介绍与健康检查"},
        {"name": "故障处理", "description": "触发并查询多 Agent 故障处理流程"},
        {"name": "服务拓扑", "description": "查询服务依赖关系与故障影响范围"},
        {"name": "异常检测", "description": "使用多种算法检测指标异常"},
        {"name": "监控接入", "description": "查询 Prometheus 指标并触发真实故障处理"},
        {"name": "Agent 状态", "description": "查看工作流节点与事件总线状态"},
    ],
)
app.mount("/static", StaticFiles(directory=Path(__file__).parent / "static"), name="static")


@app.get("/docs", include_in_schema=False)
async def swagger_ui():
    """使用本地静态资源，避免 Swagger UI 依赖境外 CDN。"""
    response = get_swagger_ui_html(
        openapi_url=app.openapi_url,
        title=f"{app.title} - 中文接口文档",
        swagger_js_url="/static/swagger-ui/swagger-ui-bundle.js",
        swagger_css_url="/static/swagger-ui/swagger-ui.css",
        swagger_favicon_url="/static/swagger-ui/favicon.png",
        oauth2_redirect_url=app.swagger_ui_oauth2_redirect_url,
    )
    response.body = response.body.replace(
        b"</body>",
        b'<script src="/static/swagger-ui/swagger-ui-zh.js"></script></body>',
    )
    response.headers["content-length"] = str(len(response.body))
    return response


class TriggerRequest(BaseModel):
    metric_name: Optional[str] = Field(
        None, title="指标名称", description="例如 cpu_usage；不传则使用默认演示告警"
    )
    metric_value: Optional[float] = Field(
        None, title="指标当前值", description="指标的实际观测值"
    )
    target_service: Optional[str] = Field(
        None, title="目标服务", description="发生故障的服务名称，例如 order-service"
    )
    labels: Optional[dict[str, str]] = Field(
        None, title="附加标签", description="可用于标识环境、实例等信息的键值对"
    )


class AsyncTriggerRequest(TriggerRequest):
    max_attempts: int = Field(3, ge=1, le=10, title="最大执行次数", description="包含首次执行；耗尽后任务标记为 failed")


class PrometheusQueryRequest(BaseModel):
    query: str = Field(..., min_length=1, max_length=2000, title="PromQL 表达式")
    start: datetime = Field(..., title="范围查询开始时间（必须包含时区）")
    end: datetime = Field(..., title="范围查询结束时间（必须包含时区）")
    step: float = Field(15.0, gt=0, le=300, title="采样步长（秒）")


class PrometheusIncidentRequest(BaseModel):
    metric_name: str = Field("cpu_usage_percent", title="指标名称")
    service: Optional[str] = Field(None, max_length=253, title="服务标签")
    namespace: Optional[str] = Field(None, max_length=253, title="命名空间标签")
    query: Optional[str] = Field(None, min_length=1, max_length=2000, title="可选：直接指定 PromQL")
    range_seconds: Optional[int] = Field(None, ge=60, le=86400, title="历史窗口（秒），默认取配置")
    step: Optional[float] = Field(None, gt=0, le=300, title="采样步长（秒），默认取配置")


class MetricDataRequest(BaseModel):
    values: list[float] = Field(
        ..., title="历史指标数据", description="按时间顺序排列的历史观测值，建议至少提供 20 个数据点"
    )
    current_value: float = Field(
        ..., title="待检测值", description="需要判断是否异常的最新观测值"
    )


@app.get("/", tags=["系统"], summary="获取服务信息", description="返回服务名称、版本和四个协作 Agent 的信息。")
async def root():
    return {
        "service": "Multi-Agent AIOps System",
        "version": "1.0.0",
        "agents": ["monitor", "rca", "heal", "change"],
        "status": "running",
        "storage": "database",
    }


@app.post(
    "/api/v1/incidents/trigger",
    tags=["故障处理"],
    summary="触发故障处理流程",
    description="依次运行监控、根因分析、自愈方案和变更审批。请求体可省略，省略时使用默认 CPU 告警演示。",
    response_description="故障处理结果与各节点执行状态",
)
async def trigger_incident(request: TriggerRequest | None = None):
    """触发一次完整的故障处理工作流，并持久化结果。"""
    if not orchestrator or not incident_repository:
        raise HTTPException(status_code=503, detail="Service not initialized")

    metadata = {}
    if request and request.metric_name:
        metadata["metric_data"] = {
            "metric_name": request.metric_name,
            "value": request.metric_value,
            "service": request.target_service or "unknown",
            "labels": request.labels or {},
        }

    return await _run_and_save(metadata)


async def _run_and_save(metadata: dict[str, Any]):
    if not orchestrator or not incident_repository:
        raise HTTPException(status_code=503, detail="Service not initialized")
    state = await orchestrator.run(metadata=metadata)
    workflow = orchestrator.get_workflow_status(state.incident_id)
    # 并发请求共享事件总线，必须按 correlation_id 过滤，不能使用列表切片。
    new_events = [
        item for item in event_bus.get_event_log()
        if item.get("event", {}).get("correlation_id") == state.incident_id
    ]

    result = {
        "incident_id": state.incident_id,
        "status": state.status,
        "alert": _serialize_alert(state),
        "rca": _serialize_rca(state),
        "heal": _serialize_heal(state),
        "change": _serialize_change(state),
        "workflow": workflow,
        "created_at": state.created_at.isoformat(),
        "updated_at": state.updated_at.isoformat(),
    }

    try:
        await asyncio.to_thread(
            incident_repository.save, state, result, workflow, new_events
        )
    except IncidentConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return result


@app.post(
    "/api/v1/prometheus/query_range",
    tags=["监控接入"],
    summary="查询 Prometheus 时间序列",
    description="执行 PromQL 范围查询并返回标准化时间序列；NaN、Inf 和格式错误的样本会被跳过并计数。",
    response_description="标准化指标序列与跳过的样本数",
)
async def query_prometheus_range(request: PrometheusQueryRequest):
    if not prometheus_client:
        raise HTTPException(status_code=503, detail="Prometheus adapter is disabled")
    try:
        result = await prometheus_client.query_range(
            request.query, request.start, request.end, request.step
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except PrometheusError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {
        "result_type": result.result_type,
        "skipped_samples": result.skipped_samples,
        "series": [
            {
                "labels": item.labels,
                "samples": [
                    {
                        "timestamp": sample.timestamp.isoformat() if sample.timestamp else None,
                        "value": sample.value,
                    }
                    for sample in item.samples
                ],
            }
            for item in result.series
        ],
    }


@app.post(
    "/api/v1/incidents/from-prometheus",
    tags=["故障处理"],
    summary="从 Prometheus 指标触发故障处理",
    description="按服务和命名空间构建 PromQL，使用历史范围计算基线；查询失败不会回退到演示告警。",
)
async def trigger_from_prometheus(request: PrometheusIncidentRequest):
    if not prometheus_client:
        raise HTTPException(status_code=503, detail="Prometheus adapter is disabled")
    end = datetime.now(timezone.utc)
    try:
        promql = request.query or build_query(
            request.metric_name,
            request.service,
            request.namespace,
            settings.prometheus_query_template,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    spec = {
        "metric_name": request.metric_name,
        "service": request.service,
        "namespace": request.namespace,
        "query": promql,
        "start": end - timedelta(
            seconds=request.range_seconds or settings.prometheus_range_seconds
        ),
        "end": end,
        "step": request.step or settings.prometheus_step_seconds,
    }
    return await _run_and_save({"prometheus_query": spec})


@app.post(
    "/api/v1/workflow-tasks",
    tags=["故障处理"],
    status_code=status.HTTP_202_ACCEPTED,
    summary="提交异步故障处理任务",
    description="任务与检查点持久化后立即返回；由后台 Worker 抢占执行，崩溃后可在租约过期时重领。",
)
async def submit_workflow_task(request: AsyncTriggerRequest | None = None):
    if not workflow_repository:
        raise HTTPException(status_code=503, detail="Worker storage not initialized")
    metadata = {}
    if request and request.metric_name:
        metadata["metric_data"] = {
            "metric_name": request.metric_name,
            "value": request.metric_value,
            "service": request.target_service or "unknown",
            "labels": request.labels or {},
        }
    state = IncidentState(metadata=metadata)
    try:
        task = await asyncio.to_thread(
            workflow_repository.enqueue,
            state,
            request.max_attempts if request else 3,
        )
    except WorkflowConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return task


@app.get(
    "/api/v1/workflow-tasks/{task_id}",
    tags=["故障处理"],
    summary="查询异步任务状态",
    description="查询 pending、running、completed 或 failed 状态，以及尝试次数和最终结果。",
    responses={404: {"description": "任务不存在"}},
)
async def get_workflow_task(task_id: str):
    if not workflow_repository:
        raise HTTPException(status_code=503, detail="Worker storage not initialized")
    task = await asyncio.to_thread(workflow_repository.get, task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Workflow task not found")
    return task


@app.get(
    "/api/v1/incidents",
    tags=["故障处理"],
    summary="查询故障处理历史",
    description="从数据库读取已处理的故障，按创建时间倒序返回；服务重启后记录仍然保留。",
    response_description="故障总数与最近的故障记录",
)
async def list_incidents(
    limit: int = Query(50, ge=1, le=100, description="每页记录数，默认 50，最大 100"),
    offset: int = Query(0, ge=0, description="分页偏移量，默认 0"),
):
    """查看事件处理历史。"""
    if not incident_repository:
        raise HTTPException(status_code=503, detail="Database not initialized")
    incidents, total = await asyncio.gather(
        asyncio.to_thread(incident_repository.list_results, limit, offset),
        asyncio.to_thread(incident_repository.count),
    )
    return {"total": total, "incidents": incidents}


@app.get(
    "/api/v1/incidents/{incident_id}",
    tags=["故障处理"],
    summary="查询单个故障详情",
    description="根据故障编号查询告警、根因、修复方案和审批结果。",
    responses={404: {"description": "未找到该故障编号"}},
    response_description="指定故障的完整处理结果",
)
async def get_incident(incident_id: str):
    """从数据库查看单个事件详情。"""
    if not incident_repository:
        raise HTTPException(status_code=503, detail="Database not initialized")
    try:
        return await asyncio.to_thread(incident_repository.get_result, incident_id)
    except IncidentNotFoundError as exc:
        raise HTTPException(status_code=404, detail="Incident not found") from exc


@app.get(
    "/api/v1/incidents/{incident_id}/timeline",
    tags=["故障处理"],
    summary="查询故障事件时间线",
    description="按时间顺序返回告警、根因、修复、审批和工作流完成事件。",
    responses={404: {"description": "未找到该故障编号"}},
)
async def get_incident_timeline(incident_id: str):
    if not incident_repository:
        raise HTTPException(status_code=503, detail="Database not initialized")
    try:
        events = await asyncio.to_thread(incident_repository.list_timeline, incident_id)
    except IncidentNotFoundError as exc:
        raise HTTPException(status_code=404, detail="Incident not found") from exc
    return {"incident_id": incident_id, "total": len(events), "events": events}


@app.get(
    "/api/v1/topology",
    tags=["服务拓扑"],
    summary="查询服务拓扑",
    description="返回演示知识图谱中的服务、节点和依赖关系概览。",
    response_description="服务拓扑概览",
)
async def get_topology():
    """查看知识图谱服务拓扑"""
    if not knowledge_graph:
        raise HTTPException(status_code=503, detail="Knowledge graph not initialized")

    return knowledge_graph.get_topology_summary()


@app.get(
    "/api/v1/topology/{service}/dependencies",
    tags=["服务拓扑"],
    summary="查询服务依赖与影响范围",
    description="返回目标服务的直接依赖、依赖它的服务、影响评分和依赖路径。",
    response_description="服务依赖详情与故障影响范围",
)
async def get_service_dependencies(service: str):
    """查看某服务的依赖链"""
    if not knowledge_graph:
        raise HTTPException(status_code=503, detail="Knowledge graph not initialized")

    deps = knowledge_graph.get_dependencies(service)
    dependents = knowledge_graph.get_dependents(service)
    impact = knowledge_graph.compute_impact_score(service)
    paths = knowledge_graph.bfs_trace(service)

    return {
        "service": service,
        "direct_dependencies": deps,
        "depended_by": dependents,
        "impact_score": round(impact, 3),
        "dependency_paths": paths[:10],
    }


@app.post(
    "/api/v1/anomaly/detect",
    tags=["异常检测"],
    summary="检测指标异常",
    description="联合使用 3-Sigma、EWMA 和 Isolation Forest 三种算法，至少两种算法判为异常时才判定为异常。",
    response_description="异常判定、综合得分与各算法结果",
)
async def detect_anomaly(request: MetricDataRequest):
    """运行异常检测 Demo"""
    detector = EnsembleDetector(
        min_votes=settings.anomaly_min_votes,
        sigma_threshold=settings.anomaly_sigma_threshold,
        ewma_alpha=settings.anomaly_ewma_alpha,
        ewma_threshold=settings.anomaly_ewma_threshold,
    )
    is_anomaly, score, results = detector.detect(request.values, request.current_value)

    return {
        "is_anomaly": is_anomaly,
        "score": score,
        "current_value": request.current_value,
        "algorithm_results": [
            {
                "algorithm": r.algorithm,
                "is_anomaly": r.is_anomaly,
                "score": r.score,
                "expected_value": r.expected_value,
                "detail": r.detail,
            }
            for r in results
        ],
    }


@app.get(
    "/api/v1/anomaly/demo",
    tags=["异常检测"],
    summary="运行异常检测演示",
    description="自动生成包含异常点的指标数据，并返回算法检测到的异常列表。",
    response_description="演示数据总量与检测结果",
)
async def anomaly_detection_demo():
    """异常检测演示：自动生成数据并检测"""
    values, labels = generate_demo_metrics(200, inject_anomaly=True)

    detector = EnsembleDetector(
        min_votes=settings.anomaly_min_votes,
        sigma_threshold=settings.anomaly_sigma_threshold,
        ewma_alpha=settings.anomaly_ewma_alpha,
        ewma_threshold=settings.anomaly_ewma_threshold,
    )
    anomalies_found = []

    for i in range(50, len(values)):
        history = values[:i]
        current = values[i]
        is_anomaly, score, _ = detector.detect(history, current)
        if is_anomaly:
            anomalies_found.append({
                "index": i,
                "value": round(current, 2),
                "score": round(score, 3),
                "actual_anomaly": labels[i] == 1.0,
            })

    return {
        "total_points": len(values),
        "anomalies_detected": len(anomalies_found),
        "anomalies": anomalies_found,
    }


@app.get(
    "/api/v1/agents/status",
    tags=["Agent 状态"],
    summary="查询 Agent 工作流状态",
    description="返回指定故障的工作流节点状态；不传故障编号时返回最近一次运行状态。",
    response_description="工作流节点与事件统计",
)
async def get_agent_status(
    incident_id: Optional[str] = Query(None, description="故障编号；用于并发场景下精确查询"),
):
    """按 Incident 查看 Agent 状态。"""
    return {
        "incident_id": incident_id,
        "workflow_nodes": orchestrator.get_workflow_status(incident_id) if orchestrator else [],
        "event_log_size": len(event_bus.get_event_log()) if hasattr(event_bus, "get_event_log") else 0,
    }


@app.get(
    "/api/v1/outbox/status",
    tags=["系统"],
    summary="查询 Outbox 发布状态",
    description="返回待发布、发布中、已发布和投递失败的事件数量，用于检查事件积压。",
)
async def get_outbox_status():
    if not outbox_repository:
        raise HTTPException(status_code=503, detail="Outbox not initialized")
    return await asyncio.to_thread(outbox_repository.summary)


@app.get(
    "/health",
    tags=["系统"],
    summary="健康检查",
    description="用于判断服务是否正常运行，返回当前健康状态和 UTC 时间。",
    response_description="服务健康状态",
)
async def health_check():
    database_healthy = False
    if incident_repository:
        try:
            database_healthy = await asyncio.to_thread(incident_repository.health_check)
        except Exception:
            logger.exception("数据库健康检查失败")
    return {
        "status": "healthy" if database_healthy else "degraded",
        "database": "up" if database_healthy else "down",
        "timestamp": datetime.utcnow().isoformat(),
    }


def _serialize_alert(state: IncidentState) -> Optional[dict]:
    if not state.alert_event:
        return None
    return {
        "name": state.alert_event.alert_name,
        "severity": state.alert_event.severity.value,
        "service": state.alert_event.target_service,
        "metric": state.alert_event.metric_name,
        "value": state.alert_event.metric_value,
    }


def _serialize_rca(state: IncidentState) -> Optional[dict]:
    if not state.rca_event:
        return None
    return {
        "root_cause": state.rca_event.root_cause,
        "confidence": state.rca_event.confidence,
        "affected_services": state.rca_event.affected_services[:5],
        "suggested_actions": state.rca_event.suggested_actions,
    }


def _serialize_heal(state: IncidentState) -> Optional[dict]:
    if not state.heal_event:
        return None
    return {
        "action": state.heal_event.action_type,
        "level": state.heal_event.heal_level.value,
        "blast_radius": state.heal_event.blast_radius,
        "dry_run": state.heal_event.dry_run_result,
        "result": state.heal_event.execution_result,
    }


def _serialize_change(state: IncidentState) -> Optional[dict]:
    if not state.change_event:
        return None
    return {
        "status": state.change_event.approval_status,
        "risk_score": state.change_event.risk_score,
        "approver": state.change_event.approver,
        "reason": state.change_event.reason,
    }

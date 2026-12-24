"""AIOps 多 Agent 系统全局配置"""

from pathlib import Path
from typing import Literal, Optional

from pydantic import Field
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    app_name: str = "Multi-Agent AIOps"
    debug: bool = False

    # 持久化：默认使用 python/data/aiops.db；生产可切换 PostgreSQL
    database_url: str = "sqlite:///./data/aiops.db"

    # 事件总线：当前仅实现内存后端，未实现的分支应在启动时明确失败
    event_bus_backend: Literal["memory"] = "memory"

    # Kafka（预留，尚未接入主流程）
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_group_id: str = "aiops-agents"
    kafka_topics_alerts: str = "aiops.alerts"
    kafka_topics_events: str = "aiops.events"
    kafka_topics_commands: str = "aiops.commands"
    kafka_topics_audit: str = "aiops.audit"

    # Neo4j
    neo4j_uri: str = "bolt://localhost:7687"
    neo4j_user: str = "neo4j"
    neo4j_password: str = "aiops_password"

    # LLM
    openai_api_key: Optional[str] = None
    openai_model: str = "gpt-4o-mini"
    openai_base_url: Optional[str] = None

    # Prometheus：关闭时保留演示指标；开启后查询失败会显式报错，不伪造告警
    prometheus_enabled: bool = False
    prometheus_url: str = "http://localhost:9090"
    prometheus_timeout_seconds: float = Field(default=5.0, gt=0, le=60)
    prometheus_max_retries: int = Field(default=2, ge=0, le=5)
    prometheus_query_template: str = (
        '{metric_name="' + '{metric_name}' + '"'
        + '{service_selector}' + '{namespace_selector}' + '}'
    )
    prometheus_range_seconds: int = Field(default=600, ge=60, le=86400)
    prometheus_step_seconds: float = Field(default=15.0, gt=0, le=300)

    # 异常检测配置
    anomaly_min_votes: int = Field(default=2, ge=1, le=3)
    anomaly_sigma_threshold: float = Field(default=3.0, gt=0)
    anomaly_ewma_alpha: float = Field(default=0.3, gt=0, le=1)
    anomaly_ewma_threshold: float = Field(default=3.0, gt=0)

    # 工作流配置
    workflow_default_max_retries: int = Field(default=3, ge=0, le=10)
    rca_min_confidence: float = Field(default=0.3, ge=0, le=1)

    # Worker：租约必须大于心跳间隔；任务崩溃后等待租约过期再重领
    worker_enabled: bool = True
    worker_poll_interval: float = Field(default=1.0, gt=0, le=60)
    worker_lease_seconds: int = Field(default=30, ge=3, le=300)
    worker_max_attempts: int = Field(default=3, ge=1, le=10)

    # Outbox：与业务事务同库，独立轮询发布；至少一次投递由消费端按 event_id 幂等
    outbox_enabled: bool = True
    outbox_poll_interval: float = Field(default=0.2, gt=0, le=60)
    outbox_lease_seconds: int = Field(default=30, ge=3, le=300)
    outbox_max_attempts: int = Field(default=5, ge=1, le=20)

    # Agent 配置
    monitor_check_interval: int = Field(default=30, gt=0)
    rca_max_depth: int = Field(default=5, gt=0)
    heal_dry_run: bool = True
    heal_max_retries: int = Field(default=3, ge=0, le=10)
    change_auto_approve_threshold: float = Field(default=0.3, ge=0, le=1)

    # 安全护栏
    circuit_breaker_threshold: int = Field(default=5, gt=0)
    circuit_breaker_timeout: int = Field(default=60, gt=0)
    rate_limit_per_minute: int = Field(default=30, gt=0)
    blast_radius_max_percent: float = Field(default=0.2, ge=0, le=1)

    model_config = {
        "env_prefix": "AIOPS_",
        "env_file": Path(__file__).resolve().parents[1] / ".env",
        "extra": "ignore",
    }

    @property
    def prometheus_retry_backoff_seconds(self) -> float:
        return min(1.0, self.prometheus_timeout_seconds / 5)


settings = Settings()

# 多 Agent 智能运维系统：从原型到可交付项目的开发与实施方案

> 版本：v1.1  
> 日期：2026-12-22  
> 适用对象：项目负责人、后端开发、SRE、测试与面试项目深化学习者  
> 文档目标：把当前“可运行的四 Agent 原型”变成“可部署、可验证、可审计、可试点”的完整项目

---

## 1. 一句话结论

这个项目已经具备清晰的业务闭环，但还不能称为“完成的项目”。下一步最重要的不是继续增加语言版本或堆叠大模型，而是把一条真实故障处理链做通：

> 真实告警进入 → 可靠去重与根因分析 → 生成受控修复计划 → 策略审批 → 安全执行 → 恢复验证 → 审计与复盘

推荐采用：

- **Python**：异常检测、时序预测、根因分析、LLM 推理与修复计划生成；
- **Java**：运维平台后台、故障管理、审批流、权限、审计与 CMDB 集成；
- **Go**：Kubernetes 执行器、Agent 接入、消息消费与并发任务调度；
- **PostgreSQL**：故障、分析结果、审批、Playbook、拓扑与审计持久化；
- **Redis**：缓存、限流和短期协作状态，按需引入；
- **React**：统一管理界面；
- **Prometheus + OpenTelemetry**：指标、日志、链路与告警；
- **Kafka、Neo4j、向量库、LLM**：在真实需求出现后扩展，不阻塞第一版交付。

![目标架构](assets/target-architecture.svg)

---

## 2. 先定义什么叫“项目完成”

“代码能跑”不等于“项目完成”。建议把完成标准分成四个等级。

| 等级 | 名称    | 判断标准                        |
| -- | ----- | --------------------------- |
| L1 | 演示原型  | 本地能启动，能跑通模拟告警和四个 Agent      |
| L2 | 工程闭环  | 数据可持久化，异常可恢复，接口有测试，部署可重复    |
| L3 | 试点可用  | 能接入真实监控，审批和执行安全，有管理界面和审计    |
| L4 | 生产可运营 | 具备高可用、权限体系、SLO、容量保障、演练和回滚预案 |

**当前项目处于 L1 与 L2 之间。** 本方案的目标是先达到 L3，再根据实际使用情况决定是否进入 L4。

### 2.1 本方案明确包含

1. 修复并巩固 Python 主流程；
2. 建立数据库、配置、测试、CI/CD 和容器化工程底座；
3. 接入 Prometheus 与告警 Webhook；
4. 将根因规则、Playbook 和审批策略配置化；
5. 实现 Java 控制平台、真实审批 API 与 Go Kubernetes 执行器；
6. 实现恢复验证、自动回滚和审计；
7. 提供事件列表、故障详情、拓扑和审批中心；
8. 完成部署文档、运维手册、测试报告和试点验收。

### 2.2 第一版明确不包含

- 不追求无人值守的全自动生产运维；
- 不支持任意自然语言直接生成并执行命令；
- 不同时维护三套同等功能的后端；
- 不默认引入 Kafka、Neo4j、ChromaDB、LangGraph；
- 不承诺未经验证的“MTTR 降低 87%”等效果数据；
- 不执行数据库删改、全量回滚等高风险动作；
- 不替代现有监控、CMDB、发布平台和权限系统。

---

## 3. 当前项目的真实状态

### 3.1 已经具备的能力

| 模块         | 当前实现                                    | 评价                        |
| ---------- | --------------------------------------- | ------------------------- |
| Python API | FastAPI，提供故障触发、历史、拓扑、异常检测、Agent 状态和健康检查 | 可作为 MVP 接口基础              |
| 工作流        | 手写状态机，支持条件路由、重试和内存检查点                   | 业务表达清晰，但可靠性不足             |
| 监控         | 3-Sigma、EWMA、Isolation Forest 投票        | 可用于演示与基线算法                |
| 根因分析       | 依赖拓扑、近期变更、规则化候选和置信度                     | 可作为规则引擎起点                 |
| 自愈         | Playbook 匹配、dry-run、风险分级                | 执行仍是模拟                    |
| 审批         | 风险评分与自动审批演示                             | 缺少真实人工审批和权限               |
| 接口文档       | 中文 Swagger UI，资源已本地化                    | 体验良好                      |
| 三语言版本      | Python、Java、Go 各有实现                     | Python 最完整，Java/Go 为简化对照版 |

### 3.2 关键差距

| 差距           | 当前代码事实                                | 直接风险           | 优先级   |
| ------------ | ------------------------------------- | -------------- | ----- |
| 无业务持久化       | 故障历史和检查点保存在内存                         | 重启后数据丢失，无法审计   | P0    |
| 编排器状态串用      | 节点状态与重试计数属于共享 Orchestrator 实例         | 并发事件会互相污染      | P0    |
| 检查点不可恢复      | 只有 `_checkpoints` 字典，没有恢复入口           | 重启后无法继续处理      | P0    |
| 配置未真正生效      | `settings.py` 存在，但主流程大量使用默认值          | 环境切换困难，安全策略难落地 | P0    |
| 事件总线默认内存     | Kafka 封装未进入默认主流程                      | 多进程协作与可靠性不足    | P0/P1 |
| Kafka 可靠性不完整 | 消费者失败直接进 DLQ，缺少重试与偏移提交策略              | 消息可能重复或异常处理不当  | P1    |
| 测试基本为空       | `python/tests` 只有 `__init__.py`       | 无法保证回归质量       | P0    |
| 无真实监控接入      | 依赖手动触发和模拟数据                           | 无法证明实际价值       | P1    |
| 无真实审批        | 自动评分后直接给出结果                           | 无法满足安全与合规要求    | P1    |
| 无真实执行        | 不调用 Kubernetes API                    | 自愈只停留在方案层      | P1    |
| 无恢复验证        | 审批后直接标记 resolved                      | 可能误报修复成功       | P1    |
| 无管理界面        | 只有 Swagger 文档                         | 运维人员使用成本高      | P2    |
| 文档承诺过度       | 文档中的 LangGraph、Neo4j、Kafka 等描述超过实际主流程 | 面试或验收时容易被追问    | P0    |

### 3.3 对现有文档的修正原则

后续应坚持三条：

1. **区分“已实现、实验中、规划中”三种状态；**
2. **所有性能收益必须通过基线实验获得，不写无数据支撑的结论；**
3. **README 描述当前可运行能力，架构文档描述目标能力，两者不要混写。**

---

## 4. 总体实施策略

### 4.1 推荐策略：三语言分层，但按垂直切片逐步落地

目标架构保留三语言分工，但第一版不拆成大量微服务，也不三套同时重写。建议采用以下结构：

- **Java 控制平台**：接收请求、鉴权、故障管理、审批流、审计、CMDB 与服务目录；
- **Python 决策服务**：异常检测、根因分析、LLM 推理与修复计划生成；
- **Python Worker（过渡期）**：先复用现有编排器跑通闭环，后续逐步将控制权交给 Java；
- **Go Executor**：唯一允许操作 Kubernetes 的执行组件，同时承担 Agent 接入与任务调度；
- **PostgreSQL**：保存业务状态、分析结果和待执行任务；
- **Web 前端**：面向运维人员的操作界面，只访问 Java 控制平台。

这样做的原因是：

- 保留 Java 在企业后台、权限、审批和审计方面的工程优势；
- 保留 Python 在算法、模型和 LLM 方面的生态优势；
- 保留 Go 在 Kubernetes、并发和云原生执行方面的优势；
- 通过“先 Python 跑通，再 Java 接管控制面”的顺序，避免三套后端同时开发。

### 4.2 为什么保留三语言，但不三套同时重写

需要区分“三套完整后端”和“三语言分层协作”：

- **三套完整后端**：Python、Java、Go 都实现故障、审批、拓扑、历史和界面业务。这样会重复建设，不推荐。
- **三语言分层协作**：每门语言只负责自己擅长的层，通过版本化 API 和事件协作。这是目标架构，推荐保留。

| 语言     | 目标定位   | 数据与职责边界                                 | 落地顺序         |
| ------ | ------ | --------------------------------------- | ------------ |
| Python | 决策服务   | 指标、异常结果、根因候选、证据链、修复计划、LLM 建议            | 第一阶段优先完善     |
| Java   | 控制平台   | 用户、角色、故障主档、审批、审计、服务目录、CMDB、对外 API       | 第二阶段接入并接管控制面 |
| Go     | 执行与接入层 | Kubernetes 执行、Agent 注册、消息消费、并发任务调度、执行回执 | 与控制平台并行开发    |

**关键原则：Java 不是被抛弃，而是作为生产控制平台保留；Python 不再长期承担全部后台业务，而是回归决策服务。** 现有 Python API 在过渡期继续使用，随后由 Java 接管对外接口、审批和审计，避免维护两套业务事实来源。

### 4.3 技术选型原则

| 需求    | 第一版选择                                      | 何时升级                            |
| ----- | ------------------------------------------ | ------------------------------- |
| 业务数据库 | PostgreSQL                                 | 默认直接使用                          |
| 缓存与限流 | Redis                                      | 多实例或高并发时必需                      |
| 异步任务  | PostgreSQL 任务表 + Worker                    | 吞吐量或复杂度上升后引入 Kafka              |
| 拓扑存储  | PostgreSQL 关系表 + 递归查询                      | 图查询成为瓶颈后再考虑 Neo4j               |
| 工作流   | 过渡期由 Python Worker 执行，目标由 Java 控制平台管理状态与审批 | 分支复杂后再评估 LangGraph 或 Java 状态机框架 |
| 异常检测  | 现有统计算法 + 规则配置                              | 有标注数据后增加模型                      |
| LLM   | 默认关闭                                       | 需要日志摘要、案例检索时再引入                 |
| 部署    | Docker Compose 开发，Kubernetes 试点            | 多环境、多集群时完善 Helm                 |

### 4.4 三语言落地顺序

1. **Python 先跑通垂直切片**：复用现有代码，完成真实告警、RCA、持久化和测试；
2. **Java 接管控制面**：新增故障主档、审批、权限、审计和对外 API，通过内部 API 调用 Python；
3. **Go 接入执行层**：只接收 Java 控制平台签名后的执行请求，操作 Kubernetes；
4. **平滑切换流量**：Web 与外部调用逐步从 Python API 切换到 Java API；
5. **Python 收敛为决策服务**：保留算法、RCA、LLM 和内部决策接口，不再维护重复的审批与审计业务。

这样可以保留三语言架构的价值，又不会在项目初期同时维护三套完整后端。

---

## 5. 目标架构与模块职责

### 5.1 架构分层

#### 数据与接入层

负责把外部信号转换为系统内部标准告警：

- Prometheus HTTP API 查询；
- Alertmanager Webhook；
- 手动触发接口；
- 服务拓扑导入；
- 发布系统变更记录；
- 后续扩展日志、链路和 CMDB。

#### Java 控制平台层

负责“管理整个过程”：

- 对外 REST API 与 Web 前端入口；
- 用户、角色、权限与 SSO；
- 故障主档、状态查询与时间线；
- 审批流、审批记录与通知；
- 审计日志与服务目录；
- CMDB、发布系统和外部业务系统集成；
- 调用 Python 决策服务与 Go 执行器。

Java 是生产环境的控制面与业务事实来源，不再只是对照示例。

#### Python 决策服务层

负责“判断应该做什么”：

- Monitor Agent：异常识别、去重、告警关联、严重度评估；
- RCA Agent：依赖分析、变更关联、规则匹配、证据链；
- Heal Agent：Playbook 选择、影响评估、执行计划生成；
- Change Agent：生成风险评级与审批建议，最终审批由 Java 控制平台执行；
- Orchestrator：过渡期由 Python Worker 推进状态机，目标由 Java 控制平台管理故障状态、重试、超时、恢复与升级。

#### 知识与策略层

负责把经验从代码中抽离：

- 服务与依赖关系；
- 故障模式与规则；
- Playbook 与版本；
- 风险等级与审批矩阵；
- 历史故障与复盘记录。

#### 执行与反馈层

负责“安全地把事情做完”：

- Go 执行器接收签名执行请求；
- 校验目标、动作、命名空间和参数；
- 调用 Kubernetes API；
- 返回执行回执；
- 触发健康检查和指标复核；
- 验证失败时执行回滚或升级人工。

![故障处理闭环](assets/incident-workflow.svg)

### 5.2 四个 Agent 的边界

| Agent   | 输入               | 输出          | 不应做的事   |
| ------- | ---------------- | ----------- | ------- |
| Monitor | 指标、Webhook、历史基线  | 标准告警或“正常”结论 | 不执行修复   |
| RCA     | 告警、拓扑、变更、历史案例    | 根因候选、证据、置信度 | 不直接操作集群 |
| Heal    | 根因、Playbook、风险信息 | 修复计划与执行请求   | 不绕过审批   |
| Change  | 修复计划、策略、用户权限     | 批准、拒绝或升级人工  | 不伪造审批人  |

### 5.3 编排器必须满足的约束

1. 每个 `incident_id` 拥有独立状态，不使用全局节点状态；
2. 节点执行前写入 `running`，执行后写入结果；
3. 每个节点有超时、最大重试次数和退避策略；
4. 检查点保存到数据库，服务重启后可恢复；
5. 同一事件的重复投递必须幂等；
6. 低置信度进入人工分析，不强行修复；
7. 审批等待不能长期占用 Worker；
8. 所有失败最终进入 `failed` 或 `escalated`，不能静默消失；
9. 过渡期允许 Python 编排，但 Java 接管后，故障主状态与审批必须以 Java 为准，避免双写冲突。

---

## 6. 核心领域模型与状态机

### 6.1 核心实体

| 实体                | 关键字段                                                     | 说明       |
| ----------------- | -------------------------------------------------------- | -------- |
| Incident          | id、status、severity、service_id、created_at、updated_at      | 一次故障主体   |
| Alert             | incident_id、fingerprint、payload、source、received_at       | 原始与标准化告警 |
| RCAResult         | incident_id、root_cause_type、confidence、evidence          | 根因分析结果   |
| HealPlan          | incident_id、playbook_id、version、risk_level、target、params | 修复计划     |
| Approval          | plan_id、status、approver、reason、decided_at                | 审批记录     |
| Execution         | plan_id、idempotency_key、status、output、exit_code          | 执行回执     |
| Verification      | execution_id、checks、status、observed_at                   | 恢复验证     |
| AuditEvent        | actor、action、resource、before、after、timestamp             | 审计事件     |
| Service           | id、name、namespace、tier、criticality                       | 服务目录     |
| ServiceDependency | source_service_id、target_service_id                      | 依赖关系     |
| Playbook          | key、version、action_type、schema、risk_level、enabled        | 受控修复模板   |

### 6.2 故障状态机

```mermaid
stateDiagram-v2
    [*] --> open
    open --> detecting
    detecting --> analyzing: 确认真实异常
    detecting --> resolved: 正常或重复告警
    analyzing --> awaiting_approval: 存在安全修复计划
    analyzing --> escalated: 根因不明或置信度低
    awaiting_approval --> executing: 自动或人工批准
    awaiting_approval --> rejected: 拒绝
    executing --> verifying
    executing --> failed: 执行失败
    verifying --> resolved: 验证通过
    verifying --> rolling_back: 验证失败
    rolling_back --> failed: 回滚完成但未恢复
    rolling_back --> escalated: 回滚失败
    rejected --> [*]
    resolved --> [*]
    failed --> [*]
    escalated --> [*]
```

### 6.3 幂等与并发控制

建议至少定义三类幂等键：

- `alert_fingerprint + time_window`：告警去重；
- `incident_id + node_name + attempt`：节点执行去重；
- `plan_id + action_version`：修复动作去重。

数据库层使用唯一约束兜底，不能只依赖内存集合。执行请求必须携带：

```json
{
  "schema_version": "1.0",
  "execution_id": "uuid",
  "incident_id": "uuid",
  "plan_id": "uuid",
  "idempotency_key": "plan-123:restart:v1",
  "action": "restart_deployment",
  "target": {
    "cluster": "demo",
    "namespace": "production",
    "service": "order-service"
  },
  "parameters": {},
  "timeout_seconds": 60
}
```

---

## 7. API 设计

目标架构中，对外 API 由 **Java 控制平台**统一提供；Python 决策服务与 Go 执行器使用内部 API，不直接暴露给前端。过渡期保留 Python 接口，迁移时通过 API 网关或路由逐步切换。

### 7.1 保留现有接口

为兼容当前 Demo，保留：

- `GET /health`
- `GET /api/v1/incidents/trigger`
- `GET /api/v1/incidents`
- `GET /api/v1/incidents/{incident_id}`
- `GET /api/v1/topology`
- `GET /api/v1/anomaly/detect`
- `GET /api/v1/agents/status`

现有接口可以继续作为演示入口，但生产环境应使用下面新增的受控接口。

### 7.2 新增生产接口

| 方法   | 路径                                | 用途          |
| ---- | --------------------------------- | ----------- |
| POST | `/api/v1/webhooks/alerts`         | 接收标准化告警     |
| GET  | `/api/v1/incidents`               | 分页、筛选故障     |
| POST | `/api/v1/incidents/{id}/retry`    | 重试失败节点      |
| POST | `/api/v1/incidents/{id}/escalate` | 升级人工        |
| GET  | `/api/v1/incidents/{id}/timeline` | 查询事件时间线     |
| GET  | `/api/v1/approvals`               | 查询待审批列表     |
| POST | `/api/v1/approvals/{id}/decision` | 批准或拒绝       |
| GET  | `/api/v1/playbooks`               | 查询 Playbook |
| POST | `/api/v1/playbooks`               | 创建 Playbook |
| POST | `/api/v1/playbooks/{id}/validate` | 校验参数与目标     |
| GET  | `/api/v1/services`                | 查询服务目录      |
| POST | `/api/v1/services/import`         | 导入服务拓扑      |
| GET  | `/api/v1/metrics/summary`         | 查询运行指标      |

### 7.3 API 统一规范

- 使用 OpenAPI 3.1 描述接口；
- 所有错误返回统一结构：`code`、`message`、`details`、`trace_id`；
- 所有写接口支持请求追踪 ID；
- 列表接口统一分页、排序和过滤参数；
- 审批、执行和重试接口必须记录审计；
- 对重复请求返回已有执行结果，而不是重复执行；
- 为兼容旧字段保留映射，新代码优先使用明确名称。

---

## 8. 各模块具体改造方案

### 8.1 配置与密钥

**目标**：所有环境差异通过配置注入，不散落在代码中。

改造点：

1. 让 `config/settings.py` 真正被 API、Worker、Agent 使用；
2. 按环境拆分配置：`local`、`test`、`staging`、`production`；
3. 数据库密码、Kubernetes Token、LLM Key 只从密钥管理系统读取；
4. 启动时校验必需配置，缺失则快速失败；
5. 为风险策略提供显式开关，默认启用 dry-run。

建议配置分组：

```text
app.env
database.url
redis.url
event_bus.mode = database | memory | kafka
prometheus.url
executor.base_url
executor.auth_mode = mtls | hmac
policy.auto_heal_enabled
policy.max_blast_radius
policy.allowed_namespaces
audit.enabled
```


### 8.2 数据持久化

**目标**：故障、审批、执行和审计在重启后不丢失。

实施步骤：

1. 引入 SQLAlchemy 与 Alembic；
2. 建立 `incidents`、`alerts`、`rca_results`、`heal_plans`、`approvals`、`executions`、`verifications`、`audit_events` 等表；
3. 将 `incident_history` 改为数据库查询；
4. 为 Orchestrator 提供 `IncidentRepository`；
5. 每次状态变化同时写入 `incident_events` 时间线；
6. 为关键查询建立索引：状态、服务、指纹、创建时间。

验收标准：

- 重启 API 与 Worker 后，故障历史和审批记录仍存在；
- 服务在任意节点中断后，可从最后一个检查点继续；
- 同一事件重复投递不会生成两条故障。

### 8.3 工作流可靠性

**目标**：从“单进程循环”升级为“可恢复任务执行”。

建议流程：

1. API 创建 Incident 和待执行任务；
2. Worker 通过数据库抢占任务；
3. Worker 加载 Incident 最新状态；
4. 执行当前节点并保存结果；
5. 成功则创建下一节点任务；
6. 失败则按策略重试、延迟或升级；
7. 审批等待时释放 Worker，不占用执行槽位。

需要补齐：

- 节点超时；
- 指数退避；
- 最大尝试次数；
- 任务租约与心跳；
- 崩溃恢复；
- 死信与人工重放；
- 每个 Incident 独立的工作流状态。

### 8.4 事件通信

第一版建议采用 **Transactional Outbox + Worker**：

1. 在同一个数据库事务中写入业务状态和 Outbox 事件；
2. Worker 发布 Outbox 事件；
3. 消费端按事件 ID 幂等处理；
4. 发布失败可重试。

后续需要 Kafka 时，保留现有 `EventBus` 抽象，但先完成：

- 事件 Schema 与版本；
- 消费重试；
- DLQ 格式；
- 偏移提交；
- 顺序与分区键；
- 消息重复测试。

### 8.5 监控与告警接入

**目标**：系统能处理真实监控信号，而不只是手动 Demo。

Prometheus 适配器：

- 配置指标查询表达式；
- 按服务和命名空间拉取数据；
- 计算基线、动态阈值和异常分数；
- 将异常转换为标准告警；
- 对恢复事件进行闭环。

Alertmanager 适配器：

- 接收 firing 与 resolved；
- 标准化 labels、annotations、时间戳；
- 计算指纹；
- 在同一时间窗内去重；
- 关联同一根因的告警。

告警收敛规则：

- 相同服务、相同指标、相同窗口合并；
- 下游级联告警关联到上游候选；
- 维护期间抑制；
- 低优先级告警批量通知；
- 每条收敛决策保留理由。

### 8.6 根因分析升级

**目标**：从“两个写死结论”升级为“可配置、可解释的候选评估”。

实施方式：

1. 定义故障模式：部署退化、流量激增、依赖超时、资源不足、配置错误、节点故障等；
2. 每种故障模式配置先验概率、证据条件和建议动作；
3. RCA 收集拓扑、变更、指标、日志和历史案例证据；
4. 计算各候选得分与校准后的置信度；
5. 输出证据链，不只输出结论；
6. 低置信度明确提示人工分析。

建议输出：

```json
{
  "root_cause_type": "deployment_regression",
  "confidence": 0.72,
  "candidates": [
    {"type": "deployment_regression", "score": 0.82},
    {"type": "traffic_spike", "score": 0.31}
  ],
  "evidence": [
    {"source": "change", "summary": "10 分钟前发生发布"},
    {"source": "metric", "summary": "CPU 与 P95 延迟同时上升"}
  ],
  "recommended_next_step": "human_review"
}
```

### 8.7 Playbook 与安全执行

**目标**：只执行预定义、可验证、可回滚的动作。

第一批允许的动作：

- 重启单个 Deployment；
- 在限定范围内扩容；
- 应用预先审核的限流配置；
- 回滚到指定历史版本；
- 恢复 Service 或 ConfigMap 的已知良好版本。

明确禁止：

- 执行任意 Shell 命令；
- 删除命名空间；
- 修改数据库数据；
- 全集群回滚；
- 未经审批跨命名空间操作。

Go 执行器职责：

1. 验证请求签名与 Schema；
2. 校验动作白名单；
3. 校验目标命名空间与服务；
4. 检查幂等键；
5. 使用 Kubernetes 客户端执行；
6. 设置超时与并发限制；
7. 返回结构化回执；
8. 记录执行审计。

执行器不得从数据库读取任意命令并直接执行，必须接受受 Schema 约束的动作枚举。

### 8.8 审批与权限

**目标**：审批是真实业务，不是自动评分后的装饰。

审批级别：

| 等级 | 示例         | 默认策略      |
| -- | ---------- | --------- |
| L0 | 重启单副本、只读诊断 | 策略允许时自动执行 |
| L1 | 回滚、扩容、限流   | 值班工程师审批   |
| L2 | 跨服务、生产关键配置 | 负责人审批     |

权限模型：

- Viewer：只读；
- Operator：触发诊断、查看事件；
- Approver：审批 L1；
- Admin：配置 Playbook、审批 L2、管理成员；
- Auditor：只读审计。

生产环境接入 OIDC/SSO，所有审批记录操作人、时间、理由和计划版本。

### 8.9 恢复验证

**目标**：不能因为命令执行成功就认为故障恢复。

验证分三层：

1. **执行层**：API 调用成功、资源达到期望状态；
2. **健康层**：Pod Ready、探针通过、错误率恢复；
3. **业务层**：关键指标在观察窗口内持续恢复。

建议观察窗口为 3—5 分钟，可按动作类型配置。验证失败时：

- 执行预定回滚；
- 标记 `rolling_back`；
- 回滚后再次验证；
- 仍失败则升级人工；
- 保留全部指标与日志证据。

### 8.10 管理前端

第一版建议做四个页面：

1. **故障列表**：状态、服务、严重度、时间、负责人；
2. **故障详情**：时间线、证据链、修复计划、审批、执行与验证；
3. **审批中心**：待审批计划、风险信息、影响范围、批准或拒绝；
4. **服务拓扑**：服务节点、依赖边、影响范围。

技术建议：

- React + TypeScript；
- Ant Design 或同类组件库；
- 与 Java 控制平台提供的 OpenAPI 契约生成客户端；过渡期可暂时连接 Python API；
- 不直接访问 Kubernetes；
- 所有写操作走后端鉴权与审计。

---

## 9. 推荐的目标目录结构

### 9.1 目录设计原则

目标目录采用 **Monorepo 管理、按服务边界拆分、服务内部分层、Java 内部按业务模块组织** 的方式：

- 根目录按部署能力划分 `python/`、`java/`、`golang/`、`web/`，三门语言各自只承担明确职责；
- `java/` 是生产控制平台和业务事实来源，必须在目标目录中明确保留；
- Python、Go 目录名沿用仓库现状，分别为决策服务和 Kubernetes 执行器；
- Java 代码按业务模块组织，模块内部再区分接口、应用、领域和基础设施，避免所有逻辑堆进超大 Service；
- 下列树是**目标布局**，不代表所有目录和文件已经存在；标注“现有”的目录可渐进重构。

### 9.2 目标目录树

```text
multi-agent-aiops/
├── README.md                         # 现有：项目说明与快速开始
├── .gitignore
├── docs/                             # 现有目录，部分文档待补充
│   ├── project-completion-plan.md     # 现有：开发与实施方案
│   ├── architecture.md                # 现有：架构说明
│   ├── api.md                         # 规划：API 契约与错误码
│   ├── deployment.md                  # 规划：部署与回滚手册
│   ├── runbook.md                     # 规划：故障处置运行手册
│   └── test-report.md                 # 规划：测试与演练报告
├── deploy/                            # 规划：统一部署配置
│   ├── docker-compose.yml
│   ├── helm/
│   └── monitoring/
├── python/                            # 现有：决策服务，过渡期包含 Worker
│   ├── api/                           # 现有：过渡期接口，后续收敛为内部决策 API
│   ├── agents/                        # 现有：Monitor、RCA、Heal、Change
│   ├── core/                          # 现有：编排器、事件总线、知识图谱
│   ├── models/                        # 现有：事件、故障状态、时序模型
│   ├── repositories/                  # 规划：数据访问接口与实现
│   ├── services/                      # 规划：应用用例与业务协调
│   ├── adapters/                      # 规划：外部系统适配
│   │   ├── prometheus/
│   │   ├── alertmanager/
│   │   └── executor/
│   ├── workers/                       # 规划：后台任务消费
│   ├── migrations/                    # 规划：数据库迁移
│   ├── policies/                      # 规划：检测与修复策略
│   ├── tests/                         # 现有目录，测试用例待补充
│   ├── pyproject.toml                 # 规划：统一依赖与工具配置
│   └── requirements.txt               # 现有：兼容当前运行方式
├── java/                              # 现有：重构为生产控制平台
│   ├── pom.xml                        # 现有：Maven 项目配置
│   └── src/
│       ├── main/
│       │   ├── java/com/aiops/
│       │   │   ├── AiOpsApplication.java
│       │   │   ├── common/           # 配置、异常处理、通用响应
│       │   │   ├── identity/         # 用户、角色、权限、认证
│       │   │   ├── incident/         # 故障主档、状态机、时间线
│       │   │   ├── approval/         # 审批流与审批记录
│       │   │   ├── audit/            # 审计日志
│       │   │   ├── topology/         # 服务目录与依赖关系
│       │   │   ├── playbook/         # 修复策略与执行计划
│       │   │   └── integration/      # Python、Go、CMDB、发布系统适配
│       │   └── resources/
│       │       ├── application.yml
│       │       └── db/migration/     # Flyway 数据库迁移
│       └── test/java/com/aiops/       # 单元、集成与 API 测试
├── golang/                            # 现有：收敛为安全执行器
│   ├── go.mod
│   ├── cmd/executor/                  # 执行服务入口
│   └── internal/
│       ├── api/                       # 内部执行 API 与回执
│       ├── auth/                      # 请求验签与服务身份
│       ├── policy/                    # 动作白名单与目标范围校验
│       ├── kubernetes/                # Kubernetes 客户端与操作封装
│       └── scheduler/                 # 并发任务调度与幂等
├── web/                               # 规划：运维管理界面
│   ├── src/
│   └── package.json
└── .github/workflows/                 # 规划：自动化测试与交付流水线
```

### 9.3 关键边界与迁移说明

1. **Web 只访问 Java 控制平台**，不直接调用 Python 或 Go；过渡期可由路由层暂时转发到 Python API。
2. **Java 是故障、审批、权限和审计的唯一事实来源**，Python 不长期维护一套重复的后台业务。
3. **Go 只接收经过鉴权和审批门控的执行请求**，不能绕过 Java 直接对外提供任意 Kubernetes 操作能力。
4. **Python 保留现有目录并渐进重构**，优先补齐 `repositories/`、`services/`、`migrations/` 和测试，不为目录整齐一次性重写。
5. **Java 采用“模块 + 分层”布局**：每个业务模块内部再使用 `api/`、`application/`、`domain/`、`infrastructure/` 等子包；前期不必为所有模块机械创建空目录。
6. 目录结构不等于运行时隔离。是否独立部署、如何鉴权、状态由谁管理，仍以第 4、5 章的架构边界为准。

---

## 10. 安全设计

### 10.1 执行安全护栏

执行链路必须经过：

> 请求鉴权 → Schema 校验 → 动作白名单 → 目标范围检查 → 风险评级 → 审批门控 → 幂等检查 → 限流 → dry-run → 执行 → 验证 → 审计

任何一步失败都不得进入真实执行。

### 10.2 Kubernetes 最小权限

执行器 ServiceAccount 只授予必需权限：

- 只允许访问指定命名空间；
- 只允许操作指定资源类型；
- 默认禁止 Secret 读取和写入；
- 默认禁止 Exec；
- 生产执行使用独立集群或受限上下文；
- 通过 RBAC 与 NetworkPolicy 限制横向访问。

### 10.3 密钥与通信

- 不在代码、日志和前端中保存密钥；
- 执行器与平台之间使用 mTLS 或 HMAC 签名；
- 请求包含时间戳和 nonce，防止重放；
- 生产环境使用密钥管理系统；
- 审计日志追加写入，普通业务账号不可修改。

### 10.4 LLM 使用边界

如果后续引入 LLM：

- LLM 只做日志摘要、案例检索、候选解释；
- 不直接生成最终执行命令；
- 输出必须映射到预定义动作；
- 所有建议保留模型、提示版本和原始输出；
- 关键决策仍由规则、策略和审批控制。

---

## 11. 可观测性与运行指标

### 11.1 技术指标

- API 请求量、错误率、P95/P99 延迟；
- Worker 任务积压、执行时长、重试次数；
- 告警去重率、重复事件数；
- RCA 各候选命中情况；
- 审批等待时长；
- 执行成功率、验证成功率、回滚率；
- Go 执行器调用量、超时和拒绝次数。

### 11.2 业务指标

- 平均检测时间；
- 平均根因分析时间；
- 平均审批等待时间；
- 平均恢复时间；
- 自动处理覆盖率；
- 误报率与漏报率；
- 人工升级率。

### 11.3 SLO 建议

试点阶段可先设定：

- API 可用性不低于 99.5%；
- 告警接收成功率不低于 99%；
- 工作流任务不丢失；
- 执行请求不重复生效；
- 审计记录完整率 100%；
- 所有高风险动作均有审批记录。

MTTR、准确率等效果指标先采集基线，再设定改进目标。

---

## 12. 测试方案

### 12.1 单元测试

重点覆盖：

- 三种异常检测算法的边界数据；
- 告警指纹与去重窗口；
- RCA 候选评分与置信度阈值；
- Playbook 参数校验；
- 风险等级与审批路由；
- 状态机允许和禁止的转换；
- 幂等键重复请求；
- 超时与重试。

### 12.2 集成测试

- FastAPI + PostgreSQL；
- Worker 抢占任务与恢复；
- Prometheus 适配器 Mock；
- Alertmanager Webhook；
- Go 执行器与 Kubernetes Fake Client；
- 审批后执行；
- 验证失败后回滚。

### 12.3 端到端场景

| 场景           | 预期结果        |
| ------------ | ----------- |
| 正常指标         | 不生成故障或直接关闭  |
| 持续 CPU 异常    | 生成告警并进入 RCA |
| 相同告警重复发送     | 只更新同一故障     |
| RCA 置信度低     | 升级人工，不生成执行  |
| L1 审批拒绝      | 不调用执行器      |
| L0 策略允许      | 自动执行并验证     |
| 执行超时         | 标记失败并按策略重试  |
| 验证失败         | 回滚并记录       |
| Worker 执行中崩溃 | 租约过期后恢复     |
| 执行器重复收到请求    | 不重复变更资源     |

### 12.4 故障演练

在测试集群中注入：

- Pod OOM；
- CPU 压力；
- 镜像启动失败；
- 依赖服务超时；
- 节点 NotReady；
- Prometheus 短暂不可用；
- 执行器网络中断；
- 数据库主备切换。

验收重点是“系统不会造成更大故障”，而不是“所有故障都自动修复”。

---

## 13. 部署方案

### 13.1 本地开发

```bash
docker compose -f deploy/docker-compose.yml up -d
```

包含：

- Java 控制平台；
- Python 决策服务；
- Python Worker（过渡期）；
- PostgreSQL；
- Redis；
- Prometheus；
- Go Executor；
- Web 前端；
- 可选 Alertmanager。

### 13.2 测试环境

- 独立命名空间；
- 独立数据库与 Redis；
- Kubernetes 测试集群；
- 使用 Mock 或真实 Prometheus；
- 所有真实执行默认 dry-run；
- CI 自动运行单元测试和集成测试。

### 13.3 试点生产

- API 至少 2 副本；
- Worker 根据队列长度扩容；
- PostgreSQL 主备与备份；
- Redis 按需部署；
- Go Executor 限定命名空间和 RBAC；
- 通过 Ingress 暴露 Web 与 API；
- 接入统一日志、指标和告警；
- 配置资源 requests/limits；
- 配置优雅停机与迁移流程。

### 13.4 发布策略

1. 数据库迁移先行，并保持向后兼容；
2. API 与 Worker 滚动发布；
3. 执行器最后发布；
4. 发布后执行健康检查；
5. 出现异常时回滚应用版本；
6. 数据库变更使用 expand/contract 模式，避免破坏性回滚。

---

## 14. 分阶段开发计划

![开发路线图](assets/roadmap.svg)

### 阶段 0：工程底座与正确性修复

**周期**：1—2 周  
**目标**：让项目从“能演示”变成“可回归、可持久化、可恢复”。

主要任务：

1. 修正配置加载；
2. 引入 PostgreSQL、SQLAlchemy、Alembic；
3. 重构 Orchestrator 为每个 Incident 独立状态；
4. 实现数据库检查点；
5. 实现任务表与 Worker；
6. 增加 Outbox；
7. 建立 pytest 测试体系；
8. 增加 Ruff、mypy 或等价静态检查；
9. 建立 GitHub Actions 或等价 CI；
10. 编写 Dockerfile 与 Compose。

验收标准：

- 重启后历史记录不丢失；
- 两个并发故障互不污染；
- 节点失败可按策略恢复；
- 核心单元测试覆盖率建议达到 70% 以上；
- CI 中自动执行 lint、test、build。

### 阶段 1：真实数据接入

**周期**：2—3 周  
**目标**：让真实告警进入系统。

主要任务：

1. Prometheus 查询适配器；
2. Alertmanager Webhook；
3. 告警标准化；
4. 指纹与时间窗去重；
5. 告警关联与抑制；
6. 服务目录与依赖导入；
7. 真实故障列表与时间线查询；
8. 运行指标暴露。

验收标准：

- 测试集群注入异常后能自动生成故障；
- 同一异常重复告警不会重复创建故障；
- 恢复告警能更新故障状态；
- 所有告警可追溯到原始载荷。

### 阶段 2：可靠根因分析

**周期**：2—3 周  
**目标**：让 RCA 可解释、可配置、可评估。

主要任务：

1. 故障模式配置化；
2. 证据采集接口；
3. 候选评分与置信度；
4. 历史案例检索；
5. 人工纠正入口；
6. RCA 评估数据集；
7. 低置信度路由。

验收标准：

- 每个结论都有证据链；
- 修改规则不需要改 Agent 代码；
- 低置信度不会进入自动修复；
- 可使用历史案例评估命中率。

### 阶段 3：Java 控制平台与安全自愈闭环

**周期**：4—6 周  
**目标**：让 Java 接管控制面，完成审批、执行、验证和回滚的真实闭环。

主要任务：

1. Java 控制平台基础工程与数据库访问；
2. 故障主档、查询 API 与状态接口；
3. 审批表、审批 API 与审批流；
4. RBAC 基础模型与审计；
5. Python 决策服务内部 API；
6. Go 执行器与 Kubernetes 动作白名单；
7. 幂等与限流；
8. dry-run 与执行回执；
9. 恢复验证与自动回滚；
10. 通知、服务目录与 CMDB 集成适配器；
11. 从 Python 编排平滑迁移到 Java 控制状态。

验收标准：

- 未审批的 L1 动作不会执行；
- 同一执行请求不会重复变更资源；
- 执行失败不会误标 resolved；
- 验证失败会回滚或升级人工；
- 执行器只能操作白名单资源。

### 阶段 4：管理界面

**周期**：2—3 周  
**目标**：让非开发人员能够使用系统。

主要任务：

1. 故障列表与筛选；
2. 故障详情时间线；
3. 审批中心；
4. 服务拓扑；
5. Playbook 查看；
6. 运行报表；
7. 基础权限界面。

验收标准：

- 运维人员无需直接调用 API 即可完成查看和审批；
- 高风险操作展示完整影响与证据；
- 页面错误有明确提示；
- 核心流程有端到端测试。

### 阶段 5：生产加固与试点

**周期**：2—4 周  
**目标**：达到试点可用，而不是追求无人值守。

主要任务：

1. OIDC/SSO；
2. 完善 RBAC；
3. 密钥管理；
4. 高可用部署；
5. 备份恢复演练；
6. 压测与容量评估；
7. 故障演练；
8. 运维手册与值班流程；
9. 小范围灰度；
10. 复盘与指标报告。

验收标准：

- 单实例故障不影响整体服务；
- 数据库可恢复；
- 审计完整；
- 值班人员可完成升级、回滚和禁用自愈；
- 试点效果有真实数据支撑。

---

## 15. 人员分工与里程碑

### 15.1 人员配置建议

如果坚持 Python + Java + Go 三语言目标架构，建议按 3—4 人配置：

| 角色           | 主要职责                            |
| ------------ | ------------------------------- |
| Python/AI 工程 | 异常检测、时序预测、RCA、LLM、决策服务          |
| Java 后端      | 控制平台、故障管理、审批、权限、审计、CMDB         |
| Go/SRE       | 执行器、Agent 接入、消息消费、Kubernetes、部署 |
| 前端/测试（可兼）    | Web 界面、端到端测试、验收材料               |

2 人也可以完成，但需要拉长周期，并先交付 Python 垂直切片，再补 Java 控制平台。

### 15.2 3—4 人推荐配置

| 角色           | 主要职责               |
| ------------ | ------------------ |
| Python/AI 工程 | 决策服务、算法、RCA、模型评估   |
| Java 后端      | 控制平台、审批、权限、审计、业务集成 |
| Go/SRE       | 执行器、可观测性、部署、安全     |
| 前端/测试        | Web、端到端测试、试点验收     |

### 15.3 里程碑

| 里程碑          | 时间参考    | 可演示成果                  |
| ------------ | ------- | ---------------------- |
| M1 工程底座      | 第 2 周末  | 持久化、恢复、测试、CI           |
| M2 真实告警      | 第 5 周末  | 真实异常自动进入系统             |
| M3 可解释 RCA   | 第 8 周末  | 规则可配置，证据可查看            |
| M4 Java 控制平台 | 第 14 周末 | 故障管理、审批、权限、审计由 Java 接管 |
| M5 安全闭环      | 第 17 周末 | Go 执行、验证、回滚与 Java 审批打通 |
| M6 管理界面      | 第 20 周末 | 运维人员可独立操作              |
| M7 试点上线      | 第 23 周末 | 小范围真实环境运行              |

> 三语言分层架构按 3—4 人团队估算约 20—24 周；若先由 2 人交付 Python 垂直切片，再补 Java 与 Go，周期会相应延长。应在第一阶段结束后根据实际速度重新评估。

---

## 16. 前十个开发任务卡

建议按顺序执行，每张任务卡都应独立提交和验收。

### P0-01：配置真正接入

- 文件：`python/config/settings.py`、`python/api/main.py`、`python/core/orchestrator.py`
- 内容：数据库、事件总线、dry-run、策略阈值全部从配置读取


- 验收：改变环境变量后行为可观察，无需修改源码

### P0-02：建立 Incident 持久化

- 状态：已完成基础实现（2026-12-23）
- 文件：新增 `python/core/database.py`、`python/models/db_models.py`、`python/repositories/incident_repository.py`
- 内容：Incident、Alert、事件时间线表与仓储接口；默认 SQLite，可通过 `AIOPS_DATABASE_URL` 切换 PostgreSQL
- 接口：历史列表支持分页，新增 `GET /api/v1/incidents/{id}/timeline`
- 验收：完整状态可重建，服务重启后历史存在，支持按 ID 查询；17 项自动化测试通过
- 后续：表演进时引入 Alembic 迁移；跨进程检查点恢复已在 P0-04 实现

### P0-03：编排器按 Incident 隔离

- 状态：已完成基础实现（2026-12-24）
- 文件：`python/core/orchestrator.py`、`python/api/main.py`
- 内容：每次运行独立创建节点状态与重试计数；运行状态和检查点按 Incident 存储；同一 Incident 运行中拒绝重复触发；取消或异常时释放运行名额
- 接口：触发结果和 Agent 状态按 `incident_id` 查询；事件时间线按 `correlation_id` 过滤，避免并发请求串用事件
- 验收：并发运行两个故障互不影响；25 项自动化测试通过
- 边界：P0-03 的编排器检查点在本进程内；跨进程持久化与恢复由 P0-04 实现

### P0-04：Worker 与任务租约

- 状态：已完成基础实现（2026-12-24）
- 文件：新增 `python/workers/workflow_worker.py`、`python/repositories/workflow_repository.py`
- 内容：任务表持久化、条件更新原子抢占、租约心跳、fencing token、失败重试、租约过期重领、节点级检查点恢复
- 接口：新增 `POST /api/v1/workflow-tasks`（202）和 `GET /api/v1/workflow-tasks/{task_id}`；原同步触发接口保留
- 配置：`AIOPS_WORKER_ENABLED`、`AIOPS_WORKER_POLL_INTERVAL`、`AIOPS_WORKER_LEASE_SECONDS`、`AIOPS_WORKER_MAX_ATTEMPTS`
- 事务：任务完成状态与 Incident 主档在同一事务提交；恢复时从领域状态重建时间线，不依赖原进程事件日志
- 验收：Worker 取消后任务在租约过期时被重领，已完成节点不重复执行，心跳防止提前重领；37 项自动化测试通过
- 边界：当前 Worker 在 Python API 进程内运行；生产多实例部署与优雅滚动升级留待后续阶段

### P0-05：Outbox 事件

- 状态：已完成基础实现（2026-12-24）
- 文件：新增 `python/core/outbox.py`、`python/repositories/outbox_repository.py`
- 内容：Incident 时间线与 Outbox 事件共用同一数据库事务；独立 Dispatcher 原子领取、租约续约、fencing、指数退避重试和崩溃重领
- 发布路径：Agent 只更新领域状态，不再直接发布事件；同步 API 与异步 Worker 完成后统一由 Outbox 发布
- 接口：新增 `GET /api/v1/outbox/status`，返回 pending、publishing、published、failed 数量
- 配置：`AIOPS_OUTBOX_ENABLED`、`AIOPS_OUTBOX_POLL_INTERVAL`、`AIOPS_OUTBOX_LEASE_SECONDS`、`AIOPS_OUTBOX_MAX_ATTEMPTS`
- 验收：业务回滚时 Outbox 同步回滚，Outbox 失败时任务不完成；发布崩溃、失败重试、重启积压处理均通过；45 项自动化测试通过
- 边界：采用至少一次投递，消费端必须按 `event_id` 幂等；当前仍使用内存总线，Kafka 接入未完成

### P0-06：核心回归测试

- 文件：新增 `python/pytest.ini`、`python/.coveragerc`、`python/requirements-core.txt`、`python/requirements-test.txt`、`.github/workflows/python-tests.yml`
- 内容：统一 pytest 入口，拆分核心运行依赖与测试依赖；增加 Agent 正常/异常、低置信度、熔断、爆炸半径、审批门控、API 校验、Outbox 幂等等回归场景
- 覆盖：配置、Incident 持久化、并发隔离、Worker 租约与恢复、Outbox 一致性、Agent 安全门控和 API 核心路径
- 验收：62 项自动化测试通过，核心代码分支覆盖率 79.75%，超过 70% 门槛；GitHub Actions 在 Python 3.13 上自动执行测试并上传覆盖率报告
- 边界：当前覆盖率为行与分支覆盖，不代表真实告警准确率；Java/Go 模块的测试体系在后续阶段补齐

### P1-01：Prometheus 适配器

- 文件：新增 `python/adapters/prometheus/client.py`、`python/adapters/prometheus/query.py`
- 内容：即时/范围 PromQL 查询、vector/matrix/scalar 标准化、UTC 时间戳、NaN/Inf 与畸形样本过滤、超时、网络错误、HTTP 429/5xx 有限重试；HTTP 4xx 不重试
- 接入：新增 `POST /api/v1/prometheus/query_range` 和 `POST /api/v1/incidents/from-prometheus`；支持配置指标模板、服务/命名空间选择器、历史窗口和步长；Monitor 使用范围数据建立基线并生成关联告警
- 可靠性：真实查询失败显式返回错误，不回退到演示告警；仅关闭适配器时保留 Demo。监控历史按指标、服务和标签隔离，重复时间戳不会重复计入基线
- 验收：89 项自动化测试通过，核心代码分支覆盖率 80.68%；Mock HTTP 与本地 Prometheus 协议测试服务器均通过，完整故障工作流与时间线持久化通过
- 边界：本阶段未启动真实 Prometheus 二进制或容器，测试服务器验证的是 HTTP API 协议兼容性；Alertmanager Webhook 属于 P1-02

### P1-02：告警 Webhook

- 文件：`python/api/main.py` 或独立路由模块
- 内容：接收 firing/resolved，标准化并创建故障
- 验收：重复告警去重，恢复告警闭环

### P1-03：服务拓扑导入

- 文件：新增 `python/services/topology_service.py`
- 内容：服务目录、依赖关系、影响范围查询
- 验收：可从配置文件或 API 导入并查询


### P2-01：RCA 规则配置化

- 文件：新增 `python/policies/rca_rules.yaml`
- 内容：故障模式、证据条件、先验概率、建议动作
- 验收：新增规则无需修改 Agent 代码

---

## 17. 完成定义与上线清单

### 17.1 Definition of Done

一个功能只有满足以下条件才算完成：

- 有明确输入、输出和错误处理；
- 有单元测试或集成测试；
- 有日志、指标和必要追踪；
- 有权限与审计考虑；
- 有配置项和默认值；
- 有文档与示例；
- 有回滚或禁用方式；
- 通过代码评审。

### 17.2 上线前检查

- [ ] 数据库迁移在测试环境验证；
- [ ] 备份恢复演练完成；
- [ ] API 与 Worker 高可用验证；
- [ ] 执行器 RBAC 最小权限复核；
- [ ] 审批拒绝路径测试通过；
- [ ] 重复执行幂等测试通过；
- [ ] 验证失败与回滚测试通过；
- [ ] 密钥未进入仓库和日志；
- [ ] 监控与告警接入；
- [ ] 值班手册与升级联系人明确；
- [ ] 自愈总开关可紧急关闭；
- [ ] 试点范围与回滚条件明确。

---

## 18. 主要风险与应对

| 风险        | 表现                 | 应对                                                |
| --------- | ------------------ | ------------------------------------------------- |
| 范围过大      | 三语言、多中间件同时推进       | 保留三语言目标分层，但先做 Python 垂直切片，再按 Java 控制平台、Go 执行器顺序接入 |
| 误自动修复     | 错误根因导致错误操作         | 白名单、审批、dry-run、小爆炸半径                              |
| 状态丢失      | 重启后故障消失            | PostgreSQL 持久化与检查点                                |
| 重复执行      | 同一告警触发多次变更         | 幂等键、数据库唯一约束                                       |
| 文档失真      | 宣称能力超过实现           | 文档状态标签与验收证据                                       |
| 指标不可信     | 用演示数据证明效果          | 先采集基线，再做对照实验                                      |
| 测试环境不足    | 只能 Mock，无法验证 K8s   | 建立独立测试集群                                          |
| 权限过大      | 执行器可操作整个集群         | 命名空间与资源类型双重限制                                     |
| Worker 饥饿 | 长任务或审批占满线程         | 任务租约、异步审批、独立队列                                    |
| 外部系统故障    | Prometheus 或执行器不可用 | 超时、熔断、降级、告警                                       |

---

## 19. 最终建议

如果目标是“完成一个能写进简历、经得起追问、也能实际演示的项目”，最重要的是把下面三件事做扎实：

1. **真实性**：至少接入一个真实数据源，处理一条真实故障；
2. **安全性**：所有真实执行都经过审批、白名单、幂等和验证；
3. **可验证性**：用测试、审计、指标和实验数据证明系统有效。

在此基础上，再增加 LLM、Kafka、Neo4j 或更多语言版本，项目才会从“功能清单”变成“有工程深度的作品”。

> 推荐下一步：从阶段 0 开始，先完成“配置接入 + PostgreSQL 持久化 + Incident 级状态隔离 + 核心测试”。这四项完成后，项目性质就会从 Demo 明显转向可交付工程。

# YAML 驱动的 DeepAgents 业务 Agent 与 LangGraph DAG 编排 Demo

> 排版增强版：使用浏览器打开 [`README.html`](README.html)。

## 0. 版本说明

云主机已验证环境：

- Python `3.12.11`
- `deepagents==0.6.12`
- `langchain==1.3.11`
- `langchain-core==1.9.5`
- `langgraph==1.2.25`
- `langgraph-checkpoint-sqlite==3.2.0`
- `pydantic==2.14.4`

注意：公共 PyPI 上不存在 `deepagents==0.6.13`，`0.6.x` 当前可安装的最高版本是 `0.6.12`。因此本 Demo 按 `0.6.12` 的 `create_deep_agent(model, tools, system_prompt, permissions, name)` API 实现并完成测试。如果内部源存在 `0.6.13`，将 `pyproject.toml` 中的版本改成 `0.6.13` 后重新安装即可。

## 1. 总体架构

```mermaid
flowchart LR
    User["用户研发任务"] --> Planner["主规划 DeepAgent"]
    Catalog["YAML Agent 目录"] --> Planner
    Planner -->|"submit_workflow(WorkflowSpec)"| Validator["Pydantic Schema + 图静态校验"]
    Validator --> Compiler["DAGCompiler"]
    Compiler --> Graph["LangGraph StateGraph"]

    Graph --> Migrate["源码迁移 Agent"]
    Graph --> Optimize["源码优化 Agent"]
    Graph --> Tune["性能调优 Agent"]
    Graph --> Approval["人工审批节点"]
    Graph --> SensitiveTool["敏感文件工具 interrupt"]

    Graph --> Checkpointer[("SQLite Checkpointer")]
    Approval --> Resume["Command resume"]
    SensitiveTool --> Resume
    Resume --> Graph
```

核心原则：

1. **业务 Agent 实例由 YAML 配置生成**，包括 `system_prompt`、工具、敏感路径审批规则。
2. **主 Agent 只做规划和 DAG 生成，不直接执行迁移/优化/调优任务**。
3. **DAGCompiler 是唯一负责把 Schema 转成 LangGraph 图的组件**。
4. **WorkflowEngine 负责运行、流式消费、中断识别、审批恢复和 checkpoint 持久化**。
5. 业务子图不单独配置 checkpointer，中断统一由父 DAG 的 checkpointer 持久化，避免父子线程状态分裂。

## 2. 目录结构

```text
agent-dag-demo/
├── configs/
│   ├── agents/                         # 业务 Agent YAML
│   │   ├── source_migration.yaml
│   │   ├── source_optimization.yaml
│   │   ├── performance_tuning.yaml
│   │   ├── static_check.yaml
│   │   └── test_generation.yaml
│   └── workflows/                      # DAG YAML 示例
│       ├── migration_optimization_tuning.yaml
│       └── parallel_quality_gate.yaml
├── demo_workspace/                     # 文件工具的安全工作区
│   ├── sample.py
│   └── secrets/api_key.txt
├── src/agent_dag_demo/
│   ├── schemas.py                      # DAG Schema 与静态校验
│   ├── conditions.py                   # 安全条件表达式求值
│   ├── config.py                       # YAML 加载
│   ├── tools.py                        # 业务工具与敏感文件 interrupt
│   ├── factory.py                      # create_deep_agent 工厂
│   ├── planner.py                      # 主 Agent、提示词和规划工具
│   ├── state.py                        # LangGraph 状态与 reducer
│   ├── compiler.py                     # Schema -> StateGraph
│   ├── engine.py                       # 运行、流式、审批恢复
│   └── cli.py
└── tests/test_dag_engine.py
```

## 3. DAG Schema 设计

完整 JSON Schema 可通过以下命令输出：

```bash
agent-dag schema > configs/workflow.schema.json
```

一个支持“串行 + 审批 + 失败分支 + 循环”的最小结构如下：

```yaml
api_version: dag/v1
name: migration_optimization_tuning
entrypoint: migrate

nodes:
  - id: migrate
    type: agent
    agent_id: source_migration
    max_visits: 2
    retry:
      max_attempts: 2
      initial_delay_seconds: 0.5
      backoff_multiplier: 2

  - id: migration_approval
    type: approval
    message: "是否进入优化阶段？"

  - id: optimize
    type: agent
    agent_id: source_optimization
    max_visits: 3

  - id: tune
    type: agent
    agent_id: performance_tuning
    max_visits: 3

edges:
  - source: migrate
    target: migration_approval

  - source: migration_approval
    target: optimize
    condition:
      expression: "outputs.migration_approval.approved == true"

  - source: migration_approval
    target: END
    condition:
      expression: "outputs.migration_approval.approved == false"

  - source: optimize
    target: tune
    condition:
      on_status: success

  - source: optimize
    target: END
    condition:
      on_status: failed

  - source: tune
    target: optimize
    condition:
      expression: >-
        outputs.tune.status == "success"
        and iterations.optimize < 3
        and "PERFORMANCE_REGRESSED=TRUE" in outputs.tune.output

  - source: tune
    target: END
    default: true
```

### 3.1 节点类型

- `agent`：绑定一个 YAML 中定义的 DeepAgent。
- `approval`：显式人工审批节点，通过 LangGraph `interrupt()` 暂停。

### 3.2 条件表达式

表达式只允许：

- 常量、变量、属性访问和下标；
- `and`、`or`、`not`；
- `==`、`!=`、`<`、`<=`、`>`、`>=`、`in`、`not in`。

禁止函数调用、属性执行、导入和任意 Python `eval`。可用上下文为：

```text
task
artifacts
outputs.<node_id>.status
outputs.<node_id>.output
outputs.<node_id>.error
iterations.<node_id>
```

同时兼容 YAML/JSON 风格的 `true`、`false`、`null`。

### 3.3 校验分层

`WorkflowSpec` 在 Pydantic 层完成：

- 节点 ID 格式、唯一性和保留字校验；
- `entrypoint`、边 source/target 存在性校验；
- `condition.expression` 语法和 AST 白名单校验；
- `default` 边唯一性校验；
- 并行 fan-out 与条件路由混用校验；
- entrypoint 可达性校验；
- 循环 SCC 必须包含受控路由/default 边的校验。

加载 YAML 时还会校验：

- `agent_id` 是否存在于 Agent 目录；
- `fallback_node` 是否存在。

## 4. 主 Agent 的提示词与工具

主 Agent 由 `planner.py` 创建，系统提示词核心约束是：

- 只能从 Agent 目录选择 `agent_id`；
- 必须显式处理失败分支、循环退出和人工审批；
- 不能假设敏感操作会自动批准；
- 最终必须调用 `submit_workflow`，而不是只在聊天文本里输出 JSON。

Agent 数量固定且规模较小时，不再提供 `list_business_agents`、`get_business_agent` 等检索工具。启动时直接把 YAML 目录中的 `agent_id`、名称、职责、工具和元数据，连同完整 JSON Schema 一起渲染进主 Agent 系统提示词。

主 Agent 保留两个工具：

| 工具 | 作用 |
|---|---|
| `scan_code_repository` | 扫描用户指定项目目录的后缀、语言计数、构建文件和顶层模块，返回 C++/SQL/Java 等技术栈证据及候选 Agent |
| `submit_workflow` | 提交最终 WorkflowSpec；内部完成 Pydantic 校验和 Agent 引用校验，失败时把错误返回给模型继续修正 |

`scan_code_repository` 只读取文件名、目录名和构建标记，不读取源码正文，因此不会在识别阶段触发敏感文件审批。扫描结果是仓库事实；如果用户明确说“只迁移 C++”，主 Agent 仍应结合对话需求从候选结果中选择单 Agent 或子集，而不是机械执行全部检测域。

扫描结果同时返回 `domain_pipelines`，用于表达同一语言域内的阶段顺序。当前内置策略是：

- C++：`demo_cpp_migration -> demo_cpp_optimization`；
- SQL：`demo_sql_migration`；
- Java：`demo_java_migration`。

因此，单独扫描 C++ 示例仓时，`orchestration_hint.shape=sequential_chain`，入口节点为 `migrate_cpp`，终态节点为 `optimize_cpp`；扫描多语言聚合目录时，shape 为 `parallel_domain_pipelines`，各语言分支可并行，且 C++ 分支比 SQL/Java 分支多一个优化阶段。该 hint 只提供编排骨架，最终节点范围仍由用户目标和主 Agent 决策共同确定。

CLI 也可以脱离模型直接扫描：

```bash
agent-dag scan demo_workspace/sample_repos
agent-dag scan demo_workspace/sample_repos/cpp_order_service
```

示例仓库位于 `demo_workspace/sample_repos/`，分别包含：

```text
cpp_order_service/    # CMake、.cpp、.h
sql_order_db/         # .sql DDL 与存储过程示例
java_user_service/    # Maven pom.xml、.java
```

当前版本不做自然语言意图分类和 Skill RAG 匹配。后续 Agent/Skill 数量增大后，可在代码仓画像和用户需求之上增加语义检索层；现阶段全量 Agent 目录已注入系统提示词，减少不必要的检索工具。

`submit_workflow` 的入参是完整 WorkflowSpec 对象。校验错误不会以异常中断主 Agent，而是作为工具结果返回，使主 Agent 能根据 Pydantic 错误自动修正。

主 Agent 还通过 `FilesystemPermission(mode="deny")` 显式拒绝内置文件读写，避免规划 Agent 误操作业务仓库。

### 4.1 指定文件夹端到端运行与报告

需要复现“进入某个代码仓文件夹 → 扫描 → Planner 提交 DAG → 引擎执行 → 输出完整记录”时，可运行：

```bash
set -a && . ./.env && set +a
.venv/bin/python scripts/run_folder_agent_demo.py \
  demo_workspace/sample_repos/cpp_order_service
```

产物写入 `data/folder_runs/<文件夹名>-<时间戳>/`：

- `scan.json`：代码仓扫描画像；
- `planner_messages.json`：主 Agent、工具调用和工具返回的完整消息；
- `planned_workflow.yaml/json`：Planner 提交并通过校验的工作流；
- `events.json`、`dag/events.jsonl`：节点开始、完成和状态迁移事件；
- `result.json`：最终节点输出、尝试次数、访问次数和中断信息；
- `report.md/html`：汇总报告，内嵌最终 Mermaid 拓扑；
- `complete_record.json`：上述关键数据的单文件汇总；
- `dag/final.html`：可独立打开的动态拓扑页面。

运行时终端按节点实时输出：初始 DAG 状态板、节点开始、模型文本 token、工具调用名与预览、节点完成状态，以及下一个等待节点。token 增量只用于终端展示，完整模型文本仍写入节点 `outputs` 和运行报告，避免事件日志按 token 膨胀。

若成功节点只配置了失败分支而未显式配置成功边，路由器将其视为成功终态并转到 `END`；失败或拒绝状态仍要求显式失败分支或 `default`，避免异常被静默吞掉。

## 5. 谁创建和运行 LangGraph DAG

### 5.1 DAGCompiler

`DAGCompiler.compile(spec, checkpointer)` 负责：

1. 为每个 `agent` 节点生成统一执行包装器；
2. 为每个 `approval` 节点生成审批函数；
3. 添加 `START -> entrypoint`；
4. 把普通边、条件边、default 边和并行 fan-out 转成 LangGraph 边；
5. 为无出边节点添加到 `END` 的边；
6. 编译并绑定 checkpointer。

Agent 包装器统一处理：

- 上游输出拼装；
- `input_template` 渲染；
- 调用 `deepagents.create_deep_agent()` 返回的编译图；
- 输出标准化为 `{status, output, error, attempts, visits}`；
- 异常重试；
- `max_visits` 循环熔断；
- `GraphInterrupt` 原样向上抛出。

### 5.2 WorkflowEngine

`WorkflowEngine.run()` 负责：

- 使用 `thread_id` 和 SQLite/内存 checkpointer 运行；
- 消费 `graph.stream(..., stream_mode="updates")`；
- 判断图是完成还是暂停；
- 提取一个或多个 interrupt payload；
- 调用审批回调；
- 使用 `Command(resume=...)` 恢复；
- 返回最终 `outputs`、`artifacts` 和中断信息。

同一 `thread_id` 可以跨进程恢复。CLI 中断后会打印 thread id，再次用相同 `--thread-id` 执行即可继续。

## 6. 流式问题怎么处理

当前 Demo 使用节点级更新流：

```python
graph.stream(input, config, stream_mode="updates")
```

每次返回某个节点写入的 state update，适合展示“哪个 Agent 成功/失败/等待审批”。

### 6.1 运行时 DAG 拓扑状态

`DAGProgressTracker` 会消费节点开始和节点完成事件，维护 `pending/running/success/failed/rejected/interrupted/skipped` 状态。CLI 运行时会先打印初始拓扑，随后每个节点状态变化输出一行：

```text
◐ [1/3] migrate 开始执行: RUNNING v1
● [1/3] migrate 执行完成: SUCCESS v1
◐ [2/3] develop 开始执行: RUNNING v1
```

同一 `thread_id` 的快照写入：

```text
data/dag_runs/<thread_id>/
├── events.jsonl   # 节点事件轨迹
├── latest.txt     # 最新终端状态板
├── latest.mmd     # 最新 Mermaid 图
├── latest.html    # 运行中自动刷新的 HTML 图
├── final.mmd      # 最终 Mermaid 图
└── final.html     # 最终 HTML 图
```

Mermaid 节点按状态着色，并行分支会在同一轮事件中分别进入 `running/success`，循环节点通过 `v1/v2` 展示访问次数。CLI 可用 `--quiet` 关闭终端刷新，但仍可保留快照文件；`--no-graph-files` 可关闭文件输出。

如果需要 DeepAgent 内部的 token 级输出，应扩展为多流模式：

```python
graph.astream(
    input,
    config,
    stream_mode=["messages", "updates", "custom"],
)
```

注意：

- 业务 Agent 是嵌套子图，消息可能带命名空间，不能假设所有 chunk 都属于父图当前节点；
- token 流和最终节点输出是两类事件，应分别渲染；
- interrupt 会结束当前 stream，恢复后会在同一 thread 上产生新的 stream；
- 审批等待期间不应占用工作线程或 SSE 连接，生产环境应把 interrupt 事件持久化后推送给审批中心，恢复时再按 `thread_id + interrupt_id` 调用 `Command`。

## 7. 失败、重试、敏感文件与人工审批

### 7.1 普通异常与重试

Agent 节点按 YAML 配置执行指数退避重试。重试耗尽后不会吞掉状态，而是写入：

```python
outputs[node_id] = {
    "status": "failed",
    "error": "...",
    "attempts": 3,
}
```

DAG 可以通过 `on_status: failed` 边进入降级节点、人工处理节点或直接结束。Schema 也保留了 `fallback_node` 字段，便于后续扩展自动 fallback 路由。

### 7.2 循环熔断

循环回边必须有明确条件。运行时还有两层保护：

- 节点 `max_visits`：限制同一节点被激活次数；
- `WorkflowSpec.max_recursion`：映射到 LangGraph `recursion_limit`。

超过 `max_visits` 后节点写入 failed 状态，由失败分支或兜底路由处理。

### 7.3 敏感文件读取

`read_source_file` 工具检测 `secrets/`、`.env`、`.pem`、`.key` 等路径，调用：

```python
decision = interrupt({
    "type": "sensitive_file_read_approval",
    "path": path,
    "reason": "...",
})
```

用户批准后，`interrupt()` 返回 `Command(resume=...)` 中的值，工具继续读取；拒绝则抛出 `PermissionError`，随后进入 Agent 重试或失败分支。

此外，YAML 中的 `interrupt_paths` 会转换为 DeepAgents 原生 `FilesystemPermission(mode="interrupt")`，用于约束 DeepAgents 内置文件工具。

### 7.4 显式审批节点

`approval` 节点用于业务阶段门禁，例如“迁移方案确认后才能优化”。审批结果写入：

```python
outputs.approval_node.approved
artifacts["approval:approval_node"]
```

条件边据此选择继续或终止。

## 8. 并行与汇聚

同一 source 的多条无条件边表示并行 fan-out：

```yaml
edges:
  - source: migrate
    target: static_check
  - source: migrate
    target: generate_tests

  - source: static_check
    target: quality_approval
  - source: generate_tests
    target: quality_approval
```

LangGraph 会并行执行两个分支，并在汇聚节点等待同一轮并行任务完成。

并行节点不能覆盖同一个 state key，因此本 Demo 使用按节点 ID 隔离的 reducer：

- `outputs`：dict merge；
- `artifacts`：dict merge；
- `iterations`：dict merge；
- `messages`：LangGraph `add_messages`。

如果后续需要动态数量的并行分支，例如对 N 个代码仓库同时迁移，应扩展 Schema 支持 `map` 节点，并在编译器中生成 LangGraph `Send`，而不是在静态 YAML 中枚举大量边。

## 9. 最简演进 Demo：直连、串行、并行、循环

`configs/agents/` 下提供一组不绑定业务工具的演示 Agent，只要求模型输出简短过程文本：

- `demo_migration.yaml`、`demo_development.yaml`、`demo_tuning.yaml`；
- `demo_scan.yaml`、`demo_cpp_migration.yaml`、`demo_cpp_optimization.yaml`、`demo_sql_migration.yaml`、`demo_java_migration.yaml`；
- `demo_perf_sampling.yaml`、`demo_source_modification.yaml`。

对应五条工作流：

| 演进阶段 | Workflow | 执行形态 |
|---|---|---|
| 单任务直连 | `single_cpp_migration.yaml` | 一个 Agent 节点、无边；引擎返回 `execution_mode=direct`，直接调用 Agent |
| 串行链路 | `simple_migrate_develop_tune.yaml` | 迁移 → 开发 → 调优，失败进入 END |
| 并行迁移 | `parallel_multilang_migration.yaml` | 扫描后 fan-out 到 C++/SQL/Java，三个分支共同汇入开发节点 |
| C++ 迁移优化链 | `cpp_migrate_optimize.yaml` | C++ 迁移成功后进入 C++ 源码优化，迁移失败直接结束 |
| 条件循环 | `iterative_tuning_loop.yaml` | 迁移 → 开发 → 采样 → 修改；修改次数小于 2 时回到采样，否则结束 |

一键真实模型运行：

```bash
set -a && . ./.env && set +a
.venv/bin/python scripts/run_simple_evolution_demos.py
```

最近一次使用 `deepseek-flash` 的运行结果为：

```text
single_cpp_migration             completed | direct
simple_migrate_develop_tune      completed | dag
parallel_multilang_migration     completed | dag
cpp_migrate_optimize             completed | dag
iterative_tuning_loop            completed | dag
```

循环工作流的节点访问顺序为：

```text
migrate(1) -> develop(1) -> perf_sample(1) -> source_modify(1)
           -> perf_sample(2) -> source_modify(2) -> END
```

单 Agent 直连的判定位于 `WorkflowEngine._is_direct_agent_workflow`：工作流只有一个 `agent` 节点且没有边时，不创建多节点 StateGraph，而是复用节点包装器执行重试、输出归一化和 `visits` 记录。若该节点可能触发敏感工具 `interrupt`，或调用方传入了审批回调，运行时仍走完整 LangGraph + Checkpointer 路径，以保证中断恢复语义。

## 10. 本地运行

```bash
cd agent-dag-demo

uv venv --python 3.12
uv pip install -e .

cp .env.example .env
# 编辑 .env，填入 OPENAI_API_KEY / OPENAI_BASE_URL / OPENAI_MODEL
```

查看 Agent：

```bash
agent-dag agents
```

扫描示例多语言仓库：

```bash
agent-dag scan demo_workspace/sample_repos
```

校验工作流：

```bash
agent-dag validate configs/workflows/migration_optimization_tuning.yaml
agent-dag validate configs/workflows/parallel_quality_gate.yaml
```

运行串行 + 循环 + 审批示例：

```bash
agent-dag run \
  configs/workflows/migration_optimization_tuning.yaml \
  --task "将 user-service 从旧版 RPC SDK 迁移到新版，并完成优化和性能调优"
```

无人值守演示自动批准：

```bash
agent-dag run \
  configs/workflows/migration_optimization_tuning.yaml \
  --task "演示任务" \
  --auto-approve
```

中断后使用相同 thread 恢复：

```bash
agent-dag run configs/workflows/migration_optimization_tuning.yaml \
  --task "演示任务" \
  --thread-id <上一次输出的 thread_id>
```

让主 Agent 自动生成 DAG：

```bash
agent-dag plan \
  "先迁移 order-service，再做静态检查和测试生成，最后进入人工合入门禁" \
  -o configs/workflows/generated.yaml
```

## 11. 测试

测试使用 FakeAgent，不依赖真实模型 API：

```bash
pytest -q
```

当前覆盖：

- 全部 YAML Schema 校验；
- 无条件循环拒绝；
- 串行 DAG；
- 并行 fan-out/fan-in；
- 条件循环和 `max_visits`；
- 单节点工作流的 direct 执行模式；
- interrupt 后使用同一 thread 恢复。

敏感文件工具的中断/恢复也已通过独立 LangGraph 脚本验证。

## 12. 后续生产化建议

1. 将 SQLite checkpointer 替换为 Postgres/Redis 等共享存储，支持多副本部署。
2. 审批中断事件接入企业审批系统，而不是只依赖 CLI 输入。
3. 为 Agent 输出增加结构化 response schema，使性能回归等路由条件不再依赖文本标记。
4. 增加 OpenTelemetry/LangSmith trace，将父图节点、子 Agent、工具调用和 token 用量关联到同一 `thread_id`。
5. 为工具增加沙箱、路径白名单、命令白名单和密钥扫描。
6. 动态 map-reduce 场景增加 `Send` 类型节点；长循环增加人工终止和超时策略。
